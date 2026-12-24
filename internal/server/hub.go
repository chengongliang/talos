package server

import (
	"Talos/conf"
	"Talos/internal/pkg/executor"
	"Talos/internal/pkg/notifier"
	"Talos/internal/pkg/tz"
	talospb "Talos/internal/proto"
	"Talos/internal/server/store"
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	maxStoredTaskOutputBytes = 512 * 1024
	sessionMetricsQueueSize  = 4
)

// AIHook is invoked asynchronously when a self-healing failure warrants AI root-cause diagnosis.
type AIHook interface {
	DiagnoseHealEvent(ctx context.Context, ev *store.HealEvent, node *store.Node) string
}

// TaskChunkEvent aliases store.TaskChunkEvent for hub stream subscribers.
type TaskChunkEvent = store.TaskChunkEvent

// GlobalEvent aliases store.GlobalEvent for hub event subscribers.
type GlobalEvent = store.GlobalEvent

type agentSession struct {
	nodeID    string
	primaryIP string
	stream    talospb.AgentChannel_ConnectServer
	sendMu    sync.Mutex

	lastSeenNano atomic.Int64
	metricsCh    chan *talospb.NodeMetricsReport
}

func (s *agentSession) touch(now time.Time) {
	s.lastSeenNano.Store(now.UnixNano())
}

func (s *agentSession) lastSeen() time.Time {
	ns := s.lastSeenNano.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

func (s *agentSession) enqueueMetrics(rep *talospb.NodeMetricsReport) bool {
	if s.metricsCh == nil || rep == nil {
		return false
	}
	select {
	case s.metricsCh <- rep:
		return true
	default:
		// Drop oldest buffered report so stream.Recv() never stalls on slow/locked DB writes.
		select {
		case <-s.metricsCh:
		default:
		}
		select {
		case s.metricsCh <- rep:
			return true
		default:
			return false
		}
	}
}

func (s *agentSession) send(msg *talospb.ServerMessage) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	return s.stream.Send(msg)
}

type taskStreamState struct {
	mu          sync.Mutex
	chunks      []TaskChunkEvent
	outputBuf   strings.Builder
	truncated   bool
	done        bool
	finalStage  string
	finalOutput string
	exitCode    int32
	durationMs  int64
	updatedAt   time.Time
	subs        map[chan TaskChunkEvent]struct{}
}

type singleMetricState struct {
	breachCount   int
	recoveryCount int
	alerted       bool
}

type metricThresholdState struct {
	cpu   singleMetricState
	mem   singleMetricState
	disk  singleMetricState
	inode singleMetricState
}

// SessionHub manages live gRPC Agent streams, SSE fanout subscriptions, sync requests, and metric alerts.
type SessionHub struct {
	talospb.UnimplementedAgentChannelServer

	cfg      *conf.ServerConf
	repo     *store.Repo
	guard    *executor.CommandGuard
	notifier *notifier.Notifier

	aiMu   sync.RWMutex
	aiHook AIHook

	sessMu   sync.RWMutex
	sessions map[string]*agentSession

	pendingMu   sync.Mutex
	pendingReqs map[string]chan any

	tasksMu     sync.RWMutex
	taskStreams map[string]*taskStreamState

	eventsMu  sync.Mutex
	eventSubs map[chan GlobalEvent]struct{}

	settingsMu            sync.RWMutex
	metricsAlertCfg       store.MetricsAlertSettings
	metricsAlertSource    string
	metricsAlertUpdatedBy string
	metricsAlertUpdatedAt time.Time
	nodeAlertDisabled     map[string]bool

	alertMu     sync.Mutex
	metricState map[string]*metricThresholdState
	healState   map[string]string
}

func defaultMetricsAlertSettings(cfg *conf.ServerConf) store.MetricsAlertSettings {
	s := store.MetricsAlertSettings{
		Enabled:                  true,
		CPUThreshold:             90,
		MemThreshold:             90,
		DiskThreshold:            90,
		InodeThreshold:           90,
		ConsecutiveCount:         3,
		HysteresisPercent:        5,
		RecoveryConsecutiveCount: 3,
		SuppressSeconds:          300,
		OOMAlertEnabled:          true,
	}
	if cfg == nil {
		return s
	}
	s.Enabled = cfg.MetricsAlert.Enabled
	s.CPUThreshold = cfg.MetricsAlert.CPUThreshold
	s.MemThreshold = cfg.MetricsAlert.MemThreshold
	s.DiskThreshold = cfg.MetricsAlert.DiskThreshold
	s.InodeThreshold = cfg.MetricsAlert.InodeThreshold
	if cfg.MetricsAlert.ConsecutiveCount > 0 {
		s.ConsecutiveCount = cfg.MetricsAlert.ConsecutiveCount
	}
	if cfg.MetricsAlert.HysteresisPercent >= 0 {
		s.HysteresisPercent = cfg.MetricsAlert.HysteresisPercent
	}
	if cfg.MetricsAlert.RecoveryConsecutiveCount > 0 {
		s.RecoveryConsecutiveCount = cfg.MetricsAlert.RecoveryConsecutiveCount
	}
	s.OOMAlertEnabled = cfg.MetricsAlert.OOMAlertEnabled
	if cfg.Alert.SuppressSeconds >= 0 {
		s.SuppressSeconds = cfg.Alert.SuppressSeconds
	}
	return s
}

// NewSessionHub initializes the central control plane hub.
func NewSessionHub(cfg *conf.ServerConf, repo *store.Repo, guard *executor.CommandGuard, n *notifier.Notifier) *SessionHub {
	h := &SessionHub{
		cfg:                cfg,
		repo:               repo,
		guard:              guard,
		notifier:           n,
		sessions:           make(map[string]*agentSession),
		pendingReqs:        make(map[string]chan any),
		taskStreams:        make(map[string]*taskStreamState),
		eventSubs:          make(map[chan GlobalEvent]struct{}),
		metricsAlertCfg:    defaultMetricsAlertSettings(cfg),
		metricsAlertSource: "config",
		nodeAlertDisabled:  make(map[string]bool),
		metricState:        make(map[string]*metricThresholdState),
		healState:          make(map[string]string),
	}
	h.loadPersistedRuntimeState()
	return h
}

func (h *SessionHub) loadPersistedRuntimeState() {
	if h.repo != nil {
		ctx := context.Background()
		if rec, err := h.repo.GetSystemSetting(ctx, store.SettingKeyMetricsAlert); err == nil && rec != nil {
			eff := defaultMetricsAlertSettings(h.cfg)
			if err := json.Unmarshal([]byte(rec.ValueJSON), &eff); err == nil {
				if err := store.ValidateMetricsAlertSettings(eff); err == nil {
					h.metricsAlertCfg = eff
					h.metricsAlertSource = "db"
					h.metricsAlertUpdatedBy = rec.UpdatedBy
					h.metricsAlertUpdatedAt = rec.UpdatedAt
				} else {
					log.Printf("[hub] ignoring invalid persisted metrics_alert settings: %v", err)
				}
			} else {
				log.Printf("[hub] decode persisted metrics_alert settings failed: %v", err)
			}
		} else if err != nil && !store.IsNotFound(err) {
			log.Printf("[hub] load persisted metrics_alert settings failed: %v", err)
		}

		if disabledIDs, err := h.repo.ListMetricsAlertDisabledNodeIDs(ctx); err == nil {
			for _, id := range disabledIDs {
				h.nodeAlertDisabled[id] = true
			}
		} else {
			log.Printf("[hub] load disabled metrics alert nodes failed: %v", err)
		}
	}
	if h.notifier != nil {
		h.notifier.SetSuppressSeconds(h.metricsAlertCfg.SuppressSeconds)
	}
}

// SetAIHook registers the optional AI auto-diagnosis hook.
func (h *SessionHub) SetAIHook(hook AIHook) {
	h.aiMu.Lock()
	h.aiHook = hook
	h.aiMu.Unlock()
}

// Guard returns the server's CommandGuard instance.
func (h *SessionHub) Guard() *executor.CommandGuard {
	return h.guard
}

// OnlineNodeIDs lists all currently connected node IDs.
func (h *SessionHub) OnlineNodeIDs() []string {
	h.sessMu.RLock()
	defer h.sessMu.RUnlock()
	out := make([]string, 0, len(h.sessions))
	for id := range h.sessions {
		out = append(out, id)
	}
	return out
}

// IsNodeOnline reports whether an agent stream is currently active for nodeID.
func (h *SessionHub) IsNodeOnline(nodeID string) bool {
	h.sessMu.RLock()
	_, ok := h.sessions[nodeID]
	h.sessMu.RUnlock()
	return ok
}

// Connect handles the bidirectional gRPC stream initiated by an Agent.
func (h *SessionHub) Connect(stream talospb.AgentChannel_ConnectServer) error {
	if err := h.authenticateAgentStream(stream.Context()); err != nil {
		return err
	}

	var (
		session       *agentSession
		nodeID        string
		metricsCancel context.CancelFunc
		metricsDone   chan struct{}
	)

	stopMetricsWorker := func() {
		if metricsCancel != nil {
			metricsCancel()
			<-metricsDone
			metricsCancel = nil
			metricsDone = nil
		}
	}

	defer func() {
		stopMetricsWorker()
		if nodeID != "" && session != nil {
			h.removeSession(nodeID, session)
		}
	}()

	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if msg == nil {
			continue
		}
		if session != nil {
			session.touch(tz.Now())
		}

		switch p := msg.Payload.(type) {
		case *talospb.AgentMessage_Register:
			reg := p.Register
			if reg == nil || strings.TrimSpace(reg.GetNodeId()) == "" {
				return status.Error(codes.InvalidArgument, "missing node_id in registration")
			}
			stopMetricsWorker()
			nodeID = reg.GetNodeId()
			session = &agentSession{
				nodeID:    nodeID,
				primaryIP: reg.GetPrimaryIp(),
				stream:    stream,
				metricsCh: make(chan *talospb.NodeMetricsReport, sessionMetricsQueueSize),
			}
			session.touch(tz.Now())
			h.registerSession(stream.Context(), session, reg)
			session.touch(tz.Now())

			workerCtx, cancel := context.WithCancel(stream.Context())
			metricsCancel = cancel
			metricsDone = make(chan struct{})
			go func(sess *agentSession, id string, wctx context.Context, done chan struct{}) {
				defer close(done)
				for {
					select {
					case <-wctx.Done():
						return
					case rep := <-sess.metricsCh:
						if rep != nil {
							h.handleMetricsReport(wctx, id, rep)
						}
					}
				}
			}(session, nodeID, workerCtx, metricsDone)

		case *talospb.AgentMessage_Metrics:
			if nodeID != "" && session != nil && p.Metrics != nil {
				session.enqueueMetrics(p.Metrics)
			}

		case *talospb.AgentMessage_TaskEvent:
			if p.TaskEvent != nil {
				h.handleTaskStreamEvent(stream.Context(), p.TaskEvent)
			}

		case *talospb.AgentMessage_HealEvent:
			if nodeID != "" && p.HealEvent != nil {
				h.handleHealEvent(stream.Context(), nodeID, p.HealEvent)
			}

		case *talospb.AgentMessage_LogResponse:
			if p.LogResponse != nil {
				h.deliverPending(p.LogResponse.GetRequestId(), p.LogResponse)
			}

		case *talospb.AgentMessage_FileResponse:
			if p.FileResponse != nil {
				h.deliverPending(p.FileResponse.GetRequestId(), p.FileResponse)
			}
		}
	}
}

func (h *SessionHub) authenticateAgentStream(ctx context.Context) error {
	expected := strings.TrimSpace(h.cfg.Security.AuthToken)
	if expected == "" {
		return nil
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing auth metadata")
	}
	vals := md.Get("authorization")
	if len(vals) == 0 {
		return status.Error(codes.Unauthenticated, "missing authorization token")
	}
	token := strings.TrimSpace(strings.TrimPrefix(vals[0], "Bearer "))
	if subtle.ConstantTimeCompare([]byte(token), []byte(expected)) != 1 {
		return status.Error(codes.Unauthenticated, "invalid auth token")
	}
	return nil
}

func (h *SessionHub) registerSession(ctx context.Context, sess *agentSession, reg *talospb.NodeRegister) {
	allIPs, _ := json.Marshal(reg.GetAllIps())
	disks, _ := json.Marshal(reg.GetDisks())
	ports, _ := json.Marshal(reg.GetListeningPorts())
	labels, _ := json.Marshal(reg.GetLabels())

	node := &store.Node{
		ID:                 reg.GetNodeId(),
		Hostname:           reg.GetHostname(),
		PrimaryIP:          reg.GetPrimaryIp(),
		AllIPsJSON:         string(allIPs),
		OS:                 reg.GetOs(),
		Platform:           reg.GetPlatform(),
		Arch:               reg.GetArch(),
		KernelVersion:      reg.GetKernelVersion(),
		CPUModel:           reg.GetCpuModel(),
		CPUCores:           reg.GetCpuCores(),
		MemTotalBytes:      reg.GetMemTotalBytes(),
		DisksJSON:          string(disks),
		ListeningPortsJSON: string(ports),
		LabelsJSON:         string(labels),
		AgentVersion:       reg.GetAgentVersion(),
		Online:             true,
	}
	if err := h.repo.UpsertNodeRegistration(ctx, node); err != nil {
		log.Printf("[hub] failed to save node %s: %v", reg.GetNodeId(), err)
	} else if persisted, getErr := h.repo.GetNode(ctx, sess.nodeID); getErr == nil && persisted != nil {
		h.settingsMu.Lock()
		if !persisted.IsMetricsAlertEnabled() {
			h.nodeAlertDisabled[sess.nodeID] = true
		} else {
			delete(h.nodeAlertDisabled, sess.nodeID)
		}
		h.settingsMu.Unlock()
	}

	h.sessMu.Lock()
	h.sessions[sess.nodeID] = sess
	h.sessMu.Unlock()

	svcs, err := h.repo.GetServicesForNode(ctx, sess.nodeID, sess.primaryIP)
	if err != nil {
		log.Printf("[hub] load services for node %s failed: %v", sess.nodeID, err)
	}
	specs := make([]*talospb.ServiceSpec, 0, len(svcs))
	for _, s := range svcs {
		specs = append(specs, s.ToProto())
	}

	ackErr := sess.send(&talospb.ServerMessage{
		RequestId:   uuid.NewString(),
		TimestampMs: time.Now().UnixMilli(),
		Payload: &talospb.ServerMessage_RegisterAck{
			RegisterAck: &talospb.RegisterAck{
				Accepted: true,
				Message:  "ok",
				NodeId:   sess.nodeID,
				Services: specs,
			},
		},
	})
	if ackErr != nil {
		log.Printf("[hub] send RegisterAck to %s failed: %v", sess.nodeID, ackErr)
	}

	h.publishGlobalEvent(GlobalEvent{
		Type:        "node.online",
		NodeID:      sess.nodeID,
		Title:       fmt.Sprintf("Node %s (%s) connected", reg.GetHostname(), reg.GetPrimaryIp()),
		Severity:    "info",
		TimestampMs: time.Now().UnixMilli(),
	})
}

func (h *SessionHub) removeSession(nodeID string, sess *agentSession) {
	h.sessMu.Lock()
	cur, ok := h.sessions[nodeID]
	if ok && cur == sess {
		delete(h.sessions, nodeID)
	}
	h.sessMu.Unlock()
}

func (h *SessionHub) handleMetricsReport(ctx context.Context, nodeID string, rep *talospb.NodeMetricsReport) {
	var maxDisk, maxInode float64
	for _, d := range rep.GetDisks() {
		if d.GetUsedPercent() > maxDisk {
			maxDisk = d.GetUsedPercent()
		}
		if d.GetInodesPercent() > maxInode {
			maxInode = d.GetInodesPercent()
		}
	}

	disksJSON, _ := json.Marshal(rep.GetDisks())
	var portsJSON string
	if len(rep.GetListeningPorts()) > 0 {
		b, _ := json.Marshal(rep.GetListeningPorts())
		portsJSON = string(b)
	}

	metric := &store.NodeMetric{
		NodeID:          nodeID,
		CPUPercent:      rep.GetCpuPercent(),
		Load1:           rep.GetLoad1(),
		Load5:           rep.GetLoad5(),
		Load15:          rep.GetLoad15(),
		MemTotalBytes:   rep.GetMemTotalBytes(),
		MemUsedBytes:    rep.GetMemUsedBytes(),
		MemPercent:      rep.GetMemPercent(),
		SwapPercent:     rep.GetSwapPercent(),
		MaxDiskPercent:  maxDisk,
		MaxInodePercent: maxInode,
		DisksJSON:       string(disksJSON),
		NetRxBps:        rep.GetNetRxBytesPerSec(),
		NetTxBps:        rep.GetNetTxBytesPerSec(),
		FDAllocated:     rep.GetFdAllocated(),
		FDMax:           rep.GetFdMax(),
		TCPEstablished:  rep.GetTcpEstablished(),
		TCPTimeWait:     rep.GetTcpTimeWait(),
		TCPCloseWait:    rep.GetTcpCloseWait(),
		ZombieCount:     rep.GetZombieCount(),
		OOMKillDelta:    rep.GetOomKillCount(),
		UptimeSec:       rep.GetUptimeSec(),
	}
	if err := h.repo.SaveNodeMetric(ctx, metric); err != nil {
		log.Printf("[hub] save metrics for %s failed: %v", nodeID, err)
	}

	metricsSnap, _ := json.Marshal(metric)
	if err := h.repo.UpdateNodeHeartbeat(ctx, nodeID, string(metricsSnap), portsJSON); err != nil {
		log.Printf("[hub] update heartbeat for %s failed: %v", nodeID, err)
	}

	h.evaluateMetricAlerts(ctx, nodeID, metric)
}

func (h *SessionHub) effectiveMetricsAlertForNode(nodeID string) (store.MetricsAlertSettings, bool) {
	h.settingsMu.RLock()
	cfg := h.metricsAlertCfg
	disabled := h.nodeAlertDisabled[nodeID]
	h.settingsMu.RUnlock()
	return cfg, disabled
}

// GetMetricsAlertSettings returns the current effective runtime host metrics alert configuration.
func (h *SessionHub) GetMetricsAlertSettings() store.MetricsAlertSettingsResponse {
	h.settingsMu.RLock()
	resp := store.MetricsAlertSettingsResponse{
		MetricsAlertSettings: h.metricsAlertCfg,
		Source:               h.metricsAlertSource,
		UpdatedBy:            h.metricsAlertUpdatedBy,
	}
	if !h.metricsAlertUpdatedAt.IsZero() {
		resp.UpdatedAt = tz.InUTC8(h.metricsAlertUpdatedAt).Format(time.RFC3339)
	}
	h.settingsMu.RUnlock()
	return resp
}

// UpdateMetricsAlertSettings validates, persists, and hot-applies runtime host metrics alert settings.
func (h *SessionHub) UpdateMetricsAlertSettings(ctx context.Context, settings store.MetricsAlertSettings, actor, source string) (store.MetricsAlertSettingsResponse, error) {
	if err := store.ValidateMetricsAlertSettings(settings); err != nil {
		return store.MetricsAlertSettingsResponse{}, err
	}
	raw, err := json.Marshal(settings)
	if err != nil {
		return store.MetricsAlertSettingsResponse{}, err
	}
	rec := &store.SystemSetting{
		Key:       store.SettingKeyMetricsAlert,
		ValueJSON: string(raw),
		UpdatedBy: actor,
	}
	if h.repo != nil {
		if err := h.repo.SaveSystemSetting(ctx, rec); err != nil {
			return store.MetricsAlertSettingsResponse{}, err
		}
	} else {
		rec.UpdatedAt = tz.Now()
	}

	h.settingsMu.Lock()
	h.metricsAlertCfg = settings
	h.metricsAlertSource = "db"
	h.metricsAlertUpdatedBy = actor
	h.metricsAlertUpdatedAt = rec.UpdatedAt
	h.settingsMu.Unlock()

	h.applyMetricsAlertRuntimeSideEffects(settings)

	if h.repo != nil {
		_ = h.repo.CreateAuditLog(ctx, &store.AuditLog{
			Source:  source,
			Actor:   actor,
			Action:  "update_metrics_alert_settings",
			Target:  store.SettingKeyMetricsAlert,
			Detail:  string(raw),
			Allowed: true,
		})
	}

	resp := h.GetMetricsAlertSettings()
	h.publishGlobalEvent(GlobalEvent{
		Type:        "settings.metrics_alert_updated",
		Title:       "Host metrics alert settings updated",
		Detail:      fmt.Sprintf("enabled=%t cpu=%.1f%% mem=%.1f%% disk=%.1f%% inode=%.1f%% consecutive=%d hysteresis=%.1f%% recovery=%d suppress=%ds oom=%t", settings.Enabled, settings.CPUThreshold, settings.MemThreshold, settings.DiskThreshold, settings.InodeThreshold, settings.ConsecutiveCount, settings.HysteresisPercent, settings.RecoveryConsecutiveCount, settings.SuppressSeconds, settings.OOMAlertEnabled),
		Severity:    "info",
		TimestampMs: time.Now().UnixMilli(),
		Data:        resp,
	})
	return resp, nil
}

// ResetMetricsAlertSettings removes the persisted DB override and restores baseline config defaults.
func (h *SessionHub) ResetMetricsAlertSettings(ctx context.Context, actor, source string) (store.MetricsAlertSettingsResponse, error) {
	if h.repo != nil {
		if err := h.repo.DeleteSystemSetting(ctx, store.SettingKeyMetricsAlert); err != nil {
			return store.MetricsAlertSettingsResponse{}, err
		}
	}
	defaults := defaultMetricsAlertSettings(h.cfg)
	h.settingsMu.Lock()
	h.metricsAlertCfg = defaults
	h.metricsAlertSource = "config"
	h.metricsAlertUpdatedBy = ""
	h.metricsAlertUpdatedAt = time.Time{}
	h.settingsMu.Unlock()

	h.applyMetricsAlertRuntimeSideEffects(defaults)

	raw, _ := json.Marshal(defaults)
	if h.repo != nil {
		_ = h.repo.CreateAuditLog(ctx, &store.AuditLog{
			Source:  source,
			Actor:   actor,
			Action:  "reset_metrics_alert_settings",
			Target:  store.SettingKeyMetricsAlert,
			Detail:  string(raw),
			Allowed: true,
		})
	}

	resp := h.GetMetricsAlertSettings()
	h.publishGlobalEvent(GlobalEvent{
		Type:        "settings.metrics_alert_updated",
		Title:       "Host metrics alert settings reset to config defaults",
		Detail:      fmt.Sprintf("source=config enabled=%t suppress=%ds", defaults.Enabled, defaults.SuppressSeconds),
		Severity:    "info",
		TimestampMs: time.Now().UnixMilli(),
		Data:        resp,
	})
	return resp, nil
}

func (h *SessionHub) applyMetricsAlertRuntimeSideEffects(settings store.MetricsAlertSettings) {
	if h.notifier != nil {
		h.notifier.SetSuppressSeconds(settings.SuppressSeconds)
	}
	h.alertMu.Lock()
	if !settings.Enabled {
		h.metricState = make(map[string]*metricThresholdState)
	} else {
		for _, st := range h.metricState {
			if settings.CPUThreshold <= 0 {
				st.cpu = singleMetricState{}
			} else {
				st.cpu.breachCount = 0
				st.cpu.recoveryCount = 0
			}
			if settings.MemThreshold <= 0 {
				st.mem = singleMetricState{}
			} else {
				st.mem.breachCount = 0
				st.mem.recoveryCount = 0
			}
			if settings.DiskThreshold <= 0 {
				st.disk = singleMetricState{}
			} else {
				st.disk.breachCount = 0
				st.disk.recoveryCount = 0
			}
			if settings.InodeThreshold <= 0 {
				st.inode = singleMetricState{}
			} else {
				st.inode.breachCount = 0
				st.inode.recoveryCount = 0
			}
		}
	}
	h.alertMu.Unlock()

	if h.notifier != nil {
		if !settings.Enabled {
			h.notifier.ClearIncidentPrefix("metric:")
		} else {
			if settings.CPUThreshold <= 0 {
				h.notifier.ClearIncidentMatching("metric:", ":cpu")
			}
			if settings.MemThreshold <= 0 {
				h.notifier.ClearIncidentMatching("metric:", ":mem")
			}
			if settings.DiskThreshold <= 0 {
				h.notifier.ClearIncidentMatching("metric:", ":disk")
			}
			if settings.InodeThreshold <= 0 {
				h.notifier.ClearIncidentMatching("metric:", ":inode")
			}
		}
	}
}

// SetNodeMetricsAlertEnabled toggles per-node host metric alerting (works for both online and offline nodes).
func (h *SessionHub) SetNodeMetricsAlertEnabled(ctx context.Context, nodeID string, enabled bool, actor, source string) (*store.Node, error) {
	if h.repo == nil {
		return nil, fmt.Errorf("repository is not initialized")
	}
	node, err := h.repo.SetNodeMetricsAlertEnabled(ctx, nodeID, enabled)
	if err != nil {
		return nil, err
	}

	h.settingsMu.Lock()
	if !enabled {
		h.nodeAlertDisabled[nodeID] = true
	} else {
		delete(h.nodeAlertDisabled, nodeID)
	}
	h.settingsMu.Unlock()

	if !enabled {
		h.alertMu.Lock()
		delete(h.metricState, nodeID)
		h.alertMu.Unlock()
		if h.notifier != nil {
			h.notifier.ClearIncidentPrefix("metric:" + nodeID + ":")
		}
	}

	detail, _ := json.Marshal(map[string]any{
		"node_id":               nodeID,
		"metrics_alert_enabled": enabled,
	})
	_ = h.repo.CreateAuditLog(ctx, &store.AuditLog{
		Source:  source,
		Actor:   actor,
		Action:  "toggle_node_metrics_alert",
		Target:  nodeID,
		Detail:  string(detail),
		Allowed: true,
	})

	stateLabel := "enabled"
	if !enabled {
		stateLabel = "disabled"
	}
	h.publishGlobalEvent(GlobalEvent{
		Type:        "node.metrics_alert_toggled",
		NodeID:      nodeID,
		Title:       fmt.Sprintf("Node %s host metrics alerting %s", formatNodeLabel(nodeID, node), stateLabel),
		Detail:      fmt.Sprintf("node_id=%s metrics_alert_enabled=%t", nodeID, enabled),
		Severity:    "info",
		TimestampMs: time.Now().UnixMilli(),
		Data: map[string]any{
			"node_id":               nodeID,
			"metrics_alert_enabled": enabled,
		},
	})
	return node, nil
}

func evalSingleMetric(val, threshold, hysteresis float64, breachNeed, recoveryNeed int, s *singleMetricState) (trigger bool, recover bool, cleared bool) {
	if threshold <= 0 {
		wasAlerted := s.alerted
		*s = singleMetricState{}
		return false, false, wasAlerted
	}
	if !s.alerted {
		if val >= threshold {
			s.breachCount++
			s.recoveryCount = 0
			if s.breachCount >= breachNeed {
				s.alerted = true
				s.breachCount = 0
				s.recoveryCount = 0
				return true, false, false
			}
		} else {
			s.breachCount = 0
		}
		return false, false, false
	}

	recoverThreshold := threshold - hysteresis
	if recoverThreshold < 0 {
		recoverThreshold = 0
	}
	if val <= recoverThreshold {
		s.recoveryCount++
		if s.recoveryCount >= recoveryNeed {
			s.alerted = false
			s.breachCount = 0
			s.recoveryCount = 0
			return false, true, false
		}
	} else {
		s.recoveryCount = 0
	}
	return false, false, false
}

func (h *SessionHub) evaluateMetricAlerts(ctx context.Context, nodeID string, m *store.NodeMetric) {
	cfg, nodeDisabled := h.effectiveMetricsAlertForNode(nodeID)
	if !cfg.Enabled || nodeDisabled {
		return
	}

	if cfg.OOMAlertEnabled && m.OOMKillDelta > 0 {
		title := fmt.Sprintf("[%s] Kernel OOM Killer detected (%d killed)", nodeID, m.OOMKillDelta)
		h.emitMetricAlert(ctx, nodeID, "oom", title, "critical")
	}

	need := cfg.ConsecutiveCount
	if need <= 0 {
		need = 3
	}
	recNeed := cfg.RecoveryConsecutiveCount
	if recNeed <= 0 {
		recNeed = 3
	}
	hyst := cfg.HysteresisPercent
	if hyst < 0 {
		hyst = 0
	}

	h.alertMu.Lock()
	st, ok := h.metricState[nodeID]
	if !ok {
		st = &metricThresholdState{}
		h.metricState[nodeID] = st
	}

	cpuTrig, cpuRec, cpuCleared := evalSingleMetric(m.CPUPercent, cfg.CPUThreshold, hyst, need, recNeed, &st.cpu)
	memTrig, memRec, memCleared := evalSingleMetric(m.MemPercent, cfg.MemThreshold, hyst, need, recNeed, &st.mem)
	diskTrig, diskRec, diskCleared := evalSingleMetric(m.MaxDiskPercent, cfg.DiskThreshold, hyst, need, recNeed, &st.disk)
	inodeTrig, inodeRec, inodeCleared := evalSingleMetric(m.MaxInodePercent, cfg.InodeThreshold, hyst, need, recNeed, &st.inode)
	h.alertMu.Unlock()

	if h.notifier != nil {
		if cpuCleared {
			h.notifier.ClearIncident(fmt.Sprintf("metric:%s:cpu", nodeID))
		}
		if memCleared {
			h.notifier.ClearIncident(fmt.Sprintf("metric:%s:mem", nodeID))
		}
		if diskCleared {
			h.notifier.ClearIncident(fmt.Sprintf("metric:%s:disk", nodeID))
		}
		if inodeCleared {
			h.notifier.ClearIncident(fmt.Sprintf("metric:%s:inode", nodeID))
		}
	}

	if cpuTrig {
		h.emitMetricAlert(ctx, nodeID, "cpu", fmt.Sprintf("[%s] High CPU usage: %.2f%% (>= %.1f%%)", nodeID, m.CPUPercent, cfg.CPUThreshold), "warning")
	} else if cpuRec {
		h.emitMetricAlert(ctx, nodeID, "cpu", fmt.Sprintf("[%s] CPU usage recovered: %.2f%%", nodeID, m.CPUPercent), "recovery")
	}
	if memTrig {
		h.emitMetricAlert(ctx, nodeID, "mem", fmt.Sprintf("[%s] High Memory usage: %.2f%% (>= %.1f%%)", nodeID, m.MemPercent, cfg.MemThreshold), "warning")
	} else if memRec {
		h.emitMetricAlert(ctx, nodeID, "mem", fmt.Sprintf("[%s] Memory usage recovered: %.2f%%", nodeID, m.MemPercent), "recovery")
	}
	if diskTrig {
		h.emitMetricAlert(ctx, nodeID, "disk", fmt.Sprintf("[%s] High Disk usage: %.2f%% (>= %.1f%%)", nodeID, m.MaxDiskPercent, cfg.DiskThreshold), "warning")
	} else if diskRec {
		h.emitMetricAlert(ctx, nodeID, "disk", fmt.Sprintf("[%s] Disk usage recovered: %.2f%%", nodeID, m.MaxDiskPercent), "recovery")
	}
	if inodeTrig {
		h.emitMetricAlert(ctx, nodeID, "inode", fmt.Sprintf("[%s] High Inode usage: %.2f%% (>= %.1f%%)", nodeID, m.MaxInodePercent, cfg.InodeThreshold), "warning")
	} else if inodeRec {
		h.emitMetricAlert(ctx, nodeID, "inode", fmt.Sprintf("[%s] Inode usage recovered: %.2f%%", nodeID, m.MaxInodePercent), "recovery")
	}
}

func (h *SessionHub) emitMetricAlert(ctx context.Context, nodeID, metricKey, title, severity string) {
	h.publishGlobalEvent(GlobalEvent{
		Type:        "node.metric_alert",
		NodeID:      nodeID,
		Title:       title,
		Severity:    severity,
		TimestampMs: time.Now().UnixMilli(),
	})
	if h.notifier != nil {
		var node *store.Node
		if h.repo != nil {
			node, _ = h.repo.GetNode(ctx, nodeID)
		}
		hostLabel := formatNodeLabel(nodeID, node)
		key := fmt.Sprintf("metric:%s:%s", nodeID, metricKey)
		msg := notifier.Message{
			DedupeKey:   key,
			IncidentKey: key,
			Title:       title,
			Content:     title,
			Severity:    severity,
			NodeID:      nodeID,
			Host:        hostLabel,
			Service:     metricKey,
			EventType:   "METRIC_ALERT",
		}
		if h.notifier.Reserve(msg) {
			go func() {
				if err := h.notifier.Dispatch(context.Background(), msg); err != nil {
					log.Printf("[alert] metric notify failed (%s/%s): %v", nodeID, metricKey, err)
				}
			}()
		}
	}
}

func (h *SessionHub) handleTaskStreamEvent(ctx context.Context, ev *talospb.TaskStreamEvent) {
	stageStr := stageName(ev.GetStage())
	chunk := TaskChunkEvent{
		TaskID:      ev.GetTaskId(),
		ServiceName: ev.GetServiceName(),
		Stage:       stageStr,
		Chunk:       ev.GetChunk(),
		ExitCode:    ev.GetExitCode(),
		DurationMs:  ev.GetDurationMs(),
		TimestampMs: ev.GetTimestampMs(),
	}

	isTerminal := ev.GetStage() == talospb.TaskStage_TASK_STAGE_FINISHED ||
		ev.GetStage() == talospb.TaskStage_TASK_STAGE_FAILED ||
		ev.GetStage() == talospb.TaskStage_TASK_STAGE_CANCELLED

	ts := h.getOrCreateTaskStream(ev.GetTaskId())
	if isTerminal {
		ts.mu.Lock()
		fullOutput := strings.TrimRight(ts.outputBuf.String(), "\n")
		if ev.GetChunk() != "" && fullOutput == "" {
			fullOutput = ev.GetChunk()
		}
		truncated := ts.truncated
		ts.mu.Unlock()

		// Persist terminal status & output BEFORE marking done and notifying subscribers,
		// so WaitTaskCompletion / SSE callers reading DB on completion never observe stale "running" rows.
		if !strings.HasPrefix(ev.GetTaskId(), "heal:") {
			_ = h.repo.FinalizeTaskExecution(
				ctx,
				ev.GetTaskId(),
				stageStr,
				ev.GetExitCode(),
				fullOutput,
				truncated,
				ev.GetDurationMs(),
				tz.Now(),
			)
		}

		ts.mu.Lock()
		ts.updatedAt = time.Now()
		if len(ts.chunks) < 5000 {
			ts.chunks = append(ts.chunks, chunk)
		}
		ts.done = true
		ts.finalStage = stageStr
		ts.finalOutput = fullOutput
		ts.exitCode = ev.GetExitCode()
		ts.durationMs = ev.GetDurationMs()
		subs := make([]chan TaskChunkEvent, 0, len(ts.subs))
		for sub := range ts.subs {
			subs = append(subs, sub)
		}
		ts.mu.Unlock()

		for _, sub := range subs {
			select {
			case sub <- chunk:
			default:
			}
		}
		return
	}

	ts.mu.Lock()
	ts.updatedAt = time.Now()
	if len(ts.chunks) < 5000 {
		ts.chunks = append(ts.chunks, chunk)
	}
	if ev.GetStage() == talospb.TaskStage_TASK_STAGE_STDOUT || ev.GetStage() == talospb.TaskStage_TASK_STAGE_STDERR {
		if ts.outputBuf.Len() < maxStoredTaskOutputBytes {
			if ev.GetStage() == talospb.TaskStage_TASK_STAGE_STDERR {
				ts.outputBuf.WriteString("[stderr] ")
			}
			ts.outputBuf.WriteString(ev.GetChunk())
			ts.outputBuf.WriteByte('\n')
		} else {
			ts.truncated = true
		}
	}
	subs := make([]chan TaskChunkEvent, 0, len(ts.subs))
	for sub := range ts.subs {
		subs = append(subs, sub)
	}
	ts.mu.Unlock()

	for _, sub := range subs {
		select {
		case sub <- chunk:
		default:
		}
	}

	if !strings.HasPrefix(ev.GetTaskId(), "heal:") && ev.GetStage() == talospb.TaskStage_TASK_STAGE_STARTED {
		_ = h.repo.UpdateTaskStarted(ctx, ev.GetTaskId(), tz.Now())
	}
}

func (h *SessionHub) handleHealEvent(ctx context.Context, nodeID string, ev *talospb.HealEventReport) {
	evType := healTypeName(ev.GetEventType())
	stateKey := nodeID + "::" + ev.GetServiceName()

	h.alertMu.Lock()
	if (evType == "EXHAUSTED" || evType == "DOWN") && h.healState[stateKey] == evType {
		h.alertMu.Unlock()
		return
	}
	if evType == "RECOVERED" {
		delete(h.healState, stateKey)
	} else {
		h.healState[stateKey] = evType
	}
	h.alertMu.Unlock()

	downAt := tz.Now()
	if ev.GetDownAtMs() > 0 {
		downAt = tz.InUTC8(time.UnixMilli(ev.GetDownAtMs()))
	}
	var recoveredAt *time.Time
	if ev.GetRecoveredAtMs() > 0 {
		t := tz.InUTC8(time.UnixMilli(ev.GetRecoveredAtMs()))
		recoveredAt = &t
	}

	model := &store.HealEvent{
		EventID:             ev.GetEventId(),
		NodeID:              nodeID,
		ServiceID:           ev.GetServiceId(),
		ServiceName:         ev.GetServiceName(),
		Env:                 ev.GetEnv(),
		EventType:           evType,
		Reason:              ev.GetReason(),
		RestartCount:        ev.GetRestartCount(),
		RestartLimit:        ev.GetRestartLimit(),
		DownAt:              downAt,
		RecoveredAt:         recoveredAt,
		DurationMs:          ev.GetDurationMs(),
		LogSnapshot:         ev.GetLogSnapshot(),
		MetricsSnapshotJSON: ev.GetMetricsSnapshotJson(),
		LastCmdOutput:       ev.GetLastCmdOutput(),
	}
	if err := h.repo.CreateHealEvent(ctx, model); err != nil {
		log.Printf("[hub] save heal event failed: %v", err)
	}

	node, _ := h.repo.GetNode(ctx, nodeID)
	hostLabel := formatNodeLabel(nodeID, node)
	var owner, mailTo string
	if ev.GetServiceId() > 0 {
		if svc, err := h.repo.GetService(ctx, ev.GetServiceId()); err == nil {
			owner = svc.Owner
			mailTo = svc.MailTo
		}
	}

	severity, title, content := formatHealAlertPayload(evType, hostLabel, ev)
	h.publishGlobalEvent(GlobalEvent{
		Type:        "service.heal",
		NodeID:      nodeID,
		Title:       title,
		Detail:      ev.GetLastCmdOutput(),
		Severity:    severity,
		TimestampMs: time.Now().UnixMilli(),
		Data:        model,
	})

	h.aiMu.RLock()
	hook := h.aiHook
	h.aiMu.RUnlock()
	shouldAI := h.cfg.AI.AutoDiagnoseOnAlert && evType != "RECOVERED" && hook != nil

	msg := notifier.Message{
		DedupeKey:   fmt.Sprintf("heal:%s:%s:%s", nodeID, ev.GetServiceName(), evType),
		IncidentKey: fmt.Sprintf("heal:%s:%s", nodeID, ev.GetServiceName()),
		Title:       title,
		Content:     content,
		Severity:    severity,
		NodeID:      nodeID,
		Host:        hostLabel,
		Service:     ev.GetServiceName(),
		Env:         ev.GetEnv(),
		Owner:       owner,
		EventType:   evType,
		MailTo:      mailTo,
	}
	shouldNotify := h.notifier != nil && h.notifier.Reserve(msg)

	if shouldAI || shouldNotify {
		go func() {
			var aiDiag string
			if shouldAI {
				diagCh := make(chan string, 1)
				go func() {
					diagCh <- hook.DiagnoseHealEvent(context.Background(), model, node)
				}()
				select {
				case aiDiag = <-diagCh:
				case <-time.After(8 * time.Second):
				}
			}
			if shouldNotify {
				msg.AIDiagnosis = aiDiag
				err := h.notifier.Dispatch(context.Background(), msg)
				entry := store.AuditLog{Source: "alert", Actor: "system", Action: "heal_notify", Target: model.EventID, Allowed: err == nil, Detail: "gateway_accepted"}
				if !h.notifier.HasChannel(msg) {
					entry.Allowed = false
					entry.Detail = "no_channel"
					entry.Reason = "not_configured"
				} else if err != nil {
					entry.Detail = "dispatch_failed"
					entry.Reason = "channel_error"
					log.Printf("[alert] dispatch failed for event %s", model.EventID)
				}
				if e := h.repo.CreateAuditLog(context.Background(), &entry); e != nil {
					log.Printf("[alert] unable to save notification audit for %s", model.EventID)
				}
			}
		}()
	}
}

// SendTestAlert dispatches a synthetic test alert to verify configured mail/DingTalk/webhook channels.
func (h *SessionHub) SendTestAlert(ctx context.Context, mailTo string) error {
	if h.notifier == nil {
		return fmt.Errorf("notifier is not initialized")
	}
	if !h.cfg.Alert.Enabled {
		return fmt.Errorf("alerting is disabled in server configuration (alert.enabled = false)")
	}
	return h.notifier.Notify(ctx, notifier.Message{
		Title:       "[通知测试] Talos 2.0 服务自愈告警通道验证",
		Content:     "Talos 2.0 邮件(/mail)与钉钉(/dingtalk -> test)通知通道验证成功。",
		Severity:    "recovery",
		Host:        "talos-server (devops)",
		Service:     "talos-alert-test",
		Env:         "prod",
		Owner:       "DevOps",
		EventType:   "TEST",
		AIDiagnosis: "AI 自动根因诊断已启用，异常事件将附带根因分析与排查建议。",
		MailTo:      strings.TrimSpace(mailTo),
	})
}

func formatNodeLabel(nodeID string, node *store.Node) string {
	if node == nil {
		return nodeID
	}
	hostname := strings.TrimSpace(node.Hostname)
	ip := strings.TrimSpace(node.PrimaryIP)
	switch {
	case hostname != "" && ip != "":
		return fmt.Sprintf("%s (%s)", hostname, ip)
	case hostname != "":
		return hostname
	case ip != "":
		return ip
	default:
		return nodeID
	}
}

func formatHealAlertPayload(evType, hostLabel string, ev *talospb.HealEventReport) (severity, title, content string) {
	badge := "[服务异常]"
	severity = "warning"
	switch evType {
	case "RECOVERED":
		badge = "[服务恢复]"
		severity = "recovery"
	case "EXHAUSTED":
		badge = "[自愈耗尽]"
		severity = "critical"
	}

	svcLabel := ev.GetServiceName()
	if env := strings.TrimSpace(ev.GetEnv()); env != "" {
		svcLabel = fmt.Sprintf("%s (%s)", svcLabel, env)
	}
	title = fmt.Sprintf("%s [%s] %s", badge, hostLabel, svcLabel)

	var b strings.Builder
	b.WriteString(fmt.Sprintf("原因: %s\n事件: %s (重启次数: %d/%d)",
		ev.GetReason(), evType, ev.GetRestartCount(), ev.GetRestartLimit()))
	if evType == "RECOVERED" && ev.GetDurationMs() > 0 {
		b.WriteString(fmt.Sprintf("\n恢复耗时: %.1fs (%dms)", float64(ev.GetDurationMs())/1000, ev.GetDurationMs()))
	}
	if out := truncateText(ev.GetLastCmdOutput(), 1000); out != "" {
		b.WriteString("\n自愈命令输出:\n" + out)
	}
	if snap := truncateText(ev.GetLogSnapshot(), 1500); snap != "" {
		b.WriteString("\n错误日志快照:\n" + snap)
	}
	return severity, title, b.String()
}

func truncateText(s string, maxLen int) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || maxLen <= 0 {
		return trimmed
	}
	runes := []rune(trimmed)
	if len(runes) <= maxLen {
		return trimmed
	}
	return string(runes[:maxLen]) + "...(truncated)"
}

func (h *SessionHub) getOrCreateTaskStream(taskID string) *taskStreamState {
	h.tasksMu.Lock()
	defer h.tasksMu.Unlock()
	st, ok := h.taskStreams[taskID]
	if !ok {
		st = &taskStreamState{
			updatedAt: time.Now(),
			subs:      make(map[chan TaskChunkEvent]struct{}),
		}
		h.taskStreams[taskID] = st
	}
	return st
}

// SubscribeTask returns buffered chunks and a live channel for real-time task output streaming.
func (h *SessionHub) SubscribeTask(taskID string) (history []TaskChunkEvent, ch <-chan TaskChunkEvent, done bool, unsubscribe func()) {
	ts := h.getOrCreateTaskStream(taskID)
	sub := make(chan TaskChunkEvent, 128)

	ts.mu.Lock()
	history = make([]TaskChunkEvent, len(ts.chunks))
	copy(history, ts.chunks)
	done = ts.done
	if !done {
		ts.subs[sub] = struct{}{}
	}
	ts.mu.Unlock()

	if done {
		close(sub)
		return history, sub, true, func() {}
	}
	return history, sub, false, func() {
		ts.mu.Lock()
		delete(ts.subs, sub)
		ts.mu.Unlock()
	}
}

// SubscribeEvents subscribes to cluster-wide real-time node & self-healing events.
func (h *SessionHub) SubscribeEvents() (<-chan GlobalEvent, func()) {
	sub := make(chan GlobalEvent, 64)
	h.eventsMu.Lock()
	h.eventSubs[sub] = struct{}{}
	h.eventsMu.Unlock()
	return sub, func() {
		h.eventsMu.Lock()
		delete(h.eventSubs, sub)
		h.eventsMu.Unlock()
	}
}

// PublishGlobalEvent broadcasts an operational event to all SSE subscribers.
func (h *SessionHub) PublishGlobalEvent(ev GlobalEvent) {
	h.publishGlobalEvent(ev)
}

// ClearServiceHealState clears cached DOWN/EXHAUSTED alert-deduplication entries for the given
// nodes and service names so re-enabling or renaming a service starts with a clean alert slate.
func (h *SessionHub) ClearServiceHealState(nodeIDs []string, serviceNames ...string) {
	names := make([]string, 0, len(serviceNames))
	seenName := make(map[string]struct{}, len(serviceNames))
	for _, raw := range serviceNames {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if _, ok := seenName[trimmed]; !ok {
			seenName[trimmed] = struct{}{}
			names = append(names, trimmed)
		}
	}
	if len(names) == 0 {
		return
	}

	resolvedNodes := make(map[string]struct{}, len(nodeIDs)*2)
	for _, raw := range nodeIDs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		resolvedNodes[trimmed] = struct{}{}
		if sess := h.findSessionByKey(trimmed); sess != nil && sess.nodeID != "" {
			resolvedNodes[sess.nodeID] = struct{}{}
		}
	}

	h.alertMu.Lock()
	if len(resolvedNodes) == 0 {
		for k := range h.healState {
			for _, name := range names {
				if strings.HasSuffix(k, "::"+name) {
					delete(h.healState, k)
					break
				}
			}
		}
	} else {
		for nid := range resolvedNodes {
			for _, name := range names {
				delete(h.healState, nid+"::"+name)
			}
		}
	}
	h.alertMu.Unlock()

	if h.notifier != nil {
		if len(resolvedNodes) == 0 {
			for _, name := range names {
				h.notifier.ClearIncidentMatching("heal:", ":"+name)
			}
		} else {
			for nid := range resolvedNodes {
				for _, name := range names {
					h.notifier.ClearIncident(fmt.Sprintf("heal:%s:%s", nid, name))
				}
			}
		}
	}
}

func (h *SessionHub) publishGlobalEvent(ev GlobalEvent) {
	h.eventsMu.Lock()
	subs := make([]chan GlobalEvent, 0, len(h.eventSubs))
	for ch := range h.eventSubs {
		subs = append(subs, ch)
	}
	h.eventsMu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

// DispatchTask validates, audits, persists, and dispatches a command to an online node.
func (h *SessionHub) DispatchTask(ctx context.Context, nodeID, command, workDir, runAsUser string, timeoutSec int32, source, caller string, readOnlyCheck bool) (*store.TaskExecution, error) {
	if err := h.guard.Validate(command); err != nil {
		_ = h.repo.CreateAuditLog(ctx, &store.AuditLog{
			Source:  source,
			Actor:   caller,
			Action:  "execute_command",
			Target:  nodeID,
			Detail:  command,
			Allowed: false,
			Reason:  err.Error(),
		})
		return nil, err
	}
	if readOnlyCheck {
		if err := h.guard.ValidateReadOnly(command); err != nil {
			_ = h.repo.CreateAuditLog(ctx, &store.AuditLog{
				Source:  source,
				Actor:   caller,
				Action:  "execute_command",
				Target:  nodeID,
				Detail:  command,
				Allowed: false,
				Reason:  err.Error(),
			})
			return nil, err
		}
	}

	sess := h.getSession(nodeID)
	if sess == nil {
		return nil, fmt.Errorf("node %q is offline or not connected", nodeID)
	}

	if timeoutSec <= 0 {
		timeoutSec = 60
	}
	taskID := uuid.NewString()
	taskRec := &store.TaskExecution{
		TaskID:    taskID,
		NodeID:    nodeID,
		Source:    source,
		Caller:    caller,
		Command:   command,
		WorkDir:   workDir,
		RunAsUser: runAsUser,
		Status:    "pending",
	}
	if err := h.repo.CreateTaskExecution(ctx, taskRec); err != nil {
		return nil, err
	}
	_ = h.repo.CreateAuditLog(ctx, &store.AuditLog{
		Source:  source,
		Actor:   caller,
		Action:  "execute_command",
		Target:  nodeID,
		Detail:  command,
		Allowed: true,
	})

	h.getOrCreateTaskStream(taskID)

	if err := sess.send(&talospb.ServerMessage{
		RequestId:   taskID,
		TimestampMs: time.Now().UnixMilli(),
		Payload: &talospb.ServerMessage_RunTask{
			RunTask: &talospb.RunTaskCommand{
				TaskId:     taskID,
				Command:    command,
				WorkDir:    workDir,
				RunAsUser:  runAsUser,
				TimeoutSec: timeoutSec,
				Source:     source,
			},
		},
	}); err != nil {
		_ = h.repo.FinalizeTaskExecution(ctx, taskID, "failed", -1, err.Error(), false, 0, tz.Now())
		return nil, fmt.Errorf("send task to node %s: %w", nodeID, err)
	}
	return taskRec, nil
}

// WaitTaskCompletion blocks until a task finishes or ctx expires, returning the persisted record.
func (h *SessionHub) WaitTaskCompletion(ctx context.Context, taskID string) (*store.TaskExecution, error) {
	_, ch, done, unsub := h.SubscribeTask(taskID)
	defer unsub()
	if !done {
		for {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case ev, ok := <-ch:
				if !ok {
					done = true
					break
				}
				if ev.Stage == "finished" || ev.Stage == "failed" || ev.Stage == "cancelled" {
					done = true
				}
			}
			if done {
				break
			}
		}
	}
	rec, err := h.repo.GetTaskExecution(ctx, taskID)
	ts := h.getOrCreateTaskStream(taskID)
	ts.mu.Lock()
	tsDone := ts.done
	finalStage := ts.finalStage
	finalOutput := ts.finalOutput
	exitCode := ts.exitCode
	durationMs := ts.durationMs
	truncated := ts.truncated
	ts.mu.Unlock()

	if tsDone && finalStage != "" {
		if err != nil {
			return &store.TaskExecution{
				TaskID:     taskID,
				Status:     finalStage,
				Output:     finalOutput,
				ExitCode:   exitCode,
				DurationMs: durationMs,
				Truncated:  truncated,
			}, nil
		}
		if rec != nil && (rec.Status == "running" || rec.Status == "pending" || (rec.Output == "" && finalOutput != "")) {
			rec.Status = finalStage
			rec.Output = finalOutput
			rec.ExitCode = exitCode
			rec.DurationMs = durationMs
			rec.Truncated = truncated
		}
	}
	return rec, err
}

// CancelTask sends a cancellation signal for a running task to its target node.
func (h *SessionHub) CancelTask(ctx context.Context, taskID string) error {
	t, err := h.repo.GetTaskExecution(ctx, taskID)
	if err != nil {
		return err
	}
	sess := h.getSession(t.NodeID)
	if sess == nil {
		return fmt.Errorf("node %q is offline", t.NodeID)
	}
	return sess.send(&talospb.ServerMessage{
		RequestId:   uuid.NewString(),
		TimestampMs: time.Now().UnixMilli(),
		Payload: &talospb.ServerMessage_CancelTask{
			CancelTask: &talospb.CancelTaskCommand{TaskId: taskID},
		},
	})
}

// SendControl pushes runtime control updates (maintain mode, collect interval, restart service) to an agent.
func (h *SessionHub) SendControl(ctx context.Context, nodeID string, cmd *talospb.ControlAgentCommand, actor, source string) error {
	sess := h.getSession(nodeID)
	if sess == nil {
		return fmt.Errorf("node %q is offline", nodeID)
	}
	if err := sess.send(&talospb.ServerMessage{
		RequestId:   uuid.NewString(),
		TimestampMs: time.Now().UnixMilli(),
		Payload:     &talospb.ServerMessage_Control{Control: cmd},
	}); err != nil {
		return err
	}
	if cmd.GetHasMaintainMode() {
		_ = h.repo.SetNodeMaintainMode(ctx, nodeID, cmd.GetMaintainMode())
	}
	detail, _ := json.Marshal(cmd)
	_ = h.repo.CreateAuditLog(ctx, &store.AuditLog{
		Source:  source,
		Actor:   actor,
		Action:  "control_agent",
		Target:  nodeID,
		Detail:  string(detail),
		Allowed: true,
	})
	return nil
}

// SyncNodeServices pushes updated service specs to a target node (by nodeID or IP) if connected.
func (h *SessionHub) SyncNodeServices(ctx context.Context, targetKey string) {
	sess := h.findSessionByKey(targetKey)
	if sess == nil {
		return
	}
	svcs, err := h.repo.GetServicesForNode(ctx, sess.nodeID, sess.primaryIP)
	if err != nil {
		log.Printf("[hub] sync services load error for %s: %v", sess.nodeID, err)
		return
	}
	specs := make([]*talospb.ServiceSpec, 0, len(svcs))
	for _, s := range svcs {
		specs = append(specs, s.ToProto())
	}
	if err := sess.send(&talospb.ServerMessage{
		RequestId:   uuid.NewString(),
		TimestampMs: time.Now().UnixMilli(),
		Payload: &talospb.ServerMessage_SyncServices{
			SyncServices: &talospb.SyncServicesCommand{Services: specs},
		},
	}); err != nil {
		log.Printf("[hub] push sync services to %s failed: %v", sess.nodeID, err)
	}
}

// RequestLogRead synchronously requests tail lines from a remote node over its active gRPC stream.
func (h *SessionHub) RequestLogRead(ctx context.Context, nodeID string, req *talospb.LogReadRequest) (*talospb.LogReadResponse, error) {
	sess := h.getSession(nodeID)
	if sess == nil {
		return nil, fmt.Errorf("node %q is offline", nodeID)
	}
	reqID := uuid.NewString()
	ch := h.registerPending(reqID)
	defer h.clearPending(reqID)

	if err := sess.send(&talospb.ServerMessage{
		RequestId:   reqID,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     &talospb.ServerMessage_LogRequest{LogRequest: req},
	}); err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case raw := <-ch:
		resp, ok := raw.(*talospb.LogReadResponse)
		if !ok {
			return nil, fmt.Errorf("unexpected log response payload")
		}
		return resp, nil
	}
}

// RequestFileSync pushes a file/config/script to an agent and awaits its verification response.
func (h *SessionHub) RequestFileSync(ctx context.Context, nodeID string, cmd *talospb.FileSyncCommand, actor, source string) (*talospb.FileSyncResponse, error) {
	if cmd.GetPostCmd() != "" {
		if err := h.guard.Validate(cmd.GetPostCmd()); err != nil {
			_ = h.repo.CreateAuditLog(ctx, &store.AuditLog{
				Source:  source,
				Actor:   actor,
				Action:  "sync_file",
				Target:  nodeID + ":" + cmd.GetTargetPath(),
				Detail:  cmd.GetPostCmd(),
				Allowed: false,
				Reason:  err.Error(),
			})
			return nil, err
		}
	}

	sess := h.getSession(nodeID)
	if sess == nil {
		return nil, fmt.Errorf("node %q is offline", nodeID)
	}
	reqID := uuid.NewString()
	ch := h.registerPending(reqID)
	defer h.clearPending(reqID)

	if err := sess.send(&talospb.ServerMessage{
		RequestId:   reqID,
		TimestampMs: time.Now().UnixMilli(),
		Payload:     &talospb.ServerMessage_FileSync{FileSync: cmd},
	}); err != nil {
		return nil, err
	}

	_ = h.repo.CreateAuditLog(ctx, &store.AuditLog{
		Source:  source,
		Actor:   actor,
		Action:  "sync_file",
		Target:  nodeID + ":" + cmd.GetTargetPath(),
		Detail:  fmt.Sprintf("bytes=%d post_cmd=%s", len(cmd.GetContent()), cmd.GetPostCmd()),
		Allowed: true,
	})

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case raw := <-ch:
		resp, ok := raw.(*talospb.FileSyncResponse)
		if !ok {
			return nil, fmt.Errorf("unexpected file sync response payload")
		}
		return resp, nil
	}
}

// RunMaintenanceLoops runs periodic node offline detection, metric pruning, and task stream cleanup.
func (h *SessionHub) RunMaintenanceLoops(ctx context.Context) {
	offlineTicker := time.NewTicker(10 * time.Second)
	pruneTicker := time.NewTicker(1 * time.Hour)
	defer offlineTicker.Stop()
	defer pruneTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-offlineTicker.C:
			h.checkOfflineNodes(ctx)
			h.cleanupFinishedTaskStreams(5 * time.Minute)
		case <-pruneTicker.C:
			days := h.cfg.Database.RetentionDays
			if days <= 0 {
				days = 7
			}
			cutoff := tz.Now().AddDate(0, 0, -days)
			if removed, err := h.repo.PurgeOldMetrics(ctx, cutoff); err != nil {
				log.Printf("[hub] purge expired node_metrics failed: %v", err)
			} else if removed > 0 {
				log.Printf("[hub] purged %d expired node_metrics rows", removed)
			}
		}
	}
}

func (h *SessionHub) offlineTimeout() time.Duration {
	sec := 45
	if h.cfg != nil && h.cfg.NodeOfflineTimeoutSec > 0 {
		sec = h.cfg.NodeOfflineTimeoutSec
	}
	return time.Duration(sec) * time.Second
}

func (h *SessionHub) freshSessionNodeIDs(cutoff time.Time) []string {
	h.sessMu.RLock()
	defer h.sessMu.RUnlock()
	out := make([]string, 0, len(h.sessions))
	for id, sess := range h.sessions {
		if sess != nil && !sess.lastSeen().Before(cutoff) {
			out = append(out, id)
		}
	}
	return out
}

func (h *SessionHub) hasFreshSession(nodeID string, cutoff time.Time) bool {
	h.sessMu.RLock()
	sess := h.sessions[nodeID]
	h.sessMu.RUnlock()
	return sess != nil && !sess.lastSeen().Before(cutoff)
}

func (h *SessionHub) checkOfflineNodes(ctx context.Context) {
	h.checkOfflineNodesAt(ctx, tz.Now())
}

func (h *SessionHub) checkOfflineNodesAt(ctx context.Context, now time.Time) {
	timeout := h.offlineTimeout()
	cutoff := now.Add(-timeout)
	activeIDs := h.freshSessionNodeIDs(cutoff)

	ids, err := h.repo.MarkStaleNodesOffline(ctx, cutoff, activeIDs...)
	if err != nil {
		log.Printf("[hub] mark stale nodes offline failed: %v", err)
		return
	}
	for _, id := range ids {
		// Re-check in-memory session after DB update in case the agent reconnected
		// or sent fresh traffic while the DB update waited on a lock.
		if h.hasFreshSession(id, cutoff) {
			log.Printf("[hub] skip stale offline alert for %s: active session has fresh heartbeat", id)
			continue
		}
		title := fmt.Sprintf("Node %s heartbeat timed out (offline)", id)
		log.Printf("[hub] %s", title)
		h.publishGlobalEvent(GlobalEvent{
			Type:        "node.offline",
			NodeID:      id,
			Title:       title,
			Severity:    "warning",
			TimestampMs: time.Now().UnixMilli(),
		})
		if h.notifier != nil {
			if err := h.notifier.Notify(ctx, notifier.Message{
				DedupeKey: "node-offline:" + id,
				Title:     title,
				Content:   title,
				Severity:  "warning",
				NodeID:    id,
				Host:      id,
				EventType: "NODE_OFFLINE",
			}); err != nil {
				log.Printf("[alert] node offline notify failed (%s): %v", id, err)
			}
		}
	}
}

func (h *SessionHub) cleanupFinishedTaskStreams(ttl time.Duration) {
	cutoff := time.Now().Add(-ttl)
	h.tasksMu.Lock()
	for id, st := range h.taskStreams {
		st.mu.Lock()
		shouldDelete := st.done && len(st.subs) == 0 && st.updatedAt.Before(cutoff)
		st.mu.Unlock()
		if shouldDelete {
			delete(h.taskStreams, id)
		}
	}
	h.tasksMu.Unlock()
}

func (h *SessionHub) getSession(nodeID string) *agentSession {
	h.sessMu.RLock()
	defer h.sessMu.RUnlock()
	return h.sessions[nodeID]
}

func (h *SessionHub) findSessionByKey(key string) *agentSession {
	h.sessMu.RLock()
	defer h.sessMu.RUnlock()
	if s, ok := h.sessions[key]; ok {
		return s
	}
	for _, s := range h.sessions {
		if s.primaryIP == key {
			return s
		}
	}
	return nil
}

func (h *SessionHub) registerPending(reqID string) chan any {
	ch := make(chan any, 1)
	h.pendingMu.Lock()
	h.pendingReqs[reqID] = ch
	h.pendingMu.Unlock()
	return ch
}

func (h *SessionHub) clearPending(reqID string) {
	h.pendingMu.Lock()
	delete(h.pendingReqs, reqID)
	h.pendingMu.Unlock()
}

func (h *SessionHub) deliverPending(reqID string, val any) {
	h.pendingMu.Lock()
	ch, ok := h.pendingReqs[reqID]
	h.pendingMu.Unlock()
	if ok {
		select {
		case ch <- val:
		default:
		}
	}
}

func stageName(s talospb.TaskStage) string {
	switch s {
	case talospb.TaskStage_TASK_STAGE_STARTED:
		return "started"
	case talospb.TaskStage_TASK_STAGE_STDOUT:
		return "stdout"
	case talospb.TaskStage_TASK_STAGE_STDERR:
		return "stderr"
	case talospb.TaskStage_TASK_STAGE_FINISHED:
		return "finished"
	case talospb.TaskStage_TASK_STAGE_FAILED:
		return "failed"
	case talospb.TaskStage_TASK_STAGE_CANCELLED:
		return "cancelled"
	default:
		return "unknown"
	}
}

func healTypeName(t talospb.HealEventType) string {
	switch t {
	case talospb.HealEventType_HEAL_EVENT_DOWN:
		return "DOWN"
	case talospb.HealEventType_HEAL_EVENT_RESTARTING:
		return "RESTARTING"
	case talospb.HealEventType_HEAL_EVENT_RECOVERED:
		return "RECOVERED"
	case talospb.HealEventType_HEAL_EVENT_EXHAUSTED:
		return "EXHAUSTED"
	default:
		return "UNKNOWN"
	}
}
