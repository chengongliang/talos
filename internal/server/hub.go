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
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const maxStoredTaskOutputBytes = 512 * 1024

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
}

func (s *agentSession) send(msg *talospb.ServerMessage) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	return s.stream.Send(msg)
}

type taskStreamState struct {
	mu         sync.Mutex
	chunks     []TaskChunkEvent
	outputBuf  strings.Builder
	truncated  bool
	done       bool
	exitCode   int32
	durationMs int64
	updatedAt  time.Time
	subs       map[chan TaskChunkEvent]struct{}
}

type metricThresholdState struct {
	cpuBreach   int
	cpuAlerted  bool
	memBreach   int
	memAlerted  bool
	diskBreach  int
	diskAlerted bool
	inodeBreach int
	inodeAlert  bool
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

	alertMu     sync.Mutex
	metricState map[string]*metricThresholdState
	healState   map[string]string
}

// NewSessionHub initializes the central control plane hub.
func NewSessionHub(cfg *conf.ServerConf, repo *store.Repo, guard *executor.CommandGuard, n *notifier.Notifier) *SessionHub {
	return &SessionHub{
		cfg:         cfg,
		repo:        repo,
		guard:       guard,
		notifier:    n,
		sessions:    make(map[string]*agentSession),
		pendingReqs: make(map[string]chan any),
		taskStreams: make(map[string]*taskStreamState),
		eventSubs:   make(map[chan GlobalEvent]struct{}),
		metricState: make(map[string]*metricThresholdState),
		healState:   make(map[string]string),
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
		session *agentSession
		nodeID  string
	)

	defer func() {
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

		switch p := msg.Payload.(type) {
		case *talospb.AgentMessage_Register:
			reg := p.Register
			if reg == nil || strings.TrimSpace(reg.GetNodeId()) == "" {
				return status.Error(codes.InvalidArgument, "missing node_id in registration")
			}
			nodeID = reg.GetNodeId()
			session = &agentSession{
				nodeID:    nodeID,
				primaryIP: reg.GetPrimaryIp(),
				stream:    stream,
			}
			h.registerSession(stream.Context(), session, reg)

		case *talospb.AgentMessage_Metrics:
			if nodeID != "" && p.Metrics != nil {
				h.handleMetricsReport(stream.Context(), nodeID, p.Metrics)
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

func (h *SessionHub) evaluateMetricAlerts(ctx context.Context, nodeID string, m *store.NodeMetric) {
	if !h.cfg.MetricsAlert.Enabled {
		return
	}

	if m.OOMKillDelta > 0 {
		title := fmt.Sprintf("[%s] Kernel OOM Killer detected (%d killed)", nodeID, m.OOMKillDelta)
		h.emitMetricAlert(ctx, nodeID, "oom", title, "critical")
	}

	need := h.cfg.MetricsAlert.ConsecutiveCount
	if need <= 0 {
		need = 3
	}

	h.alertMu.Lock()
	st, ok := h.metricState[nodeID]
	if !ok {
		st = &metricThresholdState{}
		h.metricState[nodeID] = st
	}

	checkOne := func(val, threshold float64, breach *int, alerted *bool, label string) (trigger bool, recover bool) {
		if threshold <= 0 {
			return false, false
		}
		if val >= threshold {
			*breach++
			if *breach >= need && !*alerted {
				*alerted = true
				return true, false
			}
		} else {
			*breach = 0
			if *alerted {
				*alerted = false
				return false, true
			}
		}
		return false, false
	}

	cpuTrig, cpuRec := checkOne(m.CPUPercent, h.cfg.MetricsAlert.CPUThreshold, &st.cpuBreach, &st.cpuAlerted, "CPU")
	memTrig, memRec := checkOne(m.MemPercent, h.cfg.MetricsAlert.MemThreshold, &st.memBreach, &st.memAlerted, "Memory")
	diskTrig, diskRec := checkOne(m.MaxDiskPercent, h.cfg.MetricsAlert.DiskThreshold, &st.diskBreach, &st.diskAlerted, "Disk")
	inodeTrig, inodeRec := checkOne(m.MaxInodePercent, h.cfg.MetricsAlert.InodeThreshold, &st.inodeBreach, &st.inodeAlert, "Inode")
	h.alertMu.Unlock()

	if cpuTrig {
		h.emitMetricAlert(ctx, nodeID, "cpu", fmt.Sprintf("[%s] High CPU usage: %.2f%% (>= %.1f%%)", nodeID, m.CPUPercent, h.cfg.MetricsAlert.CPUThreshold), "warning")
	} else if cpuRec {
		h.emitMetricAlert(ctx, nodeID, "cpu", fmt.Sprintf("[%s] CPU usage recovered: %.2f%%", nodeID, m.CPUPercent), "recovery")
	}
	if memTrig {
		h.emitMetricAlert(ctx, nodeID, "mem", fmt.Sprintf("[%s] High Memory usage: %.2f%% (>= %.1f%%)", nodeID, m.MemPercent, h.cfg.MetricsAlert.MemThreshold), "warning")
	} else if memRec {
		h.emitMetricAlert(ctx, nodeID, "mem", fmt.Sprintf("[%s] Memory usage recovered: %.2f%%", nodeID, m.MemPercent), "recovery")
	}
	if diskTrig {
		h.emitMetricAlert(ctx, nodeID, "disk", fmt.Sprintf("[%s] High Disk usage: %.2f%% (>= %.1f%%)", nodeID, m.MaxDiskPercent, h.cfg.MetricsAlert.DiskThreshold), "warning")
	} else if diskRec {
		h.emitMetricAlert(ctx, nodeID, "disk", fmt.Sprintf("[%s] Disk usage recovered: %.2f%%", nodeID, m.MaxDiskPercent), "recovery")
	}
	if inodeTrig {
		h.emitMetricAlert(ctx, nodeID, "inode", fmt.Sprintf("[%s] High Inode usage: %.2f%% (>= %.1f%%)", nodeID, m.MaxInodePercent, h.cfg.MetricsAlert.InodeThreshold), "warning")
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
		go func() {
			if err := h.notifier.Notify(context.Background(), notifier.Message{
				DedupeKey: fmt.Sprintf("metric:%s:%s", nodeID, metricKey),
				Title:     title,
				Content:   title,
				Severity:  severity,
				NodeID:    nodeID,
				Host:      nodeID,
				Service:   metricKey,
				EventType: "METRIC_ALERT",
			}); err != nil {
				log.Printf("[alert] metric notify failed (%s/%s): %v", nodeID, metricKey, err)
			}
		}()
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

	ts := h.getOrCreateTaskStream(ev.GetTaskId())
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
	isTerminal := ev.GetStage() == talospb.TaskStage_TASK_STAGE_FINISHED ||
		ev.GetStage() == talospb.TaskStage_TASK_STAGE_FAILED ||
		ev.GetStage() == talospb.TaskStage_TASK_STAGE_CANCELLED
	if isTerminal {
		ts.done = true
		ts.exitCode = ev.GetExitCode()
		ts.durationMs = ev.GetDurationMs()
	}
	fullOutput := strings.TrimRight(ts.outputBuf.String(), "\n")
	if isTerminal && ev.GetChunk() != "" && fullOutput == "" {
		fullOutput = ev.GetChunk()
	}
	truncated := ts.truncated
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

	if !strings.HasPrefix(ev.GetTaskId(), "heal:") {
		if ev.GetStage() == talospb.TaskStage_TASK_STAGE_STARTED {
			_ = h.repo.UpdateTaskStarted(ctx, ev.GetTaskId(), tz.Now())
		} else if isTerminal {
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

	if shouldAI || h.notifier != nil {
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
			if h.notifier != nil {
				if err := h.notifier.Notify(context.Background(), notifier.Message{
					DedupeKey:   fmt.Sprintf("heal:%s:%s:%s", nodeID, ev.GetServiceName(), evType),
					Title:       title,
					Content:     content,
					Severity:    severity,
					NodeID:      nodeID,
					Host:        hostLabel,
					Service:     ev.GetServiceName(),
					Env:         ev.GetEnv(),
					Owner:       owner,
					EventType:   evType,
					AIDiagnosis: aiDiag,
					MailTo:      mailTo,
				}); err != nil {
					log.Printf("[alert] notify failed (%s/%s/%s): %v", nodeID, ev.GetServiceName(), evType, err)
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
	defer h.alertMu.Unlock()
	if len(resolvedNodes) == 0 {
		for k := range h.healState {
			for _, name := range names {
				if strings.HasSuffix(k, "::"+name) {
					delete(h.healState, k)
					break
				}
			}
		}
		return
	}
	for nid := range resolvedNodes {
		for _, name := range names {
			delete(h.healState, nid+"::"+name)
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
	return h.repo.GetTaskExecution(ctx, taskID)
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
			cutoff := time.Now().Add(-time.Duration(h.cfg.NodeOfflineTimeoutSec) * time.Second)
			if ids, err := h.repo.MarkStaleNodesOffline(ctx, cutoff); err == nil && len(ids) > 0 {
				for _, id := range ids {
					title := fmt.Sprintf("Node %s heartbeat timed out (offline)", id)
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
			h.cleanupFinishedTaskStreams(5 * time.Minute)
		case <-pruneTicker.C:
			days := h.cfg.Database.RetentionDays
			if days <= 0 {
				days = 7
			}
			cutoff := time.Now().AddDate(0, 0, -days)
			if removed, err := h.repo.PurgeOldMetrics(ctx, cutoff); err == nil && removed > 0 {
				log.Printf("[hub] purged %d expired node_metrics rows", removed)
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
