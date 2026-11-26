package agent

import (
	"Talos/internal/pkg/executor"
	"Talos/internal/pkg/logclean"
	"Talos/internal/pkg/logtail"
	talospb "Talos/internal/proto"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/tidwall/gjson"
	"google.golang.org/protobuf/encoding/protojson"
)

// EventSink delivers task output chunks and self-healing events to the Agent transport.
type EventSink interface {
	SendTaskEvent(ev *talospb.TaskStreamEvent)
	SendHealEvent(ev *talospb.HealEventReport)
}

type managedService struct {
	spec              *talospb.ServiceSpec
	restartCount      int32
	downSince         time.Time
	lastHealAt        time.Time
	lastCheckAt       time.Time
	lastHealthy       bool
	lastReason        string
	exhaustedReported bool
	downReported      bool
	checking          bool
}

// ServiceStatusSnapshot exposes local diagnostic status for a supervised service.
type ServiceStatusSnapshot struct {
	ID           uint64 `json:"id"`
	Name         string `json:"name"`
	Env          string `json:"env"`
	CheckType    string `json:"check_type"`
	Healthy      bool   `json:"healthy"`
	RestartCount int32  `json:"restart_count"`
	RestartLimit int32  `json:"restart_limit"`
	LastReason   string `json:"last_reason,omitempty"`
	LastCheckAt  string `json:"last_check_at,omitempty"`
}

// Supervisor monitors configured services and executes bounded self-healing with snapshots.
type Supervisor struct {
	stateDir         string
	defaultInterval  time.Duration
	exec             *executor.StreamExecutor
	collector        *Collector
	cursors          *logtail.CursorManager
	sink             EventSink
	httpClient       *http.Client
	mu               sync.RWMutex
	services         map[string]*managedService
	maintainMode     bool
	immediateCheckCh chan struct{}
}

// NewSupervisor initializes the service supervisor.
func NewSupervisor(stateDir string, defaultIntervalSec int, exec *executor.StreamExecutor, collector *Collector, sink EventSink) *Supervisor {
	if defaultIntervalSec <= 0 {
		defaultIntervalSec = 10
	}
	return &Supervisor{
		stateDir:        stateDir,
		defaultInterval: time.Duration(defaultIntervalSec) * time.Second,
		exec:            exec,
		collector:       collector,
		cursors:         logtail.NewCursorManager(),
		sink:            sink,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:    32,
				IdleConnTimeout: 30 * time.Second,
			},
		},
		services:         make(map[string]*managedService),
		immediateCheckCh: make(chan struct{}, 1),
	}
}

func serviceKey(spec *talospb.ServiceSpec) string {
	if spec.GetId() > 0 {
		return fmt.Sprintf("id:%d", spec.GetId())
	}
	return "name:" + spec.GetName()
}

// LoadPersistedServices restores previously synced service definitions for offline resilience.
func (s *Supervisor) LoadPersistedServices() error {
	if s.stateDir == "" {
		return nil
	}
	p := filepath.Join(s.stateDir, "services.json")
	data, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var raw []json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	specs := make([]*talospb.ServiceSpec, 0, len(raw))
	for _, item := range raw {
		var sp talospb.ServiceSpec
		if err := protojson.Unmarshal(item, &sp); err == nil {
			specs = append(specs, &sp)
		}
	}
	s.applyServices(specs, false)
	return nil
}

// UpdateServices updates active supervised services while preserving runtime state for unchanged ones.
func (s *Supervisor) UpdateServices(specs []*talospb.ServiceSpec) {
	s.applyServices(specs, true)
}

func (s *Supervisor) applyServices(specs []*talospb.ServiceSpec, persist bool) {
	s.mu.Lock()
	next := make(map[string]*managedService, len(specs))
	activeKeys := make(map[string]struct{}, len(specs))
	for _, spec := range specs {
		if spec == nil || spec.GetName() == "" {
			continue
		}
		k := serviceKey(spec)
		activeKeys[k] = struct{}{}
		if existing, ok := s.services[k]; ok {
			existing.spec = spec
			next[k] = existing
		} else {
			next[k] = &managedService{
				spec:        spec,
				lastHealthy: true,
			}
		}
	}
	for _, old := range s.services {
		if _, ok := activeKeys[serviceKey(old.spec)]; !ok && old.spec.GetLogPath() != "" {
			s.cursors.Reset(old.spec.GetLogPath())
		}
	}
	s.services = next
	s.mu.Unlock()

	if persist {
		if err := s.persistServices(specs); err != nil {
			log.Printf("[supervisor] persist services failed: %v", err)
		}
	}
	s.TriggerImmediateCheck()
}

func (s *Supervisor) persistServices(specs []*talospb.ServiceSpec) error {
	if s.stateDir == "" {
		return nil
	}
	if err := os.MkdirAll(s.stateDir, 0755); err != nil {
		return err
	}
	encoded := make([]json.RawMessage, 0, len(specs))
	for _, sp := range specs {
		b, err := protojson.Marshal(sp)
		if err != nil {
			return err
		}
		encoded = append(encoded, b)
	}
	data, err := json.MarshalIndent(encoded, "", "  ")
	if err != nil {
		return err
	}
	target := filepath.Join(s.stateDir, "services.json")
	tmp := target + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return err
	}
	return os.Rename(tmp, target)
}

// SetMaintainMode toggles maintenance mode (pauses auto-restart while continuing passive checks).
func (s *Supervisor) SetMaintainMode(enabled bool) {
	s.mu.Lock()
	s.maintainMode = enabled
	s.mu.Unlock()
	log.Printf("[supervisor] maintain mode set to %v", enabled)
}

// MaintainMode returns whether maintenance mode is currently enabled.
func (s *Supervisor) MaintainMode() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.maintainMode
}

// TriggerImmediateCheck nudges the supervisor loop to run due checks immediately.
func (s *Supervisor) TriggerImmediateCheck() {
	select {
	case s.immediateCheckCh <- struct{}{}:
	default:
	}
}

// RestartService executes a service's heal command immediately by service name.
func (s *Supervisor) RestartService(ctx context.Context, name string) error {
	s.mu.RLock()
	var target *talospb.ServiceSpec
	for _, svc := range s.services {
		if svc.spec.GetName() == name {
			target = svc.spec
			break
		}
	}
	s.mu.RUnlock()
	if target == nil {
		return fmt.Errorf("service %q not found on agent", name)
	}
	if strings.TrimSpace(target.GetHealCmd()) == "" {
		return fmt.Errorf("service %q has no heal_cmd configured", name)
	}
	go s.runHealCommand(ctx, uuid.NewString(), target)
	return nil
}

// Snapshot returns current health status for all supervised services.
func (s *Supervisor) Snapshot() []ServiceStatusSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ServiceStatusSnapshot, 0, len(s.services))
	for _, svc := range s.services {
		lastCheck := ""
		if !svc.lastCheckAt.IsZero() {
			lastCheck = svc.lastCheckAt.Format(time.RFC3339)
		}
		out = append(out, ServiceStatusSnapshot{
			ID:           svc.spec.GetId(),
			Name:         svc.spec.GetName(),
			Env:          svc.spec.GetEnv(),
			CheckType:    svc.spec.GetCheckType(),
			Healthy:      svc.lastHealthy,
			RestartCount: svc.restartCount,
			RestartLimit: svc.spec.GetRestartLimit(),
			LastReason:   svc.lastReason,
			LastCheckAt:  lastCheck,
		})
	}
	return out
}

// Run starts the periodic health check and log cleanup loops until ctx is cancelled.
func (s *Supervisor) Run(ctx context.Context) {
	checkTicker := time.NewTicker(1 * time.Second)
	cleanTicker := time.NewTicker(30 * time.Minute)
	defer checkTicker.Stop()
	defer cleanTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.immediateCheckCh:
			s.runDueChecks(ctx, true)
		case <-checkTicker.C:
			s.runDueChecks(ctx, false)
		case <-cleanTicker.C:
			s.runLogCleanup()
		}
	}
}

func (s *Supervisor) runDueChecks(ctx context.Context, force bool) {
	now := time.Now()
	s.mu.Lock()
	var due []*managedService
	for _, svc := range s.services {
		if svc.checking {
			continue
		}
		interval := time.Duration(svc.spec.GetCheckIntervalSec()) * time.Second
		if interval <= 0 {
			interval = s.defaultInterval
		}
		if force || svc.lastCheckAt.IsZero() || now.Sub(svc.lastCheckAt) >= interval {
			svc.checking = true
			due = append(due, svc)
		}
	}
	s.mu.Unlock()

	if len(due) == 0 {
		return
	}

	var procCmdlines []string
	needProcScan := false
	for _, svc := range due {
		ct := strings.ToLower(strings.TrimSpace(svc.spec.GetCheckType()))
		if ct == "" || ct == "process" {
			needProcScan = true
			break
		}
	}
	if needProcScan {
		procCmdlines = scanProcCmdlines()
	}

	var wg sync.WaitGroup
	for _, svc := range due {
		wg.Add(1)
		go func(ms *managedService) {
			defer wg.Done()
			s.evaluateOne(ctx, ms, procCmdlines)
		}(svc)
	}
	wg.Wait()
}

func (s *Supervisor) evaluateOne(ctx context.Context, ms *managedService, procCmdlines []string) {
	defer func() {
		s.mu.Lock()
		ms.checking = false
		ms.lastCheckAt = time.Now()
		s.mu.Unlock()
	}()

	s.mu.RLock()
	spec := ms.spec
	maintain := s.maintainMode
	s.mu.RUnlock()

	healthy, reason := s.checkService(ctx, spec, procCmdlines)
	now := time.Now()

	if healthy {
		s.mu.Lock()
		wasDown := !ms.lastHealthy || ms.restartCount > 0 || !ms.downSince.IsZero()
		downSince := ms.downSince
		restarts := ms.restartCount
		ms.lastHealthy = true
		ms.lastReason = ""
		ms.restartCount = 0
		ms.downSince = time.Time{}
		ms.lastHealAt = time.Time{}
		ms.exhaustedReported = false
		ms.downReported = false
		s.mu.Unlock()

		if wasDown && s.sink != nil {
			var durMs int64
			if !downSince.IsZero() {
				durMs = now.Sub(downSince).Milliseconds()
			}
			s.sink.SendHealEvent(&talospb.HealEventReport{
				EventId:       uuid.NewString(),
				ServiceId:     spec.GetId(),
				ServiceName:   spec.GetName(),
				Env:           spec.GetEnv(),
				EventType:     talospb.HealEventType_HEAL_EVENT_RECOVERED,
				Reason:        "service recovered",
				RestartCount:  restarts,
				RestartLimit:  spec.GetRestartLimit(),
				DownAtMs:      downSince.UnixMilli(),
				RecoveredAtMs: now.UnixMilli(),
				DurationMs:    durMs,
			})
		}
		return
	}

	// Service unhealthy: capture diagnostic snapshot first.
	logSnap := captureLogSnapshot(spec.GetLogPath(), 50)
	metricsSnap := s.captureMetricsSnapshot(ctx)

	s.mu.Lock()
	if ms.downSince.IsZero() {
		ms.downSince = now
	}
	downSince := ms.downSince
	ms.lastHealthy = false
	ms.lastReason = reason
	limit := spec.GetRestartLimit()
	if limit <= 0 {
		limit = 3
	}
	canHeal := !maintain && strings.TrimSpace(spec.GetHealCmd()) != "" && ms.restartCount < limit
	var cooldown time.Duration
	if ms.restartCount > 0 {
		baseSec := int(spec.GetCooldownSec())
		if baseSec <= 0 {
			baseSec = 5
		}
		shift := int(ms.restartCount - 1)
		if shift > 4 {
			shift = 4
		}
		sec := baseSec * (1 << shift)
		if sec > 60 {
			sec = 60
		}
		cooldown = time.Duration(sec) * time.Second
	}
	cooldownOK := ms.lastHealAt.IsZero() || now.Sub(ms.lastHealAt) >= cooldown

	shouldAttemptHeal := canHeal && cooldownOK
	if shouldAttemptHeal {
		ms.restartCount++
		ms.lastHealAt = now
	}
	curRestarts := ms.restartCount
	exhausted := !maintain && strings.TrimSpace(spec.GetHealCmd()) != "" && ms.restartCount >= limit && !shouldAttemptHeal
	emitExhausted := false
	emitDown := false
	if exhausted && !ms.exhaustedReported {
		ms.exhaustedReported = true
		emitExhausted = true
	} else if !shouldAttemptHeal && !exhausted && !canHeal && !ms.downReported {
		ms.downReported = true
		emitDown = true
	}
	s.mu.Unlock()

	eventID := uuid.NewString()
	durMs := now.Sub(downSince).Milliseconds()

	if shouldAttemptHeal {
		output := s.runHealCommand(ctx, eventID, spec)
		if s.sink != nil {
			s.sink.SendHealEvent(&talospb.HealEventReport{
				EventId:             eventID,
				ServiceId:           spec.GetId(),
				ServiceName:         spec.GetName(),
				Env:                 spec.GetEnv(),
				EventType:           talospb.HealEventType_HEAL_EVENT_RESTARTING,
				Reason:              reason,
				RestartCount:        curRestarts,
				RestartLimit:        limit,
				DownAtMs:            downSince.UnixMilli(),
				DurationMs:          durMs,
				LogSnapshot:         logSnap,
				MetricsSnapshotJson: metricsSnap,
				LastCmdOutput:       output,
			})
		}
		return
	}

	if s.sink != nil && (emitExhausted || emitDown) {
		evType := talospb.HealEventType_HEAL_EVENT_DOWN
		if emitExhausted {
			evType = talospb.HealEventType_HEAL_EVENT_EXHAUSTED
		}
		s.sink.SendHealEvent(&talospb.HealEventReport{
			EventId:             eventID,
			ServiceId:           spec.GetId(),
			ServiceName:         spec.GetName(),
			Env:                 spec.GetEnv(),
			EventType:           evType,
			Reason:              reason,
			RestartCount:        curRestarts,
			RestartLimit:        limit,
			DownAtMs:            downSince.UnixMilli(),
			DurationMs:          durMs,
			LogSnapshot:         logSnap,
			MetricsSnapshotJson: metricsSnap,
		})
	}
}

func (s *Supervisor) runHealCommand(ctx context.Context, eventID string, spec *talospb.ServiceSpec) string {
	taskID := "heal:" + eventID
	startMs := time.Now().UnixMilli()
	if s.sink != nil {
		s.sink.SendTaskEvent(&talospb.TaskStreamEvent{
			TaskId:      taskID,
			ServiceName: spec.GetName(),
			Stage:       talospb.TaskStage_TASK_STAGE_STARTED,
			TimestampMs: startMs,
		})
	}

	res := s.exec.Execute(ctx, executor.ExecuteOptions{
		Command:   spec.GetHealCmd(),
		WorkDir:   spec.GetCwd(),
		RunAsUser: resolveRunAsUser(spec.GetOwner()),
		Timeout:   30 * time.Second,
	}, func(streamName, line string) {
		if s.sink == nil {
			return
		}
		stage := talospb.TaskStage_TASK_STAGE_STDOUT
		if streamName == "stderr" {
			stage = talospb.TaskStage_TASK_STAGE_STDERR
		}
		s.sink.SendTaskEvent(&talospb.TaskStreamEvent{
			TaskId:      taskID,
			ServiceName: spec.GetName(),
			Stage:       stage,
			Chunk:       line,
			TimestampMs: time.Now().UnixMilli(),
		})
	})

	if s.sink != nil {
		stage := talospb.TaskStage_TASK_STAGE_FINISHED
		if res.Cancelled {
			stage = talospb.TaskStage_TASK_STAGE_CANCELLED
		} else if res.Err != nil || res.ExitCode != 0 {
			stage = talospb.TaskStage_TASK_STAGE_FAILED
		}
		errMsg := ""
		if res.Err != nil {
			errMsg = res.Err.Error()
		}
		s.sink.SendTaskEvent(&talospb.TaskStreamEvent{
			TaskId:      taskID,
			ServiceName: spec.GetName(),
			Stage:       stage,
			Chunk:       errMsg,
			ExitCode:    int32(res.ExitCode),
			DurationMs:  res.Duration.Milliseconds(),
			TimestampMs: time.Now().UnixMilli(),
		})
	}
	return res.Combined
}

func (s *Supervisor) checkService(ctx context.Context, spec *talospb.ServiceSpec, procCmdlines []string) (bool, string) {
	checkType := strings.ToLower(strings.TrimSpace(spec.GetCheckType()))
	if checkType == "" {
		checkType = "process"
	}

	switch checkType {
	case "process":
		pattern := strings.TrimSpace(spec.GetCmdlinePattern())
		if pattern == "" {
			return false, "cmdline_pattern is empty"
		}
		need := int(spec.GetProcNum())
		if need <= 0 {
			need = 1
		}
		count := 0
		for _, cmdl := range procCmdlines {
			if strings.Contains(cmdl, pattern) {
				count++
			}
		}
		if count < need {
			return false, fmt.Sprintf("process %q count %d < required %d", pattern, count, need)
		}
	case "systemd":
		unit := strings.TrimSpace(spec.GetSystemdUnit())
		if unit == "" {
			return false, "systemd_unit is empty"
		}
		res := s.exec.Execute(ctx, executor.ExecuteOptions{
			Command: fmt.Sprintf("systemctl is-active --quiet %s", shellQuote(unit)),
			Timeout: 5 * time.Second,
		}, nil)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("systemd unit %q inactive (exit=%d)", unit, res.ExitCode)
		}
	case "docker":
		container := strings.TrimSpace(spec.GetDockerContainer())
		if container == "" {
			return false, "docker_container is empty"
		}
		res := s.exec.Execute(ctx, executor.ExecuteOptions{
			Command: fmt.Sprintf("docker inspect -f '{{.State.Running}}|{{if .State.Health}}{{.State.Health.Status}}{{end}}' %s", shellQuote(container)),
			Timeout: 5 * time.Second,
		}, nil)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("docker inspect %q failed: %s", container, strings.TrimSpace(res.Combined))
		}
		parts := strings.Split(strings.TrimSpace(res.Stdout), "|")
		if len(parts) == 0 || parts[0] != "true" {
			return false, fmt.Sprintf("docker container %q is not running (%q)", container, strings.TrimSpace(res.Stdout))
		}
		if len(parts) > 1 && parts[1] != "" && parts[1] != "healthy" {
			return false, fmt.Sprintf("docker container %q health=%s", container, parts[1])
		}
	case "script":
		script := strings.TrimSpace(spec.GetCheckScript())
		if script == "" {
			return false, "check_script is empty"
		}
		res := s.exec.Execute(ctx, executor.ExecuteOptions{
			Command: script,
			WorkDir: spec.GetCwd(),
			Timeout: 15 * time.Second,
		}, nil)
		if res.ExitCode != 0 {
			return false, fmt.Sprintf("check_script exited with %d: %s", res.ExitCode, strings.TrimSpace(res.Combined))
		}
	case "port":
		if spec.GetPort() <= 0 {
			return false, "port check configured without port"
		}
		if ok, msg := checkTCPPort(spec.GetPort()); !ok {
			return false, msg
		}
	case "http":
		if ok, msg := s.checkHTTP(ctx, spec); !ok {
			return false, msg
		}
	default:
		return false, fmt.Sprintf("unsupported check_type %q", checkType)
	}

	if spec.GetCheckPort() && checkType != "port" && spec.GetPort() > 0 {
		if ok, msg := checkTCPPort(spec.GetPort()); !ok {
			return false, msg
		}
	}
	if spec.GetCheckHttp() && checkType != "http" && strings.TrimSpace(spec.GetHttpUrl()) != "" {
		if ok, msg := s.checkHTTP(ctx, spec); !ok {
			return false, msg
		}
	}
	if spec.GetCheckLog() && strings.TrimSpace(spec.GetLogPath()) != "" {
		keywords := splitKeywords(spec.GetLogKeywords())
		if len(keywords) > 0 {
			kw, line, _, err := s.cursors.CheckNewMatches(spec.GetLogPath(), keywords, false)
			if err == nil && kw != "" {
				return false, fmt.Sprintf("matched new error log keyword %q: %s", kw, line)
			}
		}
	}
	return true, ""
}

func checkTCPPort(port int32) (bool, string) {
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 3*time.Second)
	if err != nil {
		return false, fmt.Sprintf("tcp port %d unreachable: %v", port, err)
	}
	_ = conn.Close()
	return true, ""
}

func (s *Supervisor) checkHTTP(ctx context.Context, spec *talospb.ServiceSpec) (bool, string) {
	method := strings.ToUpper(strings.TrimSpace(spec.GetHttpMethod()))
	if method == "" {
		method = http.MethodGet
	}
	timeout := time.Duration(spec.GetHttpTimeoutSec()) * time.Second
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var body io.Reader
	if method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch {
		body = strings.NewReader(spec.GetHttpBody())
	}
	req, err := http.NewRequestWithContext(reqCtx, method, spec.GetHttpUrl(), body)
	if err != nil {
		return false, fmt.Sprintf("invalid http url: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return false, fmt.Sprintf("http probe failed: %v", err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 512*1024))
	if err != nil {
		return false, fmt.Sprintf("read http response failed: %v", err)
	}
	if resp.StatusCode >= 400 {
		return false, fmt.Sprintf("http status %d from %s", resp.StatusCode, spec.GetHttpUrl())
	}

	expect := spec.GetHttpExpect()
	jsonPath := strings.TrimSpace(spec.GetHttpJsonPath())
	if jsonPath != "" {
		actual := gjson.GetBytes(respBytes, jsonPath).String()
		if actual != expect {
			return false, fmt.Sprintf("http json path %q got %q, expected %q", jsonPath, actual, expect)
		}
	} else if expect != "" && !strings.Contains(string(respBytes), expect) {
		return false, fmt.Sprintf("http response missing expected text %q", expect)
	}
	return true, ""
}

func (s *Supervisor) captureMetricsSnapshot(ctx context.Context) string {
	if s.collector == nil {
		return ""
	}
	m, err := s.collector.CollectMetrics(ctx, false)
	if err != nil || m == nil {
		return ""
	}
	b, err := protojson.Marshal(m)
	if err != nil {
		return ""
	}
	return string(b)
}

func captureLogSnapshot(logPath string, lines int) string {
	if strings.TrimSpace(logPath) == "" {
		return ""
	}
	info, err := os.Stat(logPath)
	if err != nil || info.IsDir() {
		return ""
	}
	tail, _, err := logtail.ReadTail(logPath, lines, "", 64*1024)
	if err != nil {
		return ""
	}
	return strings.Join(tail, "\n")
}

func (s *Supervisor) runLogCleanup() {
	s.mu.RLock()
	specs := make([]*talospb.ServiceSpec, 0, len(s.services))
	for _, ms := range s.services {
		specs = append(specs, ms.spec)
	}
	s.mu.RUnlock()

	for _, sp := range specs {
		if sp.GetLogPath() == "" || (sp.GetLogCleanMaxFiles() <= 0 && sp.GetLogCleanMaxSizeMb() <= 0) {
			continue
		}
		dir := sp.GetLogPath()
		if info, err := os.Stat(dir); err == nil && !info.IsDir() {
			dir = filepath.Dir(dir)
		}
		res, err := logclean.CleanDir(dir, int(sp.GetLogCleanMaxFiles()), int64(sp.GetLogCleanMaxSizeMb())*1024*1024)
		if err != nil {
			log.Printf("[logclean] clean %s skipped/failed: %v", dir, err)
		} else if len(res.RemovedFiles) > 0 {
			log.Printf("[logclean] cleaned %d files (%d bytes) in %s", len(res.RemovedFiles), res.FreedBytes, dir)
		}
	}
}

func scanProcCmdlines() []string {
	if runtime.GOOS != "linux" {
		return nil
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	selfPID := os.Getpid()
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == selfPID {
			continue
		}
		b, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err != nil || len(b) == 0 {
			continue
		}
		for i, ch := range b {
			if ch == 0 {
				b[i] = ' '
			}
		}
		cmd := strings.TrimSpace(string(b))
		if cmd != "" {
			out = append(out, cmd)
		}
	}
	return out
}

func splitKeywords(raw string) []string {
	raw = strings.ReplaceAll(raw, ",", ";")
	parts := strings.Split(raw, ";")
	var out []string
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}

// resolveRunAsUser returns owner only when it resolves to an OS user on the host,
// treating non-OS display names as alert/UI metadata only.
func resolveRunAsUser(owner string) string {
	trimmed := strings.TrimSpace(owner)
	if trimmed == "" {
		return ""
	}
	if _, err := user.Lookup(trimmed); err != nil {
		return ""
	}
	return trimmed
}
