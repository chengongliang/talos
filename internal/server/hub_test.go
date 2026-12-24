package server

import (
	"Talos/conf"
	"Talos/internal/pkg/executor"
	"Talos/internal/pkg/notifier"
	talospb "Talos/internal/proto"
	"Talos/internal/server/store"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type capturedAlert struct {
	Title    string `json:"title"`
	Severity string `json:"severity"`
	Host     string `json:"host"`
	Service  string `json:"service"`
	Event    string `json:"event_type"`
}

func newHubForAlertTests(t *testing.T, alertCfg conf.MetricsAlertConf, suppressSec int) (*SessionHub, *[]capturedAlert, *sync.Mutex) {
	t.Helper()
	var (
		mu     sync.Mutex
		alerts []capturedAlert
	)
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var a capturedAlert
		if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		alerts = append(alerts, a)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(webhookSrv.Close)

	repo, err := store.Open(conf.DatabaseConf{
		Driver: "sqlite",
		DSN:    filepath.Join(t.TempDir(), "hub_test.db"),
	})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = repo.Close() })

	if err := repo.UpsertNodeRegistration(context.Background(), &store.Node{
		ID:        "node-cpu-1",
		Hostname:  "app-srv-01",
		PrimaryIP: "10.79.10.21",
	}); err != nil {
		t.Fatalf("register node: %v", err)
	}

	guard, _ := executor.NewCommandGuard(nil)
	cfg := &conf.ServerConf{
		MetricsAlert: alertCfg,
		Alert: conf.AlertConf{
			Enabled:         true,
			WebhookURL:      webhookSrv.URL + "/hook",
			SuppressSeconds: suppressSec,
		},
	}
	notif := notifier.New(cfg.Alert)
	hub := NewSessionHub(cfg, repo, guard, notif)
	return hub, &alerts, &mu
}

func waitForAlertCount(t *testing.T, alerts *[]capturedAlert, mu *sync.Mutex, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(*alerts)
		mu.Unlock()
		if n >= want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	t.Fatalf("expected %d alerts, got %d: %+v", want, len(*alerts), *alerts)
}

func TestMetricAlertsHysteresisDebounceAndNoOrphanRecovery(t *testing.T) {
	hub, alerts, mu := newHubForAlertTests(t, conf.MetricsAlertConf{
		Enabled:                  true,
		CPUThreshold:             90,
		MemThreshold:             90,
		DiskThreshold:            90,
		InodeThreshold:           90,
		ConsecutiveCount:         3,
		HysteresisPercent:        5, // recover cutoff = 85%
		RecoveryConsecutiveCount: 3,
		OOMAlertEnabled:          true,
	}, 300)
	ctx := context.Background()

	feedCPU := func(vals ...float64) {
		for _, v := range vals {
			hub.evaluateMetricAlerts(ctx, "node-cpu-1", &store.NodeMetric{
				NodeID:     "node-cpu-1",
				CPUPercent: v,
			})
		}
	}

	// 2 samples above 90% then drop -> should NOT trigger.
	feedCPU(92, 93, 88)
	// 3 consecutive samples >= 90% -> triggers 1 warning.
	feedCPU(91, 92, 95)
	waitForAlertCount(t, alerts, mu, 1)

	// Oscillating inside deadband (85, 90) and above 90 must NOT trigger recovery or extra warnings.
	feedCPU(89.9, 86.0, 88.5, 91.0, 85.1, 84.0, 84.0, 86.0, 84.0, 84.0)
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	if len(*alerts) != 1 {
		t.Fatalf("expected still 1 alert during deadband/incomplete recovery, got %d: %+v", len(*alerts), *alerts)
	}
	if (*alerts)[0].Severity != "warning" || (*alerts)[0].Host != "app-srv-01 (10.79.10.21)" {
		t.Fatalf("unexpected first alert payload: %+v", (*alerts)[0])
	}
	mu.Unlock()

	// 3 consecutive samples <= 85% -> triggers 1 clean recovery.
	feedCPU(85.0, 80.0, 75.0)
	waitForAlertCount(t, alerts, mu, 2)

	// Spike again within 300s cooldown: warning is SUPPRESSED, so subsequent recovery MUST NOT send an orphan recovery!
	feedCPU(95, 96, 97)             // warning suppressed by 300s cooldown
	feedCPU(60, 55, 50)             // recovery must be dropped (no orphan recovery!)
	feedCPU(92, 94, 93, 40, 40, 40) // another suppressed cycle -> still zero orphan recovery
	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(*alerts) != 2 {
		t.Fatalf("expected exactly 2 alerts (1 warning + 1 recovery, zero orphan recoveries), got %d: %+v", len(*alerts), *alerts)
	}
	if (*alerts)[1].Severity != "recovery" {
		t.Fatalf("expected second alert recovery, got %+v", (*alerts)[1])
	}
}

func TestOOMTogglePerNodeToggleAndHealEventNoOrphanRecovery(t *testing.T) {
	hub, alerts, mu := newHubForAlertTests(t, conf.MetricsAlertConf{
		Enabled:                  true,
		CPUThreshold:             90,
		MemThreshold:             90,
		DiskThreshold:            90,
		InodeThreshold:           90,
		ConsecutiveCount:         2,
		HysteresisPercent:        5,
		RecoveryConsecutiveCount: 2,
		OOMAlertEnabled:          false,
	}, 300)
	ctx := context.Background()

	// 1. OOM disabled -> OOMKillDelta > 0 produces no alert.
	hub.evaluateMetricAlerts(ctx, "node-cpu-1", &store.NodeMetric{NodeID: "node-cpu-1", OOMKillDelta: 2})
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	if len(*alerts) != 0 {
		t.Fatalf("expected 0 alerts with oom_alert_enabled=false, got %+v", *alerts)
	}
	mu.Unlock()

	// Enable OOM via runtime settings update -> OOM alert now fires.
	if _, err := hub.UpdateMetricsAlertSettings(ctx, store.MetricsAlertSettings{
		Enabled:                  true,
		CPUThreshold:             90,
		MemThreshold:             90,
		DiskThreshold:            90,
		InodeThreshold:           90,
		ConsecutiveCount:         2,
		HysteresisPercent:        5,
		RecoveryConsecutiveCount: 2,
		SuppressSeconds:          300,
		OOMAlertEnabled:          true,
	}, "admin", "api"); err != nil {
		t.Fatalf("UpdateMetricsAlertSettings: %v", err)
	}
	hub.evaluateMetricAlerts(ctx, "node-cpu-1", &store.NodeMetric{NodeID: "node-cpu-1", OOMKillDelta: 1})
	waitForAlertCount(t, alerts, mu, 1)

	// 2. Per-node metrics alert disable suppresses alerts & clears active metric state/incidents.
	hub.evaluateMetricAlerts(ctx, "node-cpu-1", &store.NodeMetric{NodeID: "node-cpu-1", CPUPercent: 95})
	hub.evaluateMetricAlerts(ctx, "node-cpu-1", &store.NodeMetric{NodeID: "node-cpu-1", CPUPercent: 96})
	waitForAlertCount(t, alerts, mu, 2)

	if _, err := hub.SetNodeMetricsAlertEnabled(ctx, "node-cpu-1", false, "admin", "api"); err != nil {
		t.Fatalf("SetNodeMetricsAlertEnabled(false): %v", err)
	}
	// While disabled, low CPU does not emit recovery and high memory does not emit warning.
	hub.evaluateMetricAlerts(ctx, "node-cpu-1", &store.NodeMetric{NodeID: "node-cpu-1", CPUPercent: 10, MemPercent: 99})
	hub.evaluateMetricAlerts(ctx, "node-cpu-1", &store.NodeMetric{NodeID: "node-cpu-1", CPUPercent: 10, MemPercent: 99})
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	if len(*alerts) != 2 {
		t.Fatalf("expected no alerts while node metrics alert disabled, got %d: %+v", len(*alerts), *alerts)
	}
	mu.Unlock()

	// Re-enable node -> fresh healthy samples must NOT trigger a stale recovery.
	if _, err := hub.SetNodeMetricsAlertEnabled(ctx, "node-cpu-1", true, "admin", "api"); err != nil {
		t.Fatalf("SetNodeMetricsAlertEnabled(true): %v", err)
	}
	hub.evaluateMetricAlerts(ctx, "node-cpu-1", &store.NodeMetric{NodeID: "node-cpu-1", CPUPercent: 10})
	hub.evaluateMetricAlerts(ctx, "node-cpu-1", &store.NodeMetric{NodeID: "node-cpu-1", CPUPercent: 10})
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	if len(*alerts) != 2 {
		t.Fatalf("expected no stale recovery after re-enabling node, got %d: %+v", len(*alerts), *alerts)
	}
	mu.Unlock()

	// 3. HealEvent orphan recovery protection via IncidentKey.
	hub.handleHealEvent(ctx, "node-cpu-1", &talospb.HealEventReport{
		EventId:     "ev-1",
		ServiceName: "orders",
		EventType:   talospb.HealEventType_HEAL_EVENT_RESTARTING,
		Reason:      "port down",
	})
	waitForAlertCount(t, alerts, mu, 3)

	hub.handleHealEvent(ctx, "node-cpu-1", &talospb.HealEventReport{
		EventId:     "ev-2",
		ServiceName: "orders",
		EventType:   talospb.HealEventType_HEAL_EVENT_RECOVERED,
		Reason:      "service recovered",
	})
	waitForAlertCount(t, alerts, mu, 4)

	// Second outage within 300s cooldown: RESTARTING is suppressed -> subsequent RECOVERED must NOT fire.
	hub.handleHealEvent(ctx, "node-cpu-1", &talospb.HealEventReport{
		EventId:     "ev-3",
		ServiceName: "orders",
		EventType:   talospb.HealEventType_HEAL_EVENT_RESTARTING,
		Reason:      "port down again",
	})
	hub.handleHealEvent(ctx, "node-cpu-1", &talospb.HealEventReport{
		EventId:     "ev-4",
		ServiceName: "orders",
		EventType:   talospb.HealEventType_HEAL_EVENT_RECOVERED,
		Reason:      "service recovered",
	})
	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(*alerts) != 4 {
		t.Fatalf("expected exactly 4 alerts total (no orphan heal recovery), got %d: %+v", len(*alerts), *alerts)
	}
	if !strings.Contains((*alerts)[3].Title, "[服务恢复]") {
		t.Fatalf("expected 4th alert to be service recovery, got %+v", (*alerts)[3])
	}
}

func TestFailedDispatchCorrelatesHealEvent(t *testing.T) {
	hub, _, _ := newHubForAlertTests(t, conf.MetricsAlertConf{}, 0)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "marker", 503) }))
	defer receiver.Close()
	hub.notifier = notifier.New(conf.AlertConf{Enabled: true, WebhookURL: receiver.URL})
	ctx := context.Background()
	hub.handleHealEvent(ctx, "node-cpu-1", &talospb.HealEventReport{EventId: "incident-1", ServiceName: "orders", EventType: talospb.HealEventType_HEAL_EVENT_RESTARTING})
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); {
		logs, _, err := hub.repo.ListAuditLogs(ctx, "alert", 1, 20)
		if err != nil {
			t.Fatal(err)
		}
		if len(logs) > 0 {
			if logs[0].Allowed || logs[0].Target != "incident-1" || logs[0].Detail != "dispatch_failed" {
				t.Fatal("wrong failure receipt")
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("missing notification audit")
}

func TestOfflineDetectionSkipsFreshActiveSessionAndAlertsRealOutages(t *testing.T) {
	hub, alerts, mu := newHubForAlertTests(t, conf.MetricsAlertConf{}, 0)
	hub.cfg.NodeOfflineTimeoutSec = 45
	ctx := context.Background()

	// Register two additional nodes alongside node-cpu-1.
	for _, id := range []string{"node-half-open", "node-disconnected"} {
		if err := hub.repo.UpsertNodeRegistration(ctx, &store.Node{
			ID:        id,
			Hostname:  id,
			PrimaryIP: "10.79.10.22",
		}); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}

	// Simulate DB write stall: all three nodes' DB last_seen_at are ~2m older than checkNow.
	checkNow := time.Now().Add(2 * time.Minute)

	// 1. node-cpu-1 has a live gRPC session with a fresh in-memory heartbeat (10s ago).
	liveSess := &agentSession{nodeID: "node-cpu-1"}
	liveSess.touch(checkNow.Add(-10 * time.Second))

	// 2. node-half-open still has a map entry (half-open TCP socket), but no traffic for 90s.
	halfOpenSess := &agentSession{nodeID: "node-half-open"}
	halfOpenSess.touch(checkNow.Add(-90 * time.Second))

	// 3. node-disconnected has no session at all.
	hub.sessMu.Lock()
	hub.sessions["node-cpu-1"] = liveSess
	hub.sessions["node-half-open"] = halfOpenSess
	hub.sessMu.Unlock()

	hub.checkOfflineNodesAt(ctx, checkNow)
	waitForAlertCount(t, alerts, mu, 2)

	// node-cpu-1 must stay online in DB and MUST NOT receive an offline alert.
	liveNode, err := hub.repo.GetNode(ctx, "node-cpu-1")
	if err != nil || !liveNode.Online {
		t.Fatalf("expected node-cpu-1 to remain online during DB stall, got node=%+v err=%v", liveNode, err)
	}

	// node-half-open and node-disconnected must both be marked offline and alerted.
	for _, id := range []string{"node-half-open", "node-disconnected"} {
		n, err := hub.repo.GetNode(ctx, id)
		if err != nil || n.Online {
			t.Fatalf("expected %s to be marked offline, got node=%+v err=%v", id, n, err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(*alerts) != 2 {
		t.Fatalf("expected exactly 2 offline alerts, got %d: %+v", len(*alerts), *alerts)
	}
	for _, a := range *alerts {
		if a.Event != "NODE_OFFLINE" {
			t.Fatalf("expected NODE_OFFLINE alert, got %+v", a)
		}
		if a.Host == "node-cpu-1" {
			t.Fatalf("unexpected false-positive offline alert for live session node-cpu-1: %+v", a)
		}
	}
}

func TestSessionMetricsQueueDropsOldestWithoutBlocking(t *testing.T) {
	sess := &agentSession{
		nodeID:    "node-queue",
		metricsCh: make(chan *talospb.NodeMetricsReport, sessionMetricsQueueSize),
	}
	for i := 1; i <= 10; i++ {
		if !sess.enqueueMetrics(&talospb.NodeMetricsReport{CpuPercent: float64(i)}) {
			t.Fatalf("enqueueMetrics(%d) unexpectedly failed", i)
		}
	}
	var got []float64
	for len(sess.metricsCh) > 0 {
		rep := <-sess.metricsCh
		got = append(got, rep.GetCpuPercent())
	}
	if len(got) != sessionMetricsQueueSize {
		t.Fatalf("expected %d buffered metrics, got %d: %v", sessionMetricsQueueSize, len(got), got)
	}
	want := []float64{7, 8, 9, 10}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("expected newest metrics %v, got %v", want, got)
		}
	}
}

func TestWaitTaskCompletionPersistsBeforeNotify(t *testing.T) {
	hub, _, _ := newHubForAlertTests(t, conf.MetricsAlertConf{}, 60)
	ctx := context.Background()

	const taskID = "discover-race-task-1"
	if err := hub.repo.CreateTaskExecution(ctx, &store.TaskExecution{
		TaskID:  taskID,
		NodeID:  "node-cpu-1",
		Source:  "discover",
		Command: "echo ok",
		Status:  "pending",
	}); err != nil {
		t.Fatalf("CreateTaskExecution: %v", err)
	}

	// Subscribe BEFORE terminal event arrives (mirrors WaitTaskCompletion & SSE callers).
	_, subCh, done, unsub := hub.SubscribeTask(taskID)
	defer unsub()
	if done {
		t.Fatalf("expected task not done before terminal event")
	}

	waitDone := make(chan *store.TaskExecution, 1)
	waitErr := make(chan error, 1)
	go func() {
		rec, err := hub.WaitTaskCompletion(ctx, taskID)
		if err != nil {
			waitErr <- err
			return
		}
		waitDone <- rec
	}()

	hub.handleTaskStreamEvent(ctx, &talospb.TaskStreamEvent{
		TaskId: taskID,
		Stage:  talospb.TaskStage_TASK_STAGE_STARTED,
	})
	hub.handleTaskStreamEvent(ctx, &talospb.TaskStreamEvent{
		TaskId: taskID,
		Stage:  talospb.TaskStage_TASK_STAGE_STDOUT,
		Chunk:  "===TALOS_PORTS===",
	})
	hub.handleTaskStreamEvent(ctx, &talospb.TaskStreamEvent{
		TaskId:     taskID,
		Stage:      talospb.TaskStage_TASK_STAGE_FINISHED,
		ExitCode:   0,
		DurationMs: 42,
	})

	// Immediately upon receiving the terminal event from SubscribeTask, DB MUST already be finalized.
	sawFinished := false
	for !sawFinished {
		select {
		case ev := <-subCh:
			if ev.Stage == "finished" {
				sawFinished = true
				dbRec, err := hub.repo.GetTaskExecution(ctx, taskID)
				if err != nil {
					t.Fatalf("GetTaskExecution right after terminal event: %v", err)
				}
				if dbRec.Status != "finished" || !strings.Contains(dbRec.Output, "===TALOS_PORTS===") {
					t.Fatalf("expected DB finalized before subscriber notify, got status=%q output=%q", dbRec.Status, dbRec.Output)
				}
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for finished event")
		}
	}

	select {
	case err := <-waitErr:
		t.Fatalf("WaitTaskCompletion failed: %v", err)
	case rec := <-waitDone:
		if rec.Status != "finished" || !strings.Contains(rec.Output, "===TALOS_PORTS===") {
			t.Fatalf("WaitTaskCompletion returned stale record: status=%q output=%q", rec.Status, rec.Output)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for WaitTaskCompletion")
	}
}
