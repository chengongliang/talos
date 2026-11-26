package agent

import (
	"Talos/internal/pkg/executor"
	talospb "Talos/internal/proto"
	"context"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"sync"
	"testing"
)

type mockSink struct {
	mu         sync.Mutex
	taskEvents []*talospb.TaskStreamEvent
	healEvents []*talospb.HealEventReport
}

func (m *mockSink) SendTaskEvent(ev *talospb.TaskStreamEvent) {
	m.mu.Lock()
	m.taskEvents = append(m.taskEvents, ev)
	m.mu.Unlock()
}

func (m *mockSink) SendHealEvent(ev *talospb.HealEventReport) {
	m.mu.Lock()
	m.healEvents = append(m.healEvents, ev)
	m.mu.Unlock()
}

func TestSupervisorTCPPortHealAndSnapshot(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "svc.log")
	if err := os.WriteFile(logFile, []byte("boot ok\nERROR fatal bind failed\n"), 0644); err != nil {
		t.Fatalf("write log: %v", err)
	}

	// Reserve a closed port by opening and closing a listener, or bind after first heal.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	guard, _ := executor.NewCommandGuard(nil)
	exec := executor.NewStreamExecutor(guard)
	col := NewCollector("test-node", "test-host", nil)
	sink := &mockSink{}
	sup := NewSupervisor(tmp, 5, exec, col, sink)

	flagFile := filepath.Join(tmp, "healed")
	sup.UpdateServices([]*talospb.ServiceSpec{
		{
			Id:           1,
			Name:         "demo-tcp",
			Env:          "test",
			CheckType:    "port",
			Port:         int32(port),
			CheckPort:    true,
			LogPath:      logFile,
			HealCmd:      "echo healing step 1; touch " + flagFile,
			RestartLimit: 2,
		},
	})

	ctx := context.Background()
	sup.runDueChecks(ctx, true)

	if _, err := os.Stat(flagFile); err != nil {
		t.Fatalf("expected heal command to execute, stat error: %v", err)
	}

	sink.mu.Lock()
	healCount := len(sink.healEvents)
	var firstHeal *talospb.HealEventReport
	if healCount > 0 {
		firstHeal = sink.healEvents[0]
	}
	taskCount := len(sink.taskEvents)
	sink.mu.Unlock()

	if healCount == 0 {
		t.Fatal("expected heal event to be emitted")
	}
	if firstHeal.GetEventType() != talospb.HealEventType_HEAL_EVENT_RESTARTING {
		t.Fatalf("expected HEAL_EVENT_RESTARTING, got %v", firstHeal.GetEventType())
	}
	if firstHeal.GetLogSnapshot() == "" || firstHeal.GetMetricsSnapshotJson() == "" {
		t.Fatalf("expected log and metrics snapshot in heal event, got log=%q metrics=%q", firstHeal.GetLogSnapshot(), firstHeal.GetMetricsSnapshotJson())
	}
	if taskCount < 3 {
		t.Fatalf("expected streamed task events during heal, got %d", taskCount)
	}

	// Now bind the port so next check recovers.
	ln2, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", itoa(port)))
	if err != nil {
		t.Fatalf("re-listen: %v", err)
	}
	defer ln2.Close()

	sup.runDueChecks(ctx, true)

	sink.mu.Lock()
	last := sink.healEvents[len(sink.healEvents)-1]
	sink.mu.Unlock()
	if last.GetEventType() != talospb.HealEventType_HEAL_EVENT_RECOVERED {
		t.Fatalf("expected HEAL_EVENT_RECOVERED, got %v", last.GetEventType())
	}
}

func TestResolveRunAsUser(t *testing.T) {
	if got := resolveRunAsUser(""); got != "" {
		t.Fatalf("expected empty owner to resolve empty, got %q", got)
	}
	if got := resolveRunAsUser("运维负责人"); got != "" {
		t.Fatalf("expected display name '运维负责人' to resolve empty, got %q", got)
	}
	if cur, err := user.Current(); err == nil && cur.Username != "" {
		if got := resolveRunAsUser(cur.Username); got != cur.Username {
			t.Fatalf("expected current OS user %q to resolve, got %q", cur.Username, got)
		}
	}
}

func TestSupervisorExhaustedEmittedOnce(t *testing.T) {
	tmp := t.TempDir()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	guard, _ := executor.NewCommandGuard(nil)
	exec := executor.NewStreamExecutor(guard)
	sink := &mockSink{}
	sup := NewSupervisor(tmp, 5, exec, NewCollector("test-node", "test-host", nil), sink)

	sup.UpdateServices([]*talospb.ServiceSpec{
		{
			Id:           2,
			Name:         "exhaust-svc",
			Env:          "prod",
			CheckType:    "port",
			Port:         int32(port),
			CheckPort:    true,
			HealCmd:      "echo attempt",
			RestartLimit: 1,
		},
	})

	ctx := context.Background()
	// 1st failure: RESTARTING; 2nd-4th failures: EXHAUSTED emitted once only.
	for i := 0; i < 4; i++ {
		sup.runDueChecks(ctx, true)
	}

	sink.mu.Lock()
	events := append([]*talospb.HealEventReport(nil), sink.healEvents...)
	sink.mu.Unlock()

	if len(events) != 2 {
		t.Fatalf("expected exactly 2 heal events (RESTARTING + single EXHAUSTED), got %d: %+v", len(events), events)
	}
	if events[0].GetEventType() != talospb.HealEventType_HEAL_EVENT_RESTARTING {
		t.Fatalf("expected first event RESTARTING, got %v", events[0].GetEventType())
	}
	if events[1].GetEventType() != talospb.HealEventType_HEAL_EVENT_EXHAUSTED {
		t.Fatalf("expected second event EXHAUSTED, got %v", events[1].GetEventType())
	}

	// Recover, then fail again: counters and exhaustedReported should reset cleanly.
	ln2, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", itoa(port)))
	if err != nil {
		t.Fatalf("re-listen: %v", err)
	}
	sup.runDueChecks(ctx, true)
	_ = ln2.Close()

	sup.runDueChecks(ctx, true)
	sup.runDueChecks(ctx, true)

	sink.mu.Lock()
	afterEvents := append([]*talospb.HealEventReport(nil), sink.healEvents...)
	sink.mu.Unlock()

	if len(afterEvents) != 5 {
		t.Fatalf("expected 5 total events after recovery + second outage, got %d", len(afterEvents))
	}
	if afterEvents[2].GetEventType() != talospb.HealEventType_HEAL_EVENT_RECOVERED ||
		afterEvents[3].GetEventType() != talospb.HealEventType_HEAL_EVENT_RESTARTING ||
		afterEvents[4].GetEventType() != talospb.HealEventType_HEAL_EVENT_EXHAUSTED {
		t.Fatalf("unexpected sequence after recovery: %v, %v, %v",
			afterEvents[2].GetEventType(), afterEvents[3].GetEventType(), afterEvents[4].GetEventType())
	}
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	return string(b[i:])
}
