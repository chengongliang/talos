package store

import (
	"Talos/conf"
	"context"
	"path/filepath"
	"testing"
	"time"
)

func openTestRepo(t *testing.T) *Repo {
	t.Helper()
	repo, err := Open(conf.DatabaseConf{
		Driver: "sqlite",
		DSN:    filepath.Join(t.TempDir(), "test.db"),
	})
	if err != nil {
		t.Fatalf("Open sqlite repo failed: %v", err)
	}
	t.Cleanup(func() { _ = repo.Close() })
	return repo
}

func TestListServicesPaginationAndSQLInjectionSafety(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()

	for i, name := range []string{"nginx-web", "redis-cache", "mysql-db"} {
		svc := &Service{
			Name:           name,
			Env:            "prod",
			CheckType:      "process",
			CmdlinePattern: name,
			ProcNum:        int32(i + 1),
		}
		if err := repo.SaveService(ctx, svc); err != nil {
			t.Fatalf("SaveService(%s): %v", name, err)
		}
	}

	// Verify pagination count reflects total rows (3), not pageSize (2).
	list, total, err := repo.ListServices(ctx, 1, 2, "", "")
	if err != nil {
		t.Fatalf("ListServices failed: %v", err)
	}
	if total != 3 || len(list) != 2 {
		t.Fatalf("expected total=3 len=2, got total=%d len=%d", total, len(list))
	}

	// Verify SQL injection attempt on searchField is rejected by column whitelist.
	if _, _, err := repo.ListServices(ctx, 1, 10, "name = '' OR 1=1 --", "x"); err == nil {
		t.Fatal("expected SQL injection searchField to be rejected")
	}

	// Verify parameterized searchValue cannot bypass query.
	list, total, err = repo.ListServices(ctx, 1, 10, "name", "' OR '1'='1")
	if err != nil {
		t.Fatalf("ListServices parameterized failed: %v", err)
	}
	if total != 0 || len(list) != 0 {
		t.Fatalf("expected 0 results for injection value, got total=%d", total)
	}
}

func TestReplaceServiceBindingsSupportsUnbind(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()

	svc := &Service{Name: "api-gw", Env: "prod", CheckType: "port", Port: 8080, CheckPort: true}
	if err := repo.SaveService(ctx, svc); err != nil {
		t.Fatalf("SaveService: %v", err)
	}

	// Bind two nodes.
	affected, err := repo.ReplaceServiceBindings(ctx, svc.ID, []string{"node-a", "node-b"})
	if err != nil {
		t.Fatalf("bind initial nodes: %v", err)
	}
	if len(affected) != 2 {
		t.Fatalf("expected 2 affected nodes, got %v", affected)
	}

	// Unbind node-b and bind node-c.
	affected, err = repo.ReplaceServiceBindings(ctx, svc.ID, []string{"node-a", "node-c"})
	if err != nil {
		t.Fatalf("rebind nodes: %v", err)
	}
	if len(affected) != 3 {
		t.Fatalf("expected 3 affected nodes (a, b, c), got %v", affected)
	}

	svcsB, err := repo.GetServicesForNode(ctx, "node-b", "10.0.0.2")
	if err != nil {
		t.Fatalf("GetServicesForNode(node-b): %v", err)
	}
	if len(svcsB) != 0 {
		t.Fatalf("expected node-b to have 0 bound services after unbind, got %d", len(svcsB))
	}

	// Unbind all nodes.
	affected, err = repo.ReplaceServiceBindings(ctx, svc.ID, nil)
	if err != nil {
		t.Fatalf("unbind all: %v", err)
	}
	if len(affected) != 2 {
		t.Fatalf("expected 2 affected nodes (a, c), got %v", affected)
	}
	bound, _ := repo.GetServiceBindings(ctx, svc.ID)
	if len(bound) != 0 {
		t.Fatalf("expected 0 bindings, got %v", bound)
	}
}

func assertUTC8Zone(t *testing.T, label string, ts time.Time) {
	t.Helper()
	if ts.IsZero() {
		t.Fatalf("expected non-zero time for %s", label)
	}
	_, off := ts.Zone()
	if off != 8*3600 {
		t.Fatalf("expected %s to use UTC+8 offset (28800s), got %d (%s)", label, off, ts.Format(time.RFC3339))
	}
}

func TestPersistedTimestampsNormalizedToUTC8(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()

	if err := repo.UpsertNodeRegistration(ctx, &Node{
		ID:        "node-tz-1",
		Hostname:  "tz-host",
		PrimaryIP: "10.0.0.10",
	}); err != nil {
		t.Fatalf("UpsertNodeRegistration: %v", err)
	}
	node, err := repo.GetNode(ctx, "node-tz-1")
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	assertUTC8Zone(t, "node.LastSeenAt", node.LastSeenAt)
	assertUTC8Zone(t, "node.CreatedAt", node.CreatedAt)

	utcMetricTime := time.Date(2026, 11, 26, 6, 0, 0, 0, time.UTC)
	if err := repo.SaveNodeMetric(ctx, &NodeMetric{
		NodeID:     "node-tz-1",
		CPUPercent: 12.5,
		CreatedAt:  utcMetricTime,
	}); err != nil {
		t.Fatalf("SaveNodeMetric: %v", err)
	}
	metrics, err := repo.ListNodeMetrics(ctx, "node-tz-1", time.Time{}, 10)
	if err != nil || len(metrics) != 1 {
		t.Fatalf("ListNodeMetrics: err=%v len=%d", err, len(metrics))
	}
	assertUTC8Zone(t, "metric.CreatedAt", metrics[0].CreatedAt)

	utcStart := time.Date(2026, 11, 26, 6, 30, 0, 0, time.UTC)
	utcFinish := time.Date(2026, 11, 26, 6, 30, 5, 0, time.UTC)
	if err := repo.CreateTaskExecution(ctx, &TaskExecution{
		TaskID:  "task-tz-1",
		NodeID:  "node-tz-1",
		Source:  "api",
		Command: "echo ok",
		Status:  "pending",
	}); err != nil {
		t.Fatalf("CreateTaskExecution: %v", err)
	}
	if err := repo.UpdateTaskStarted(ctx, "task-tz-1", utcStart); err != nil {
		t.Fatalf("UpdateTaskStarted: %v", err)
	}
	if err := repo.FinalizeTaskExecution(ctx, "task-tz-1", "finished", 0, "ok", false, 5000, utcFinish); err != nil {
		t.Fatalf("FinalizeTaskExecution: %v", err)
	}
	taskRec, err := repo.GetTaskExecution(ctx, "task-tz-1")
	if err != nil {
		t.Fatalf("GetTaskExecution: %v", err)
	}
	assertUTC8Zone(t, "task.CreatedAt", taskRec.CreatedAt)
	if taskRec.StartedAt == nil || taskRec.FinishedAt == nil {
		t.Fatalf("expected started_at and finished_at to be populated")
	}
	assertUTC8Zone(t, "task.StartedAt", *taskRec.StartedAt)
	assertUTC8Zone(t, "task.FinishedAt", *taskRec.FinishedAt)
	if taskRec.StartedAt.Hour() != 14 || taskRec.FinishedAt.Hour() != 14 {
		t.Fatalf("expected 14:30 UTC+8 wall clock, got start=%s finish=%s", taskRec.StartedAt, taskRec.FinishedAt)
	}

	if err := repo.CreateHealEvent(ctx, &HealEvent{
		EventID:     "heal-tz-1",
		NodeID:      "node-tz-1",
		ServiceName: "svc",
		EventType:   "DOWN",
		DownAt:      utcStart,
	}); err != nil {
		t.Fatalf("CreateHealEvent: %v", err)
	}
	events, _, err := repo.ListHealEvents(ctx, "node-tz-1", "", 1, 10)
	if err != nil || len(events) != 1 {
		t.Fatalf("ListHealEvents: err=%v len=%d", err, len(events))
	}
	assertUTC8Zone(t, "heal.DownAt", events[0].DownAt)
	assertUTC8Zone(t, "heal.CreatedAt", events[0].CreatedAt)

	if err := repo.CreateAuditLog(ctx, &AuditLog{
		Source:  "api",
		Actor:   "tester",
		Action:  "execute_command",
		Target:  "node-tz-1",
		Allowed: true,
	}); err != nil {
		t.Fatalf("CreateAuditLog: %v", err)
	}
	logs, _, err := repo.ListAuditLogs(ctx, "", 1, 10)
	if err != nil || len(logs) != 1 {
		t.Fatalf("ListAuditLogs: err=%v len=%d", err, len(logs))
	}
	assertUTC8Zone(t, "audit.CreatedAt", logs[0].CreatedAt)
}
