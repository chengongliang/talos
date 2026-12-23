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
	list, total, err := repo.ListServices(ctx, 1, 2, "", "", nil)
	if err != nil {
		t.Fatalf("ListServices failed: %v", err)
	}
	if total != 3 || len(list) != 2 {
		t.Fatalf("expected total=3 len=2, got total=%d len=%d", total, len(list))
	}

	// Verify SQL injection attempt on searchField is rejected by column whitelist.
	if _, _, err := repo.ListServices(ctx, 1, 10, "name = '' OR 1=1 --", "x", nil); err == nil {
		t.Fatal("expected SQL injection searchField to be rejected")
	}

	// Verify parameterized searchValue cannot bypass query.
	list, total, err = repo.ListServices(ctx, 1, 10, "name", "' OR '1'='1", nil)
	if err != nil {
		t.Fatalf("ListServices parameterized failed: %v", err)
	}
	if total != 0 || len(list) != 0 {
		t.Fatalf("expected 0 results for injection value, got total=%d", total)
	}
}

func TestServiceEnabledDefaultsFilterAndNodeSync(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()

	// 1. Omitted Enabled defaults to true.
	svcDefault := &Service{Name: "svc-default", Env: "prod", CheckType: "port", Port: 8081, CheckPort: true}
	if err := repo.SaveService(ctx, svcDefault); err != nil {
		t.Fatalf("SaveService(default): %v", err)
	}
	if svcDefault.Enabled == nil || !*svcDefault.Enabled {
		t.Fatalf("expected default enabled=true, got %v", svcDefault.Enabled)
	}

	// 2. Explicit Enabled=false must persist as false (not overwritten by DB default true).
	svcDisabled := &Service{Name: "svc-disabled", Env: "prod", CheckType: "port", Port: 8082, CheckPort: true, Enabled: BoolPtr(false)}
	if err := repo.SaveService(ctx, svcDisabled); err != nil {
		t.Fatalf("SaveService(disabled): %v", err)
	}
	loadedDisabled, err := repo.GetService(ctx, svcDisabled.ID)
	if err != nil {
		t.Fatalf("GetService(disabled): %v", err)
	}
	if loadedDisabled.Enabled == nil || *loadedDisabled.Enabled {
		t.Fatalf("expected persisted enabled=false, got %v", loadedDisabled.Enabled)
	}

	// 3. SaveService update with nil Enabled preserves existing false value.
	updateWithoutEnabled := &Service{
		ID:        svcDisabled.ID,
		Name:      "svc-disabled",
		Env:       "prod",
		Owner:     "ops",
		CheckType: "port",
		Port:      8082,
		CheckPort: true,
	}
	if err := repo.SaveService(ctx, updateWithoutEnabled); err != nil {
		t.Fatalf("SaveService(update omit enabled): %v", err)
	}
	if updateWithoutEnabled.Enabled == nil || *updateWithoutEnabled.Enabled {
		t.Fatalf("expected update with nil enabled to preserve false, got %v", updateWithoutEnabled.Enabled)
	}

	// 4. ListServices enabled filtering.
	enabledList, enabledTotal, err := repo.ListServices(ctx, 1, 10, "", "", BoolPtr(true))
	if err != nil || enabledTotal != 1 || len(enabledList) != 1 || enabledList[0].Name != "svc-default" {
		t.Fatalf("ListServices(enabled=true) unexpected: total=%d list=%+v err=%v", enabledTotal, enabledList, err)
	}
	disabledList, disabledTotal, err := repo.ListServices(ctx, 1, 10, "", "", BoolPtr(false))
	if err != nil || disabledTotal != 1 || len(disabledList) != 1 || disabledList[0].Name != "svc-disabled" {
		t.Fatalf("ListServices(enabled=false) unexpected: total=%d list=%+v err=%v", disabledTotal, disabledList, err)
	}

	// 5. GetServicesForNode only returns enabled bound services while preserving bindings.
	if _, err := repo.ReplaceServiceBindings(ctx, svcDefault.ID, []string{"node-1"}); err != nil {
		t.Fatalf("bind svcDefault: %v", err)
	}
	if _, err := repo.ReplaceServiceBindings(ctx, svcDisabled.ID, []string{"node-1"}); err != nil {
		t.Fatalf("bind svcDisabled: %v", err)
	}
	nodeSvcs, err := repo.GetServicesForNode(ctx, "node-1", "10.0.0.1")
	if err != nil || len(nodeSvcs) != 1 || nodeSvcs[0].ID != svcDefault.ID {
		t.Fatalf("expected only svcDefault for node-1, got %+v err=%v", nodeSvcs, err)
	}

	// 6. SetServiceEnabled toggles false -> true (including idempotent repeat) and true -> false cleanly and keeps bindings.
	toggled, err := repo.SetServiceEnabled(ctx, svcDisabled.ID, true)
	if err != nil {
		t.Fatalf("SetServiceEnabled(true): %v", err)
	}
	if !toggled.IsEnabled() {
		t.Fatalf("expected toggled service enabled=true")
	}
	assertUTC8Zone(t, "service.UpdatedAt", toggled.UpdatedAt)

	// Idempotent call with the same enabled value must succeed (critical on MySQL without clientFoundRows=true).
	toggledAgain, err := repo.SetServiceEnabled(ctx, svcDisabled.ID, true)
	if err != nil {
		t.Fatalf("SetServiceEnabled(true) idempotent repeat: %v", err)
	}
	if !toggledAgain.IsEnabled() {
		t.Fatalf("expected idempotent toggled service enabled=true")
	}

	nodeSvcs, err = repo.GetServicesForNode(ctx, "node-1", "10.0.0.1")
	if err != nil || len(nodeSvcs) != 2 {
		t.Fatalf("expected 2 enabled services for node-1 after enable, got %d err=%v", len(nodeSvcs), err)
	}

	if _, err := repo.SetServiceEnabled(ctx, svcDefault.ID, false); err != nil {
		t.Fatalf("SetServiceEnabled(false): %v", err)
	}
	bound, err := repo.GetServiceBindings(ctx, svcDefault.ID)
	if err != nil || len(bound) != 1 || bound[0] != "node-1" {
		t.Fatalf("expected bindings to remain intact when disabled, got %v err=%v", bound, err)
	}
	nodeSvcs, err = repo.GetServicesForNode(ctx, "node-1", "10.0.0.1")
	if err != nil || len(nodeSvcs) != 1 || nodeSvcs[0].ID != svcDisabled.ID {
		t.Fatalf("expected only svcDisabled after disabling svcDefault, got %+v err=%v", nodeSvcs, err)
	}

	// 7. SetServiceEnabled returns not-found for unknown ID.
	if _, err := repo.SetServiceEnabled(ctx, 99999, false); !IsNotFound(err) {
		t.Fatalf("expected ErrRecordNotFound for unknown id, got %v", err)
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

func TestSystemSettingsAndNodeMetricsAlertPersistence(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()

	// 1. SystemSetting CRUD + UTC+8 timestamp.
	if _, err := repo.GetSystemSetting(ctx, SettingKeyMetricsAlert); !IsNotFound(err) {
		t.Fatalf("expected ErrRecordNotFound before save, got %v", err)
	}
	if err := repo.SaveSystemSetting(ctx, &SystemSetting{
		Key:       SettingKeyMetricsAlert,
		ValueJSON: `{"enabled":true}`,
		UpdatedBy: "admin",
	}); err != nil {
		t.Fatalf("SaveSystemSetting create: %v", err)
	}
	if err := repo.SaveSystemSetting(ctx, &SystemSetting{
		Key:       SettingKeyMetricsAlert,
		ValueJSON: `{"enabled":false}`,
		UpdatedBy: "ops",
	}); err != nil {
		t.Fatalf("SaveSystemSetting upsert: %v", err)
	}
	gotSetting, err := repo.GetSystemSetting(ctx, SettingKeyMetricsAlert)
	if err != nil {
		t.Fatalf("GetSystemSetting: %v", err)
	}
	if gotSetting.ValueJSON != `{"enabled":false}` || gotSetting.UpdatedBy != "ops" {
		t.Fatalf("unexpected system setting: %+v", gotSetting)
	}
	assertUTC8Zone(t, "setting.UpdatedAt", gotSetting.UpdatedAt)

	if err := repo.DeleteSystemSetting(ctx, SettingKeyMetricsAlert); err != nil {
		t.Fatalf("DeleteSystemSetting: %v", err)
	}
	if _, err := repo.GetSystemSetting(ctx, SettingKeyMetricsAlert); !IsNotFound(err) {
		t.Fatalf("expected ErrRecordNotFound after delete, got %v", err)
	}

	// 2. Node.MetricsAlertEnabled defaults to true, survives UpsertNodeRegistration reconnects, and supports MySQL-safe idempotent toggle.
	if err := repo.UpsertNodeRegistration(ctx, &Node{
		ID:        "node-alert-1",
		Hostname:  "alert-host",
		PrimaryIP: "10.0.0.21",
	}); err != nil {
		t.Fatalf("UpsertNodeRegistration initial: %v", err)
	}
	node, err := repo.GetNode(ctx, "node-alert-1")
	if err != nil || !node.IsMetricsAlertEnabled() {
		t.Fatalf("expected default metrics_alert_enabled=true, got node=%+v err=%v", node, err)
	}

	// Toggle OFF + idempotent repeat OFF.
	updated, err := repo.SetNodeMetricsAlertEnabled(ctx, "node-alert-1", false)
	if err != nil || updated.IsMetricsAlertEnabled() {
		t.Fatalf("expected metrics_alert_enabled=false, got node=%+v err=%v", updated, err)
	}
	updatedAgain, err := repo.SetNodeMetricsAlertEnabled(ctx, "node-alert-1", false)
	if err != nil || updatedAgain.IsMetricsAlertEnabled() {
		t.Fatalf("expected idempotent repeat metrics_alert_enabled=false to succeed, got node=%+v err=%v", updatedAgain, err)
	}

	// Re-registration must preserve persisted metrics_alert_enabled=false.
	if err := repo.UpsertNodeRegistration(ctx, &Node{
		ID:        "node-alert-1",
		Hostname:  "alert-host-renamed",
		PrimaryIP: "10.0.0.21",
	}); err != nil {
		t.Fatalf("UpsertNodeRegistration reconnect: %v", err)
	}
	afterReconnect, err := repo.GetNode(ctx, "node-alert-1")
	if err != nil || afterReconnect.IsMetricsAlertEnabled() || afterReconnect.Hostname != "alert-host-renamed" {
		t.Fatalf("expected reconnect to preserve metrics_alert_enabled=false and update hostname, got %+v err=%v", afterReconnect, err)
	}

	disabledIDs, err := repo.ListMetricsAlertDisabledNodeIDs(ctx)
	if err != nil || len(disabledIDs) != 1 || disabledIDs[0] != "node-alert-1" {
		t.Fatalf("unexpected disabled node IDs: %v err=%v", disabledIDs, err)
	}

	// Unknown node returns ErrRecordNotFound.
	if _, err := repo.SetNodeMetricsAlertEnabled(ctx, "missing-node", false); !IsNotFound(err) {
		t.Fatalf("expected ErrRecordNotFound for unknown node, got %v", err)
	}

	// 3. ValidateMetricsAlertSettings boundaries.
	valid := MetricsAlertSettings{
		Enabled:                  true,
		CPUThreshold:             90,
		MemThreshold:             85,
		DiskThreshold:            0, // disabled metric allowed
		InodeThreshold:           90,
		ConsecutiveCount:         6,
		HysteresisPercent:        5,
		RecoveryConsecutiveCount: 3,
		SuppressSeconds:          300,
		OOMAlertEnabled:          true,
	}
	if err := ValidateMetricsAlertSettings(valid); err != nil {
		t.Fatalf("expected valid settings to pass, got %v", err)
	}
	badHyst := valid
	badHyst.MemThreshold = 5
	badHyst.HysteresisPercent = 5
	if err := ValidateMetricsAlertSettings(badHyst); err == nil {
		t.Fatal("expected hysteresis_percent >= enabled threshold to be rejected")
	}
	badCount := valid
	badCount.ConsecutiveCount = 361
	if err := ValidateMetricsAlertSettings(badCount); err == nil {
		t.Fatal("expected consecutive_count > 360 to be rejected")
	}
	badSuppress := valid
	badSuppress.SuppressSeconds = 86401
	if err := ValidateMetricsAlertSettings(badSuppress); err == nil {
		t.Fatal("expected suppress_seconds > 86400 to be rejected")
	}
}

func TestNodeMetricsCreatedAtIndexAndPurge(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()

	if !repo.db.Migrator().HasIndex(&NodeMetric{}, "idx_node_metrics_created_at") {
		t.Fatal("expected idx_node_metrics_created_at index on node_metrics.created_at")
	}
	if !repo.db.Migrator().HasIndex(&NodeMetric{}, "idx_node_metric_ts") {
		t.Fatal("expected idx_node_metric_ts composite index on node_metrics")
	}

	now := time.Now()
	if err := repo.SaveNodeMetric(ctx, &NodeMetric{NodeID: "n1", CPUPercent: 10, CreatedAt: now.Add(-10 * 24 * time.Hour)}); err != nil {
		t.Fatalf("SaveNodeMetric old: %v", err)
	}
	if err := repo.SaveNodeMetric(ctx, &NodeMetric{NodeID: "n1", CPUPercent: 20, CreatedAt: now.Add(-1 * time.Hour)}); err != nil {
		t.Fatalf("SaveNodeMetric recent: %v", err)
	}

	removed, err := repo.PurgeOldMetrics(ctx, now.Add(-7*24*time.Hour))
	if err != nil {
		t.Fatalf("PurgeOldMetrics: %v", err)
	}
	if removed != 1 {
		t.Fatalf("expected 1 purged row, got %d", removed)
	}
}

func TestMarkStaleNodesOfflineExcludesFreshSessions(t *testing.T) {
	repo := openTestRepo(t)
	ctx := context.Background()

	for _, id := range []string{"node-live", "node-dead"} {
		if err := repo.UpsertNodeRegistration(ctx, &Node{
			ID:        id,
			Hostname:  id,
			PrimaryIP: "10.0.0.1",
		}); err != nil {
			t.Fatalf("UpsertNodeRegistration(%s): %v", id, err)
		}
	}

	cutoff := time.Now().Add(2 * time.Minute)
	ids, err := repo.MarkStaleNodesOffline(ctx, cutoff, "node-live")
	if err != nil {
		t.Fatalf("MarkStaleNodesOffline: %v", err)
	}
	if len(ids) != 1 || ids[0] != "node-dead" {
		t.Fatalf("expected only node-dead marked offline, got %v", ids)
	}

	liveNode, err := repo.GetNode(ctx, "node-live")
	if err != nil || !liveNode.Online {
		t.Fatalf("expected node-live to stay online, got node=%+v err=%v", liveNode, err)
	}
	deadNode, err := repo.GetNode(ctx, "node-dead")
	if err != nil || deadNode.Online {
		t.Fatalf("expected node-dead to be offline, got node=%+v err=%v", deadNode, err)
	}
}
