package api

import (
	"Talos/conf"
	"Talos/internal/pkg/executor"
	talospb "Talos/internal/proto"
	"Talos/internal/server/store"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestDiscoveryProbeScriptPassesCommandGuard(t *testing.T) {
	guard, err := executor.NewCommandGuard(nil)
	if err != nil {
		t.Fatalf("NewCommandGuard: %v", err)
	}
	if err := guard.Validate(discoveryProbeScript); err != nil {
		t.Fatalf("discoveryProbeScript rejected by CommandGuard: %v", err)
	}
}

func TestParseAndBuildDiscoveredServices(t *testing.T) {
	sample := `===TALOS_PORTS===
State   Recv-Q Send-Q Local Address:Port Peer Address:Port Process
LISTEN  0      128    0.0.0.0:80         0.0.0.0:*         users:(("nginx",pid=101,fd=6),("nginx",pid=102,fd=6))
LISTEN  0      128    0.0.0.0:22         0.0.0.0:*         users:(("sshd",pid=201,fd=3))
LISTEN  0      128    0.0.0.0:6379       0.0.0.0:*         users:(("docker-proxy",pid=301,fd=4))
LISTEN  0      128    0.0.0.0:8080       0.0.0.0:*         users:(("java",pid=401,fd=12))
LISTEN  0      128    127.0.0.1:9000     0.0.0.0:*         users:(("python3",402,5))

===TALOS_SYSTEMD===
Id=nginx.service
Description=A high performance web server
MainPID=101
ExecMainPID=101
WorkingDirectory=
User=root
ExecStart={ path=/usr/sbin/nginx ; argv[]=/usr/sbin/nginx -g daemon on; }

Id=sshd.service
Description=OpenSSH server daemon
MainPID=201
ExecMainPID=201
WorkingDirectory=
User=root
ExecStart={ path=/usr/sbin/sshd ; argv[]=/usr/sbin/sshd -D }

Id=user@1000.service
Description=User Manager for UID 1000
MainPID=900
ExecMainPID=900
WorkingDirectory=
User=appuser
ExecStart={ path=/usr/lib/systemd/systemd ; argv[]=/usr/lib/systemd/systemd --user }

===TALOS_DOCKER===
abc123456789abcdef|redis-prod|redis:7-alpine|Up 3 days|0.0.0.0:6379->6379/tcp, [::]:6379->6379/tcp
def987654321fedcba|k8s_POD_demo|registry.k8s.io/pause:3.9|Up 3 days|

===TALOS_PROCS===
101|1|root|nginx|/|nginx.service|||nginx: master process /usr/sbin/nginx
102|101|www-data|nginx|/|nginx.service|||nginx: worker process
201|1|root|sshd|/|sshd.service|||sshd: /usr/sbin/sshd -D
301|1|root|docker-proxy|/|docker.service|||/usr/bin/docker-proxy -host-port 6379
401|1|appuser|java|/opt/orders|user@1000.service||restart.sh,start.sh|java -Xms512m -jar /opt/orders/orders-api-1.2.3.jar --server.port=8080
402|1|root|python3|/srv/billing|| ||python3 /srv/billing/billing_worker.py --port 9000
`

	snap := parseDiscoveryOutput(sample)
	bound := []store.Service{
		{ID: 11, Name: "nginx", Env: "prod", CheckType: "systemd", SystemdUnit: "nginx.service", Enabled: store.BoolPtr(true)},
	}
	all := []store.Service{
		bound[0],
		{ID: 22, Name: "redis-prod", Env: "prod", CheckType: "docker", DockerContainer: "redis-prod", Enabled: store.BoolPtr(true)},
	}

	items := buildDiscoveredServices(snap, "prod", bound, all)

	byKey := make(map[string]DiscoveredService, len(items))
	for _, it := range items {
		byKey[it.Key] = it
	}

	// 1. nginx attributed to systemd, ports attached, marked already_monitored, no duplicate process
	nginx, ok := byKey["systemd:nginx.service"]
	if !ok {
		t.Fatalf("expected systemd:nginx.service, got keys: %v", keysOf(byKey))
	}
	if nginx.Category != "middleware" || !nginx.AlreadyMonitored || nginx.MatchedServiceID != 11 || nginx.SuggestedAction != "monitored" {
		t.Fatalf("unexpected nginx discovery: %+v", nginx)
	}
	if len(nginx.Ports) != 1 || nginx.Ports[0] != 80 {
		t.Fatalf("expected nginx port [80], got %v", nginx.Ports)
	}
	if nginx.SuggestedService.HealCmd != "systemctl restart nginx.service" {
		t.Fatalf("unexpected nginx heal_cmd: %q", nginx.SuggestedService.HealCmd)
	}

	// 2. redis-prod discovered via docker, docker-proxy NOT duplicated, matched to existing unbound service
	redis, ok := byKey["docker:redis-prod"]
	if !ok {
		t.Fatalf("expected docker:redis-prod, got keys: %v", keysOf(byKey))
	}
	if redis.Category != "middleware" || redis.AlreadyMonitored || redis.ExistingServiceID != 22 || redis.SuggestedAction != "bind_existing" {
		t.Fatalf("unexpected redis discovery: %+v", redis)
	}
	if len(redis.Ports) != 1 || redis.Ports[0] != 6379 {
		t.Fatalf("expected redis port [6379], got %v", redis.Ports)
	}

	// 3. Java standalone process extracted cleanly
	var foundJava, foundPy *DiscoveredService
	for i := range items {
		if items[i].Name == "orders-api" {
			foundJava = &items[i]
		}
		if items[i].Name == "billing_worker" {
			foundPy = &items[i]
		}
		if strings.Contains(items[i].Key, "docker-proxy") {
			t.Fatalf("docker-proxy should be deduplicated when owned by docker container: %+v", items[i])
		}
	}
	if foundJava == nil {
		t.Fatalf("expected Java process orders-api to be discovered, got %+v", items)
	}
	if foundJava.Category != "business" || foundJava.SuggestedService.CmdlinePattern != "orders-api-1.2.3.jar" ||
		foundJava.SuggestedService.Port != 8080 || !foundJava.SuggestedService.CheckPort ||
		foundJava.SuggestedService.Cwd != "/opt/orders" || foundJava.SuggestedService.Owner != "appuser" {
		t.Fatalf("unexpected java suggestion: %+v", foundJava)
	}
	if len(foundJava.HintScripts) != 2 {
		t.Fatalf("expected hint scripts [restart.sh, start.sh], got %v", foundJava.HintScripts)
	}
	if foundPy == nil || foundPy.SuggestedService.Port != 9000 || foundPy.SuggestedService.Owner != "" {
		t.Fatalf("unexpected python discovery: %+v", foundPy)
	}

	// 4. sshd and k8s pause container classified as system
	if sshd, ok := byKey["systemd:sshd.service"]; !ok || sshd.Category != "system" {
		t.Fatalf("expected sshd.service classified as system, got %+v", sshd)
	}
	if pause, ok := byKey["docker:k8s_POD_demo"]; !ok || pause.Category != "system" {
		t.Fatalf("expected k8s_POD_demo classified as system, got %+v", pause)
	}

	// 5. Sort order: unmonitored business comes before system and already monitored
	if items[0].Category != "business" || items[0].AlreadyMonitored {
		t.Fatalf("expected first discovered item to be unmonitored business, got %+v", items[0])
	}
}

type fakeDiscoveryHub struct {
	mu           sync.Mutex
	online       map[string]bool
	probeOutput  string
	syncedTarget []string
}

func (f *fakeDiscoveryHub) IsNodeOnline(nodeID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.online[nodeID]
}

func (f *fakeDiscoveryHub) DispatchTask(_ context.Context, nodeID, _, _, _ string, _ int32, _, _ string, _ bool) (*store.TaskExecution, error) {
	return &store.TaskExecution{TaskID: "discover-task-1", NodeID: nodeID, Status: "running"}, nil
}

func (f *fakeDiscoveryHub) WaitTaskCompletion(_ context.Context, taskID string) (*store.TaskExecution, error) {
	return &store.TaskExecution{
		TaskID:   taskID,
		Status:   "finished",
		ExitCode: 0,
		Output:   f.probeOutput,
	}, nil
}

func (f *fakeDiscoveryHub) SendControl(context.Context, string, *talospb.ControlAgentCommand, string, string) error {
	return nil
}
func (f *fakeDiscoveryHub) RequestLogRead(context.Context, string, *talospb.LogReadRequest) (*talospb.LogReadResponse, error) {
	return nil, nil
}
func (f *fakeDiscoveryHub) SyncNodeServices(_ context.Context, targetKey string) {
	f.mu.Lock()
	f.syncedTarget = append(f.syncedTarget, targetKey)
	f.mu.Unlock()
}
func (f *fakeDiscoveryHub) CancelTask(context.Context, string) error { return nil }
func (f *fakeDiscoveryHub) RequestFileSync(context.Context, string, *talospb.FileSyncCommand, string, string) (*talospb.FileSyncResponse, error) {
	return nil, nil
}
func (f *fakeDiscoveryHub) SubscribeTask(string) ([]store.TaskChunkEvent, <-chan store.TaskChunkEvent, bool, func()) {
	return nil, nil, true, func() {}
}
func (f *fakeDiscoveryHub) SubscribeEvents() (<-chan store.GlobalEvent, func()) {
	return nil, func() {}
}
func (f *fakeDiscoveryHub) PublishGlobalEvent(store.GlobalEvent)      {}
func (f *fakeDiscoveryHub) ClearServiceHealState([]string, ...string) {}
func (f *fakeDiscoveryHub) GetMetricsAlertSettings() store.MetricsAlertSettingsResponse {
	return store.MetricsAlertSettingsResponse{}
}
func (f *fakeDiscoveryHub) UpdateMetricsAlertSettings(context.Context, store.MetricsAlertSettings, string, string) (store.MetricsAlertSettingsResponse, error) {
	return store.MetricsAlertSettingsResponse{}, nil
}
func (f *fakeDiscoveryHub) ResetMetricsAlertSettings(context.Context, string, string) (store.MetricsAlertSettingsResponse, error) {
	return store.MetricsAlertSettingsResponse{}, nil
}
func (f *fakeDiscoveryHub) SetNodeMetricsAlertEnabled(context.Context, string, bool, string, string) (*store.Node, error) {
	return nil, nil
}
func (f *fakeDiscoveryHub) SendTestAlert(context.Context, string) error { return nil }

func TestDiscoverAndQuickMonitorHandlers(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "talos-discover.db")
	repo, err := store.Open(conf.DatabaseConf{Driver: "sqlite", DSN: dbPath})
	if err != nil {
		t.Fatalf("open sqlite repo: %v", err)
	}
	defer repo.Close()

	ctx := context.Background()
	if err := repo.UpsertNodeRegistration(ctx, &store.Node{
		ID:         "node-app-01",
		Hostname:   "app-01",
		PrimaryIP:  "10.0.1.10",
		LabelsJSON: `{"env":"staging"}`,
		Online:     true,
	}); err != nil {
		t.Fatalf("upsert online node: %v", err)
	}
	if err := repo.UpsertNodeRegistration(ctx, &store.Node{
		ID:        "node-offline",
		Hostname:  "offline-01",
		PrimaryIP: "10.0.1.11",
		Online:    false,
	}); err != nil {
		t.Fatalf("upsert offline node: %v", err)
	}

	existingSvc := &store.Service{
		Name:            "redis-cache",
		Env:             "staging",
		CheckType:       "docker",
		DockerContainer: "redis-cache",
		HealCmd:         "docker restart redis-cache",
	}
	if err := repo.SaveService(ctx, existingSvc); err != nil {
		t.Fatalf("save existing service: %v", err)
	}

	hub := &fakeDiscoveryHub{
		online: map[string]bool{"node-app-01": true},
		probeOutput: `===TALOS_PORTS===
LISTEN 0 128 0.0.0.0:8080 0.0.0.0:* users:(("java",pid=500,fd=10))
===TALOS_SYSTEMD===
===TALOS_DOCKER===
112233445566|redis-cache|redis:7|Up 1 day|0.0.0.0:6379->6379/tcp
===TALOS_PROCS===
500|1|root|java|/opt/demo|||start.sh|java -jar /opt/demo/demo-svc.jar
`,
	}

	router := NewRouter(&conf.ServerConf{
		Security: conf.SecurityConf{APIKey: "test-api-key"},
	}, repo, hub, nil, nil, nil)

	// 1. Offline node rejected
	req := httptest.NewRequest(http.MethodPost, "/api/v1/nodes/node-offline/discover-services", nil)
	req.Header.Set("X-API-Key", "test-api-key")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for offline node, got %d: %s", rec.Code, rec.Body.String())
	}

	// 2. Online node discover succeeds
	req = httptest.NewRequest(http.MethodPost, "/api/v1/nodes/node-app-01/discover-services", nil)
	req.Header.Set("X-API-Key", "test-api-key")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for discover-services, got %d: %s", rec.Code, rec.Body.String())
	}
	var discResp DiscoverNodeServicesResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &discResp); err != nil {
		t.Fatalf("decode discover response: %v", err)
	}
	if discResp.DefaultEnv != "staging" || len(discResp.Services) != 2 {
		t.Fatalf("unexpected discover response: %+v", discResp)
	}

	// 3. Batch quick-monitor: create 1 + bind_existing 1 + 1 invalid item
	qmBody := QuickMonitorRequest{
		Items: []QuickMonitorItem{
			{
				Mode: "create",
				Service: store.Service{
					Name:           "demo-svc",
					Env:            "staging",
					CheckType:      "process",
					CmdlinePattern: "demo-svc.jar",
					CheckPort:      true,
					Port:           8080,
					Cwd:            "/opt/demo",
				},
			},
			{
				Mode:              "bind_existing",
				ExistingServiceID: existingSvc.ID,
			},
			{
				Mode: "create",
				Service: store.Service{
					Name:      "bad-svc",
					CheckType: "systemd", // missing systemd_unit
				},
			},
		},
	}
	raw, _ := json.Marshal(qmBody)
	req = httptest.NewRequest(http.MethodPost, "/api/v1/nodes/node-app-01/quick-monitor", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", "test-api-key")
	req.Header.Set("X-Caller", "ops-admin")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for quick-monitor, got %d: %s", rec.Code, rec.Body.String())
	}
	var qmResp QuickMonitorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &qmResp); err != nil {
		t.Fatalf("decode quick-monitor response: %v", err)
	}
	if qmResp.CreatedCount != 1 || qmResp.BoundCount != 1 || qmResp.FailedCount != 1 || !qmResp.Synced {
		t.Fatalf("unexpected quick-monitor summary: %+v", qmResp)
	}
	if len(hub.syncedTarget) != 1 || hub.syncedTarget[0] != "node-app-01" {
		t.Fatalf("expected single SyncNodeServices call for node-app-01, got %v", hub.syncedTarget)
	}

	// Verify both services are now bound to node-app-01
	boundNow, err := repo.GetBoundServicesForNode(ctx, "node-app-01", "10.0.1.10")
	if err != nil || len(boundNow) != 2 {
		t.Fatalf("expected 2 bound services after quick-monitor, got %d (err=%v)", len(boundNow), err)
	}

	// Verify audit log written
	logs, total, err := repo.ListAuditLogs(ctx, "api", 1, 10)
	if err != nil || total < 1 || logs[0].Action != "quick_monitor_services" || logs[0].Actor != "ops-admin" {
		t.Fatalf("expected quick_monitor_services audit log, got total=%d logs=%+v err=%v", total, logs, err)
	}
}

func keysOf(m map[string]DiscoveredService) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
