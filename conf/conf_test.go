package conf

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadAgentConfigPrecedence(t *testing.T) {
	dir := t.TempDir()
	tomlContent := `
server_addr = "10.0.0.10:50052"
local_api_addr = "127.0.0.1:50059"
auth_token = "file-token"
collect_interval_sec = 20

[labels]
env = "prod"
role = "web"
`
	if err := os.WriteFile(filepath.Join(dir, "agent.toml"), []byte(tomlContent), 0600); err != nil {
		t.Fatalf("write agent.toml: %v", err)
	}

	t.Setenv("TALOS_AGENT_COLLECT_INTERVAL_SEC", "30")

	cliSrv := "192.168.1.100:50052"
	cfg, err := LoadAgentConfig(AgentLoadOptions{
		ConfDir:    dir,
		ServerAddr: &cliSrv,
	})
	if err != nil {
		t.Fatalf("LoadAgentConfig failed: %v", err)
	}

	if cfg.ServerAddr != cliSrv {
		t.Fatalf("expected CLI server_addr %q to override file, got %q", cliSrv, cfg.ServerAddr)
	}
	if cfg.AuthToken != "file-token" {
		t.Fatalf("expected file auth_token 'file-token', got %q", cfg.AuthToken)
	}
	if cfg.CollectIntervalSec != 30 {
		t.Fatalf("expected env collect_interval_sec=30, got %d", cfg.CollectIntervalSec)
	}
	if cfg.Labels["env"] != "prod" || cfg.Labels["role"] != "web" {
		t.Fatalf("unexpected labels: %#v", cfg.Labels)
	}
}

func TestLoadServerConfigPrecedence(t *testing.T) {
	dir := t.TempDir()
	tomlContent := `
http_addr = "0.0.0.0:50050"
grpc_addr = "0.0.0.0:50052"
node_offline_timeout_sec = 60

[database]
driver = "mysql"
host = "10.0.0.2"
port = 3306
user = "talos"
password = "secret"
db = "talos"
retention_days = 14

[security]
auth_token = "cluster-secret"
api_key = "api-secret"

[ai]
enabled = true
base_url = "https://example.invalid/v1"
model = "deepseek-chat"
read_only_mode = false
auto_diagnose_on_alert = true
`
	if err := os.WriteFile(filepath.Join(dir, "server.toml"), []byte(tomlContent), 0600); err != nil {
		t.Fatalf("write server.toml: %v", err)
	}

	cliHTTP := "127.0.0.1:51050"
	cfg, err := LoadServerConfig(ServerLoadOptions{
		ConfDir:  dir,
		HTTPAddr: &cliHTTP,
	})
	if err != nil {
		t.Fatalf("LoadServerConfig failed: %v", err)
	}

	if cfg.HTTPAddr != cliHTTP {
		t.Fatalf("expected CLI http_addr %q, got %q", cliHTTP, cfg.HTTPAddr)
	}
	if cfg.Database.Driver != "mysql" || cfg.Database.RetentionDays != 14 {
		t.Fatalf("unexpected database config: %+v", cfg.Database)
	}
	if cfg.Security.AuthToken != "cluster-secret" || cfg.Security.APIKey != "api-secret" {
		t.Fatalf("unexpected security config: %+v", cfg.Security)
	}
	if cfg.AI.ReadOnlyMode || !cfg.AI.AutoDiagnoseOnAlert || cfg.AI.Model != "deepseek-chat" {
		t.Fatalf("unexpected AI config: %+v", cfg.AI)
	}
}

func TestLoadServerConfigMySQLDefaultEmptyDSN(t *testing.T) {
	dir := t.TempDir()
	tomlContent := `
[database]
driver = "mysql"
host = "db.local"
`
	if err := os.WriteFile(filepath.Join(dir, "server.toml"), []byte(tomlContent), 0600); err != nil {
		t.Fatalf("write server.toml: %v", err)
	}

	cfg, err := LoadServerConfig(ServerLoadOptions{ConfDir: dir})
	if err != nil {
		t.Fatalf("LoadServerConfig failed: %v", err)
	}
	if cfg.Database.Driver != "mysql" || cfg.Database.Host != "db.local" {
		t.Fatalf("unexpected mysql config: %+v", cfg.Database)
	}
	if cfg.Database.DSN != "" {
		t.Fatalf("expected empty default database DSN for mysql config, got %q", cfg.Database.DSN)
	}
	if cfg.MetricsAlert.HysteresisPercent != 5 || cfg.MetricsAlert.RecoveryConsecutiveCount != 3 || !cfg.MetricsAlert.OOMAlertEnabled {
		t.Fatalf("unexpected default metrics_alert anti-flapping fields: %+v", cfg.MetricsAlert)
	}
}

func TestLoadServerConfigMetricsAlertOverrides(t *testing.T) {
	dir := t.TempDir()
	tomlContent := `
[metrics_alert]
enabled = true
cpu_threshold = 85
consecutive_count = 6
hysteresis_percent = 0
recovery_consecutive_count = 4
oom_alert_enabled = false
`
	if err := os.WriteFile(filepath.Join(dir, "server.toml"), []byte(tomlContent), 0600); err != nil {
		t.Fatalf("write server.toml: %v", err)
	}
	cfg, err := LoadServerConfig(ServerLoadOptions{ConfDir: dir})
	if err != nil {
		t.Fatalf("LoadServerConfig failed: %v", err)
	}
	if cfg.MetricsAlert.CPUThreshold != 85 || cfg.MetricsAlert.ConsecutiveCount != 6 ||
		cfg.MetricsAlert.HysteresisPercent != 0 || cfg.MetricsAlert.RecoveryConsecutiveCount != 4 ||
		cfg.MetricsAlert.OOMAlertEnabled {
		t.Fatalf("unexpected overridden metrics_alert config: %+v", cfg.MetricsAlert)
	}
}

func TestLoadServerConfigAgentInstallOverrides(t *testing.T) {
	dir := t.TempDir()
	tomlContent := `
[agent_install]
bin_dir = "/opt/talos/agents"
public_grpc_addr = "10.0.0.10:50052"
public_download_url = "https://talos.example.com"
`
	if err := os.WriteFile(filepath.Join(dir, "server.toml"), []byte(tomlContent), 0600); err != nil {
		t.Fatalf("write server.toml: %v", err)
	}
	t.Setenv("TALOS_SERVER_AGENT_INSTALL_PUBLIC_GRPC_ADDR", "10.0.0.20:30052")

	cfg, err := LoadServerConfig(ServerLoadOptions{ConfDir: dir})
	if err != nil {
		t.Fatalf("LoadServerConfig failed: %v", err)
	}
	if cfg.AgentInstall.BinDir != "/opt/talos/agents" {
		t.Fatalf("unexpected bin_dir: %q", cfg.AgentInstall.BinDir)
	}
	if cfg.AgentInstall.PublicGRPCAddr != "10.0.0.20:30052" {
		t.Fatalf("expected env override for public_grpc_addr, got %q", cfg.AgentInstall.PublicGRPCAddr)
	}
	if cfg.AgentInstall.PublicDownloadURL != "https://talos.example.com" {
		t.Fatalf("unexpected public_download_url: %q", cfg.AgentInstall.PublicDownloadURL)
	}
}
