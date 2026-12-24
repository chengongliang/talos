package conf

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/viper"
)

// AgentConf defines configuration for talos-agent.
type AgentConf struct {
	NodeID                string            `mapstructure:"node_id" json:"node_id"`
	HostName              string            `mapstructure:"host_name" json:"host_name"`
	Labels                map[string]string `mapstructure:"labels" json:"labels"`
	ServerAddr            string            `mapstructure:"server_addr" json:"server_addr"`
	LocalAPIAddr          string            `mapstructure:"local_api_addr" json:"local_api_addr"`
	ConfDir               string            `mapstructure:"conf_dir" json:"conf_dir"`
	StateDir              string            `mapstructure:"state_dir" json:"state_dir"`
	CollectIntervalSec    int               `mapstructure:"collect_interval_sec" json:"collect_interval_sec"`
	CheckIntervalSec      int               `mapstructure:"check_interval_sec" json:"check_interval_sec"`
	DefaultTaskTimeoutSec int               `mapstructure:"default_task_timeout_sec" json:"default_task_timeout_sec"`
	EventBufferSize       int               `mapstructure:"event_buffer_size" json:"event_buffer_size"`
	AuthToken             string            `mapstructure:"auth_token" json:"-"`
	BlockedCmdPatterns    []string          `mapstructure:"blocked_cmd_patterns" json:"blocked_cmd_patterns"`
}

// ServerConf defines configuration for talos-server.
type ServerConf struct {
	HTTPAddr              string           `mapstructure:"http_addr" json:"http_addr"`
	GRPCAddr              string           `mapstructure:"grpc_addr" json:"grpc_addr"`
	ConfDir               string           `mapstructure:"conf_dir" json:"conf_dir"`
	NodeOfflineTimeoutSec int              `mapstructure:"node_offline_timeout_sec" json:"node_offline_timeout_sec"`
	Database              DatabaseConf     `mapstructure:"database" json:"database"`
	Security              SecurityConf     `mapstructure:"security" json:"security"`
	MetricsAlert          MetricsAlertConf `mapstructure:"metrics_alert" json:"metrics_alert"`
	Alert                 AlertConf        `mapstructure:"alert" json:"alert"`
	AI                    AIConf           `mapstructure:"ai" json:"ai"`
	AgentInstall          AgentInstallConf `mapstructure:"agent_install" json:"agent_install"`
}

// AgentInstallConf controls one-click agent installer defaults and bundled binary discovery.
type AgentInstallConf struct {
	BinDir            string `mapstructure:"bin_dir" json:"bin_dir"`
	PublicGRPCAddr    string `mapstructure:"public_grpc_addr" json:"public_grpc_addr"`
	PublicDownloadURL string `mapstructure:"public_download_url" json:"public_download_url"`
}

// DatabaseConf defines MySQL or SQLite storage settings.
type DatabaseConf struct {
	Driver        string `mapstructure:"driver" json:"driver"` // mysql or sqlite
	DSN           string `mapstructure:"dsn" json:"dsn"`       // optional direct DSN or sqlite file path
	Host          string `mapstructure:"host" json:"host"`
	Port          int    `mapstructure:"port" json:"port"`
	User          string `mapstructure:"user" json:"user"`
	Password      string `mapstructure:"password" json:"-"`
	DB            string `mapstructure:"db" json:"db"`
	RetentionDays int    `mapstructure:"retention_days" json:"retention_days"`
}

// SecurityConf defines authentication and command guardrail settings.
type SecurityConf struct {
	AuthToken          string   `mapstructure:"auth_token" json:"-"`
	APIKey             string   `mapstructure:"api_key" json:"-"`
	BlockedCmdPatterns []string `mapstructure:"blocked_cmd_patterns" json:"blocked_cmd_patterns"`
}

// MetricsAlertConf defines host metric thresholds and anti-flapping settings for alerts.
type MetricsAlertConf struct {
	Enabled                  bool    `mapstructure:"enabled" json:"enabled"`
	CPUThreshold             float64 `mapstructure:"cpu_threshold" json:"cpu_threshold"`
	MemThreshold             float64 `mapstructure:"mem_threshold" json:"mem_threshold"`
	DiskThreshold            float64 `mapstructure:"disk_threshold" json:"disk_threshold"`
	InodeThreshold           float64 `mapstructure:"inode_threshold" json:"inode_threshold"`
	ConsecutiveCount         int     `mapstructure:"consecutive_count" json:"consecutive_count"`
	HysteresisPercent        float64 `mapstructure:"hysteresis_percent" json:"hysteresis_percent"`
	RecoveryConsecutiveCount int     `mapstructure:"recovery_consecutive_count" json:"recovery_consecutive_count"`
	OOMAlertEnabled          bool    `mapstructure:"oom_alert_enabled" json:"oom_alert_enabled"`
}

// AlertConf defines notification channels.
type AlertConf struct {
	Enabled           bool   `mapstructure:"enabled" json:"enabled"`
	WebhookURL        string `mapstructure:"webhook_url" json:"webhook_url"`
	DingTalkAPI       string `mapstructure:"dingtalk_api" json:"dingtalk_api"`
	DingTalkToken     string `mapstructure:"dingtalk_token" json:"-"`
	DingTalkRobot     string `mapstructure:"dingtalk_robot" json:"dingtalk_robot"`
	MailAPI           string `mapstructure:"mail_api" json:"mail_api"`
	MailToken         string `mapstructure:"mail_token" json:"-"`
	MailSender        string `mapstructure:"mail_sender" json:"mail_sender"`
	MaintainRecipient string `mapstructure:"maintain_recipient" json:"maintain_recipient"`
	SuppressSeconds   int    `mapstructure:"suppress_seconds" json:"suppress_seconds"`
}

// AIConf defines MCP and OpenAI-compatible diagnostic client settings.
type AIConf struct {
	Enabled             bool   `mapstructure:"enabled" json:"enabled"`
	BaseURL             string `mapstructure:"base_url" json:"base_url"`
	APIKey              string `mapstructure:"api_key" json:"-"`
	Model               string `mapstructure:"model" json:"model"`
	TimeoutSec          int    `mapstructure:"timeout_sec" json:"timeout_sec"`
	ReadOnlyMode        bool   `mapstructure:"read_only_mode" json:"read_only_mode"`
	AutoDiagnoseOnAlert bool   `mapstructure:"auto_diagnose_on_alert" json:"auto_diagnose_on_alert"`
}

// AgentLoadOptions controls config resolution precedence: defaults < file < env < CLI flags.
type AgentLoadOptions struct {
	ConfigFile string
	ConfDir    string
	ServerAddr *string
	LocalAddr  *string
	AuthToken  *string
	NodeID     *string
	StateDir   *string
}

// ServerLoadOptions controls config resolution precedence: defaults < file < env < CLI flags.
type ServerLoadOptions struct {
	ConfigFile string
	ConfDir    string
	HTTPAddr   *string
	GRPCAddr   *string
	AuthToken  *string
	APIKey     *string
}

func defaultAgentConf() AgentConf {
	return AgentConf{
		Labels:                map[string]string{},
		ServerAddr:            "127.0.0.1:50052",
		LocalAPIAddr:          "127.0.0.1:50051",
		ConfDir:               "/etc/talos",
		StateDir:              "/var/lib/talos",
		CollectIntervalSec:    10,
		CheckIntervalSec:      10,
		DefaultTaskTimeoutSec: 60,
		EventBufferSize:       256,
	}
}

func defaultServerConf() ServerConf {
	return ServerConf{
		HTTPAddr:              "0.0.0.0:50050",
		GRPCAddr:              "0.0.0.0:50052",
		ConfDir:               "/etc/talos",
		NodeOfflineTimeoutSec: 45,
		Database: DatabaseConf{
			Driver:        "sqlite",
			DSN:           "",
			Host:          "127.0.0.1",
			Port:          3306,
			User:          "root",
			DB:            "talos",
			RetentionDays: 7,
		},
		MetricsAlert: MetricsAlertConf{
			Enabled:                  true,
			CPUThreshold:             90,
			MemThreshold:             90,
			DiskThreshold:            90,
			InodeThreshold:           90,
			ConsecutiveCount:         3,
			HysteresisPercent:        5,
			RecoveryConsecutiveCount: 3,
			OOMAlertEnabled:          true,
		},
		Alert: AlertConf{
			SuppressSeconds: 300,
		},
		AI: AIConf{
			Enabled:      true,
			BaseURL:      "https://api.openai.com/v1",
			Model:        "gpt-4o-mini",
			TimeoutSec:   45,
			ReadOnlyMode: true,
		},
	}
}

func newViperWithEnv(envPrefix string) *viper.Viper {
	v := viper.New()
	v.SetEnvPrefix(envPrefix)
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()
	return v
}

func readOptionalConfig(v *viper.Viper, configFile, confDir, defaultName string) error {
	if configFile != "" {
		v.SetConfigFile(configFile)
		return v.ReadInConfig()
	}
	if confDir != "" {
		candidate := filepath.Join(confDir, defaultName+".toml")
		if _, err := os.Stat(candidate); err == nil {
			v.SetConfigFile(candidate)
			return v.ReadInConfig()
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// LoadAgentConfig loads AgentConf with precedence: defaults < TOML file < env < CLI flags.
func LoadAgentConfig(opts AgentLoadOptions) (*AgentConf, error) {
	cfg := defaultAgentConf()
	if opts.ConfDir != "" {
		cfg.ConfDir = opts.ConfDir
	}
	v := newViperWithEnv("TALOS_AGENT")
	bindAgentDefaults(v, cfg)

	if err := readOptionalConfig(v, opts.ConfigFile, cfg.ConfDir, "agent"); err != nil {
		return nil, fmt.Errorf("load agent config: %w", err)
	}
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal agent config: %w", err)
	}

	if opts.ConfDir != "" {
		cfg.ConfDir = opts.ConfDir
	}
	if opts.ServerAddr != nil && *opts.ServerAddr != "" {
		cfg.ServerAddr = *opts.ServerAddr
	}
	if opts.LocalAddr != nil {
		cfg.LocalAPIAddr = *opts.LocalAddr
	}
	if opts.AuthToken != nil && *opts.AuthToken != "" {
		cfg.AuthToken = *opts.AuthToken
	}
	if opts.NodeID != nil && *opts.NodeID != "" {
		cfg.NodeID = *opts.NodeID
	}
	if opts.StateDir != nil && *opts.StateDir != "" {
		cfg.StateDir = *opts.StateDir
	}
	if cfg.Labels == nil {
		cfg.Labels = map[string]string{}
	}
	if cfg.CollectIntervalSec <= 0 {
		cfg.CollectIntervalSec = 10
	}
	if cfg.CheckIntervalSec <= 0 {
		cfg.CheckIntervalSec = 10
	}
	if cfg.DefaultTaskTimeoutSec <= 0 {
		cfg.DefaultTaskTimeoutSec = 60
	}
	if cfg.EventBufferSize <= 0 {
		cfg.EventBufferSize = 256
	}
	return &cfg, nil
}

// LoadServerConfig loads ServerConf with precedence: defaults < TOML file < env < CLI flags.
func LoadServerConfig(opts ServerLoadOptions) (*ServerConf, error) {
	cfg := defaultServerConf()
	if opts.ConfDir != "" {
		cfg.ConfDir = opts.ConfDir
	}
	v := newViperWithEnv("TALOS_SERVER")
	bindServerDefaults(v, cfg)

	if err := readOptionalConfig(v, opts.ConfigFile, cfg.ConfDir, "server"); err != nil {
		return nil, fmt.Errorf("load server config: %w", err)
	}
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal server config: %w", err)
	}

	if opts.ConfDir != "" {
		cfg.ConfDir = opts.ConfDir
	}
	if opts.HTTPAddr != nil && *opts.HTTPAddr != "" {
		cfg.HTTPAddr = *opts.HTTPAddr
	}
	if opts.GRPCAddr != nil && *opts.GRPCAddr != "" {
		cfg.GRPCAddr = *opts.GRPCAddr
	}
	if opts.AuthToken != nil && *opts.AuthToken != "" {
		cfg.Security.AuthToken = *opts.AuthToken
	}
	if opts.APIKey != nil && *opts.APIKey != "" {
		cfg.Security.APIKey = *opts.APIKey
	}
	if cfg.NodeOfflineTimeoutSec <= 0 {
		cfg.NodeOfflineTimeoutSec = 45
	}
	if cfg.Database.RetentionDays <= 0 {
		cfg.Database.RetentionDays = 7
	}
	if cfg.MetricsAlert.ConsecutiveCount <= 0 {
		cfg.MetricsAlert.ConsecutiveCount = 3
	}
	if cfg.MetricsAlert.HysteresisPercent < 0 {
		cfg.MetricsAlert.HysteresisPercent = 0
	}
	if cfg.MetricsAlert.RecoveryConsecutiveCount <= 0 {
		cfg.MetricsAlert.RecoveryConsecutiveCount = 3
	}
	if cfg.AI.TimeoutSec <= 0 {
		cfg.AI.TimeoutSec = 45
	}
	return &cfg, nil
}

func bindAgentDefaults(v *viper.Viper, cfg AgentConf) {
	v.SetDefault("node_id", cfg.NodeID)
	v.SetDefault("host_name", cfg.HostName)
	v.SetDefault("labels", cfg.Labels)
	v.SetDefault("server_addr", cfg.ServerAddr)
	v.SetDefault("local_api_addr", cfg.LocalAPIAddr)
	v.SetDefault("conf_dir", cfg.ConfDir)
	v.SetDefault("state_dir", cfg.StateDir)
	v.SetDefault("collect_interval_sec", cfg.CollectIntervalSec)
	v.SetDefault("check_interval_sec", cfg.CheckIntervalSec)
	v.SetDefault("default_task_timeout_sec", cfg.DefaultTaskTimeoutSec)
	v.SetDefault("event_buffer_size", cfg.EventBufferSize)
	v.SetDefault("auth_token", cfg.AuthToken)
	v.SetDefault("blocked_cmd_patterns", cfg.BlockedCmdPatterns)
}

func bindServerDefaults(v *viper.Viper, cfg ServerConf) {
	v.SetDefault("http_addr", cfg.HTTPAddr)
	v.SetDefault("grpc_addr", cfg.GRPCAddr)
	v.SetDefault("conf_dir", cfg.ConfDir)
	v.SetDefault("node_offline_timeout_sec", cfg.NodeOfflineTimeoutSec)
	v.SetDefault("database.driver", cfg.Database.Driver)
	v.SetDefault("database.dsn", cfg.Database.DSN)
	v.SetDefault("database.host", cfg.Database.Host)
	v.SetDefault("database.port", cfg.Database.Port)
	v.SetDefault("database.user", cfg.Database.User)
	v.SetDefault("database.password", cfg.Database.Password)
	v.SetDefault("database.db", cfg.Database.DB)
	v.SetDefault("database.retention_days", cfg.Database.RetentionDays)
	v.SetDefault("security.auth_token", cfg.Security.AuthToken)
	v.SetDefault("security.api_key", cfg.Security.APIKey)
	v.SetDefault("security.blocked_cmd_patterns", cfg.Security.BlockedCmdPatterns)
	v.SetDefault("metrics_alert.enabled", cfg.MetricsAlert.Enabled)
	v.SetDefault("metrics_alert.cpu_threshold", cfg.MetricsAlert.CPUThreshold)
	v.SetDefault("metrics_alert.mem_threshold", cfg.MetricsAlert.MemThreshold)
	v.SetDefault("metrics_alert.disk_threshold", cfg.MetricsAlert.DiskThreshold)
	v.SetDefault("metrics_alert.inode_threshold", cfg.MetricsAlert.InodeThreshold)
	v.SetDefault("metrics_alert.consecutive_count", cfg.MetricsAlert.ConsecutiveCount)
	v.SetDefault("metrics_alert.hysteresis_percent", cfg.MetricsAlert.HysteresisPercent)
	v.SetDefault("metrics_alert.recovery_consecutive_count", cfg.MetricsAlert.RecoveryConsecutiveCount)
	v.SetDefault("metrics_alert.oom_alert_enabled", cfg.MetricsAlert.OOMAlertEnabled)
	v.SetDefault("alert.enabled", cfg.Alert.Enabled)
	v.SetDefault("alert.webhook_url", cfg.Alert.WebhookURL)
	v.SetDefault("alert.dingtalk_api", cfg.Alert.DingTalkAPI)
	v.SetDefault("alert.dingtalk_token", cfg.Alert.DingTalkToken)
	v.SetDefault("alert.dingtalk_robot", cfg.Alert.DingTalkRobot)
	v.SetDefault("alert.mail_api", cfg.Alert.MailAPI)
	v.SetDefault("alert.mail_token", cfg.Alert.MailToken)
	v.SetDefault("alert.mail_sender", cfg.Alert.MailSender)
	v.SetDefault("alert.maintain_recipient", cfg.Alert.MaintainRecipient)
	v.SetDefault("alert.suppress_seconds", cfg.Alert.SuppressSeconds)
	v.SetDefault("ai.enabled", cfg.AI.Enabled)
	v.SetDefault("ai.base_url", cfg.AI.BaseURL)
	v.SetDefault("ai.api_key", cfg.AI.APIKey)
	v.SetDefault("ai.model", cfg.AI.Model)
	v.SetDefault("ai.timeout_sec", cfg.AI.TimeoutSec)
	v.SetDefault("ai.read_only_mode", cfg.AI.ReadOnlyMode)
	v.SetDefault("ai.auto_diagnose_on_alert", cfg.AI.AutoDiagnoseOnAlert)
	v.SetDefault("agent_install.bin_dir", cfg.AgentInstall.BinDir)
	v.SetDefault("agent_install.public_grpc_addr", cfg.AgentInstall.PublicGRPCAddr)
	v.SetDefault("agent_install.public_download_url", cfg.AgentInstall.PublicDownloadURL)
}
