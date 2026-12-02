package store

import (
	talospb "Talos/internal/proto"
	"time"
)

// Node stores registered infrastructure node metadata, labels, and latest telemetry snapshot.
type Node struct {
	ID                 string    `gorm:"primaryKey;size:128" json:"id"`
	Hostname           string    `gorm:"size:128;index" json:"hostname"`
	PrimaryIP          string    `gorm:"size:64;index" json:"primary_ip"`
	AllIPsJSON         string    `gorm:"type:text" json:"all_ips_json"`
	OS                 string    `gorm:"size:64" json:"os"`
	Platform           string    `gorm:"size:128" json:"platform"`
	Arch               string    `gorm:"size:32" json:"arch"`
	KernelVersion      string    `gorm:"size:128" json:"kernel_version"`
	CPUModel           string    `gorm:"size:255" json:"cpu_model"`
	CPUCores           int32     `json:"cpu_cores"`
	MemTotalBytes      uint64    `json:"mem_total_bytes"`
	DisksJSON          string    `gorm:"type:text" json:"disks_json"`
	ListeningPortsJSON string    `gorm:"type:text" json:"listening_ports_json"`
	LabelsJSON         string    `gorm:"type:text" json:"labels_json"`
	AgentVersion       string    `gorm:"size:32" json:"agent_version"`
	Online             bool      `gorm:"index" json:"online"`
	MaintainMode       bool      `json:"maintain_mode"`
	LastSeenAt         time.Time `gorm:"index" json:"last_seen_at"`
	LastMetricsJSON    string    `gorm:"type:text" json:"last_metrics_json"`
	CreatedAt          time.Time `json:"created_at"`
	UpdatedAt          time.Time `json:"updated_at"`
}

// NodeMetric stores periodic time-series load and system health metrics.
type NodeMetric struct {
	ID              uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	NodeID          string    `gorm:"size:128;index:idx_node_metric_ts,priority:1" json:"node_id"`
	CPUPercent      float64   `json:"cpu_percent"`
	Load1           float64   `json:"load1"`
	Load5           float64   `json:"load5"`
	Load15          float64   `json:"load15"`
	MemTotalBytes   uint64    `json:"mem_total_bytes"`
	MemUsedBytes    uint64    `json:"mem_used_bytes"`
	MemPercent      float64   `json:"mem_percent"`
	SwapPercent     float64   `json:"swap_percent"`
	MaxDiskPercent  float64   `json:"max_disk_percent"`
	MaxInodePercent float64   `json:"max_inode_percent"`
	DisksJSON       string    `gorm:"type:text" json:"disks_json"`
	NetRxBps        float64   `json:"net_rx_bps"`
	NetTxBps        float64   `json:"net_tx_bps"`
	FDAllocated     uint64    `gorm:"column:fd_allocated" json:"fd_allocated"`
	FDMax           uint64    `gorm:"column:fd_max" json:"fd_max"`
	TCPEstablished  int32     `gorm:"column:tcp_established" json:"tcp_established"`
	TCPTimeWait     int32     `gorm:"column:tcp_time_wait" json:"tcp_time_wait"`
	TCPCloseWait    int32     `gorm:"column:tcp_close_wait" json:"tcp_close_wait"`
	ZombieCount     int32     `json:"zombie_count"`
	OOMKillDelta    uint64    `gorm:"column:oom_kill_delta" json:"oom_kill_delta"`
	UptimeSec       uint64    `json:"uptime_sec"`
	CreatedAt       time.Time `gorm:"index:idx_node_metric_ts,priority:2" json:"created_at"`
}

// Service stores service monitoring & self-healing specifications.
type Service struct {
	ID                uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	Name              string    `gorm:"size:128;uniqueIndex:idx_svc_name_env,priority:1" json:"name"`
	Env               string    `gorm:"size:32;uniqueIndex:idx_svc_name_env,priority:2" json:"env"`
	Owner             string    `gorm:"size:64" json:"owner"`
	Cwd               string    `gorm:"size:255" json:"cwd"`
	CheckType         string    `gorm:"size:32;default:process" json:"check_type"`
	CmdlinePattern    string    `gorm:"size:255" json:"cmdline_pattern"`
	ProcNum           int32     `gorm:"default:1" json:"proc_num"`
	SystemdUnit       string    `gorm:"size:128" json:"systemd_unit"`
	DockerContainer   string    `gorm:"size:128" json:"docker_container"`
	CheckScript       string    `gorm:"type:text" json:"check_script"`
	CheckPort         bool      `json:"check_port"`
	Port              int32     `json:"port"`
	CheckHTTP         bool      `json:"check_http"`
	HTTPURL           string    `gorm:"size:512" json:"http_url"`
	HTTPMethod        string    `gorm:"size:16" json:"http_method"`
	HTTPBody          string    `gorm:"type:text" json:"http_body"`
	HTTPJSONPath      string    `gorm:"size:128" json:"http_json_path"`
	HTTPExpect        string    `gorm:"size:255" json:"http_expect"`
	HTTPTimeoutSec    int32     `gorm:"default:5" json:"http_timeout_sec"`
	CheckLog          bool      `json:"check_log"`
	LogPath           string    `gorm:"size:512" json:"log_path"`
	LogKeywords       string    `gorm:"size:512" json:"log_keywords"`
	LogCleanMaxFiles  int32     `json:"log_clean_max_files"`
	LogCleanMaxSizeMB int32     `gorm:"column:log_clean_max_size_mb" json:"log_clean_max_size_mb"`
	HealCmd           string    `gorm:"type:text" json:"heal_cmd"`
	RestartLimit      int32     `gorm:"default:3" json:"restart_limit"`
	CheckIntervalSec  int32     `gorm:"default:10" json:"check_interval_sec"`
	CooldownSec       int32     `gorm:"default:5" json:"cooldown_sec"`
	MailTo            string    `gorm:"size:255" json:"mail_to"`
	Enabled           *bool     `gorm:"column:enabled;not null;default:true" json:"enabled"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}

// BoolPtr returns a pointer to the provided bool value.
func BoolPtr(v bool) *bool {
	return &v
}

// IsEnabled reports whether monitoring and self-healing are enabled for this service (default true).
func (s Service) IsEnabled() bool {
	return s.Enabled == nil || *s.Enabled
}

// ToProto converts a DB Service into its protobuf ServiceSpec representation.
func (s Service) ToProto() *talospb.ServiceSpec {
	return &talospb.ServiceSpec{
		Id:                s.ID,
		Name:              s.Name,
		Env:               s.Env,
		Owner:             s.Owner,
		Cwd:               s.Cwd,
		CheckType:         s.CheckType,
		CmdlinePattern:    s.CmdlinePattern,
		ProcNum:           s.ProcNum,
		SystemdUnit:       s.SystemdUnit,
		DockerContainer:   s.DockerContainer,
		CheckScript:       s.CheckScript,
		CheckPort:         s.CheckPort,
		Port:              s.Port,
		CheckHttp:         s.CheckHTTP,
		HttpUrl:           s.HTTPURL,
		HttpMethod:        s.HTTPMethod,
		HttpBody:          s.HTTPBody,
		HttpJsonPath:      s.HTTPJSONPath,
		HttpExpect:        s.HTTPExpect,
		HttpTimeoutSec:    s.HTTPTimeoutSec,
		CheckLog:          s.CheckLog,
		LogPath:           s.LogPath,
		LogKeywords:       s.LogKeywords,
		LogCleanMaxFiles:  s.LogCleanMaxFiles,
		LogCleanMaxSizeMb: s.LogCleanMaxSizeMB,
		HealCmd:           s.HealCmd,
		RestartLimit:      s.RestartLimit,
		CheckIntervalSec:  s.CheckIntervalSec,
		CooldownSec:       s.CooldownSec,
		MailTo:            s.MailTo,
	}
}

// ServiceBinding maps services to target node IDs (or primary IPs).
type ServiceBinding struct {
	ID        uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	ServiceID uint64    `gorm:"uniqueIndex:idx_bind_svc_node,priority:1" json:"service_id"`
	NodeID    string    `gorm:"size:128;uniqueIndex:idx_bind_svc_node,priority:2;index" json:"node_id"`
	CreatedAt time.Time `json:"created_at"`
}

// HealEvent stores self-healing alerts, crash snapshots, recovery durations, and AI diagnoses.
type HealEvent struct {
	ID                  uint64     `gorm:"primaryKey;autoIncrement" json:"id"`
	EventID             string     `gorm:"size:64;uniqueIndex" json:"event_id"`
	NodeID              string     `gorm:"size:128;index" json:"node_id"`
	ServiceID           uint64     `gorm:"index" json:"service_id"`
	ServiceName         string     `gorm:"size:128;index" json:"service_name"`
	Env                 string     `gorm:"size:32" json:"env"`
	EventType           string     `gorm:"size:32;index" json:"event_type"`
	Reason              string     `gorm:"type:text" json:"reason"`
	RestartCount        int32      `json:"restart_count"`
	RestartLimit        int32      `json:"restart_limit"`
	DownAt              time.Time  `json:"down_at"`
	RecoveredAt         *time.Time `json:"recovered_at,omitempty"`
	DurationMs          int64      `json:"duration_ms"`
	LogSnapshot         string     `gorm:"type:text" json:"log_snapshot"`
	MetricsSnapshotJSON string     `gorm:"type:text" json:"metrics_snapshot_json"`
	LastCmdOutput       string     `gorm:"type:text" json:"last_cmd_output"`
	AIDiagnosis         string     `gorm:"column:ai_diagnosis;type:text" json:"ai_diagnosis"`
	CreatedAt           time.Time  `gorm:"index" json:"created_at"`
}

// TaskExecution records remote command executions across API, MCP, and AI calls.
type TaskExecution struct {
	ID         uint64     `gorm:"primaryKey;autoIncrement" json:"id"`
	TaskID     string     `gorm:"size:64;uniqueIndex" json:"task_id"`
	NodeID     string     `gorm:"size:128;index" json:"node_id"`
	Source     string     `gorm:"size:32;index" json:"source"` // api / mcp / ai
	Caller     string     `gorm:"size:128" json:"caller"`
	Command    string     `gorm:"type:text" json:"command"`
	WorkDir    string     `gorm:"size:255" json:"work_dir"`
	RunAsUser  string     `gorm:"size:64" json:"run_as_user"`
	Status     string     `gorm:"size:32;index" json:"status"` // pending / running / finished / failed / cancelled / rejected
	ExitCode   int32      `json:"exit_code"`
	Output     string     `gorm:"type:mediumtext" json:"output"`
	Truncated  bool       `json:"truncated"`
	DurationMs int64      `json:"duration_ms"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	CreatedAt  time.Time  `gorm:"index" json:"created_at"`
}

// AuditLog records security-sensitive actions, remote commands, and AI tool invocations.
type AuditLog struct {
	ID        uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	Source    string    `gorm:"size:32;index" json:"source"`
	Actor     string    `gorm:"size:128" json:"actor"`
	Action    string    `gorm:"size:64;index" json:"action"`
	Target    string    `gorm:"size:255" json:"target"`
	Detail    string    `gorm:"type:text" json:"detail"`
	Allowed   bool      `gorm:"index" json:"allowed"`
	Reason    string    `gorm:"type:text" json:"reason"`
	CreatedAt time.Time `gorm:"index" json:"created_at"`
}

// TaskChunkEvent represents one real-time streamed line or lifecycle update for a task.
type TaskChunkEvent struct {
	TaskID      string `json:"task_id"`
	ServiceName string `json:"service_name,omitempty"`
	Stage       string `json:"stage"`
	Chunk       string `json:"chunk,omitempty"`
	ExitCode    int32  `json:"exit_code,omitempty"`
	DurationMs  int64  `json:"duration_ms,omitempty"`
	TimestampMs int64  `json:"timestamp_ms"`
}

// GlobalEvent represents cluster-wide real-time operational events pushed over SSE.
type GlobalEvent struct {
	Type        string `json:"type"`
	NodeID      string `json:"node_id,omitempty"`
	Title       string `json:"title"`
	Detail      string `json:"detail,omitempty"`
	Severity    string `json:"severity"`
	TimestampMs int64  `json:"timestamp_ms"`
	Data        any    `json:"data,omitempty"`
}
