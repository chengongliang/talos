package ai

import (
	"Talos/conf"
	talospb "Talos/internal/proto"
	"Talos/internal/server/store"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Backend decouples AI tools from SessionHub to prevent package import cycles.
type Backend interface {
	IsNodeOnline(nodeID string) bool
	DispatchTask(ctx context.Context, nodeID, command, workDir, runAsUser string, timeoutSec int32, source, caller string, readOnlyCheck bool) (*store.TaskExecution, error)
	WaitTaskCompletion(ctx context.Context, taskID string) (*store.TaskExecution, error)
	SendControl(ctx context.Context, nodeID string, cmd *talospb.ControlAgentCommand, actor, source string) error
	RequestLogRead(ctx context.Context, nodeID string, req *talospb.LogReadRequest) (*talospb.LogReadResponse, error)
	SyncNodeServices(ctx context.Context, targetKey string)
}

// ToolDefinition describes a structured AI/MCP tool and its execution handler.
type ToolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
	Handler     func(ctx context.Context, source, caller string, rawArgs json.RawMessage) (any, error)
}

// Toolset exposes governed infrastructure inspection and control tools for MCP and LLM function calling.
type Toolset struct {
	cfg     *conf.ServerConf
	repo    *store.Repo
	backend Backend
	tools   map[string]ToolDefinition
	ordered []ToolDefinition
}

// NewToolset builds and registers all AI-callable infrastructure tools.
func NewToolset(cfg *conf.ServerConf, repo *store.Repo, backend Backend) *Toolset {
	ts := &Toolset{
		cfg:     cfg,
		repo:    repo,
		backend: backend,
		tools:   make(map[string]ToolDefinition),
	}
	ts.registerAll()
	return ts
}

func (t *Toolset) register(def ToolDefinition) {
	t.tools[def.Name] = def
	t.ordered = append(t.ordered, def)
}

// Definitions returns all registered tools in deterministic order.
func (t *Toolset) Definitions() []ToolDefinition {
	out := make([]ToolDefinition, len(t.ordered))
	copy(out, t.ordered)
	return out
}

// OpenAITools formats the toolset for OpenAI-compatible Chat Completions `tools` payload.
func (t *Toolset) OpenAITools() []map[string]any {
	out := make([]map[string]any, 0, len(t.ordered))
	for _, def := range t.ordered {
		out = append(out, map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        def.Name,
				"description": def.Description,
				"parameters":  def.InputSchema,
			},
		})
	}
	return out
}

// Execute invokes a named tool with JSON arguments and records audit trails when mutating or remote-executing.
func (t *Toolset) Execute(ctx context.Context, source, caller, name string, rawArgs json.RawMessage) (result any, err error) {
	ctx, id := withRequest(ctx)
	def, ok := t.tools[name]
	target := "unknown"
	if ok {
		target = name
	}
	defer func() { recordOutcome(ctx, t.repo, source, caller, "ai_tool", target, id, err == nil) }()
	if !ok {
		return nil, fmt.Errorf("unknown tool %q", name)
	}
	if len(rawArgs) == 0 {
		rawArgs = json.RawMessage(`{}`)
	}
	return def.Handler(ctx, source, caller, rawArgs)
}

func (t *Toolset) registerAll() {
	t.register(ToolDefinition{
		Name:        "list_nodes",
		Description: "List managed asset nodes with online status, host OS/IP, labels, and latest CPU/memory/disk/load metrics.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"online_only": map[string]any{"type": "boolean", "description": "Filter to only online nodes."},
				"keyword":     map[string]any{"type": "string", "description": "Filter by node ID, hostname, IP, or label."},
				"page":        map[string]any{"type": "integer", "description": "Page number (default 1)."},
				"page_size":   map[string]any{"type": "integer", "description": "Page size (default 50)."},
			},
		},
		Handler: t.handleListNodes,
	})

	t.register(ToolDefinition{
		Name:        "get_node_detail",
		Description: "Get full hardware inventory, listening ports, labels, latest telemetry, and recent metric history for a single node.",
		InputSchema: map[string]any{
			"type":     "object",
			"required": []string{"node_id"},
			"properties": map[string]any{
				"node_id":       map[string]any{"type": "string", "description": "Target node ID."},
				"metrics_limit": map[string]any{"type": "integer", "description": "Number of recent metric points to return (default 10)."},
			},
		},
		Handler: t.handleGetNodeDetail,
	})

	t.register(ToolDefinition{
		Name:        "list_services",
		Description: "List supervised service self-healing rules and their bound target nodes.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"keyword":   map[string]any{"type": "string", "description": "Optional service name/env/owner keyword."},
				"enabled":   map[string]any{"type": "boolean", "description": "Optional filter by monitoring enabled state."},
				"page":      map[string]any{"type": "integer"},
				"page_size": map[string]any{"type": "integer"},
			},
		},
		Handler: t.handleListServices,
	})

	t.register(ToolDefinition{
		Name:        "get_heal_events",
		Description: "Query recent service failure and self-healing events including crash log snapshots, metrics snapshots, and AI diagnoses.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"node_id":      map[string]any{"type": "string"},
				"service_name": map[string]any{"type": "string"},
				"limit":        map[string]any{"type": "integer", "description": "Max events to return (default 20)."},
			},
		},
		Handler: t.handleGetHealEvents,
	})

	t.register(ToolDefinition{
		Name:        "read_remote_log",
		Description: "Safely read the tail lines of a log file on an online node, optionally filtering by keyword.",
		InputSchema: map[string]any{
			"type":     "object",
			"required": []string{"node_id", "file_path"},
			"properties": map[string]any{
				"node_id":    map[string]any{"type": "string"},
				"file_path":  map[string]any{"type": "string", "description": "Absolute path to log file."},
				"tail_lines": map[string]any{"type": "integer", "description": "Lines from end (default 100)."},
				"keyword":    map[string]any{"type": "string", "description": "Optional substring filter."},
			},
		},
		Handler: t.handleReadRemoteLog,
	})

	t.register(ToolDefinition{
		Name:        "execute_remote_command",
		Description: "Execute a shell command on an online node and return exit code and output. Governed by CommandGuard and AI read_only_mode.",
		InputSchema: map[string]any{
			"type":     "object",
			"required": []string{"node_id", "command"},
			"properties": map[string]any{
				"node_id":     map[string]any{"type": "string"},
				"command":     map[string]any{"type": "string"},
				"work_dir":    map[string]any{"type": "string"},
				"timeout_sec": map[string]any{"type": "integer", "description": "Execution timeout in seconds (default 30)."},
			},
		},
		Handler: t.handleExecuteRemoteCommand,
	})

	t.register(ToolDefinition{
		Name:        "control_node_or_service",
		Description: "Toggle node maintenance mode, trigger immediate health check, or restart a supervised service (blocked when ai.read_only_mode=true).",
		InputSchema: map[string]any{
			"type":     "object",
			"required": []string{"node_id", "action"},
			"properties": map[string]any{
				"node_id":       map[string]any{"type": "string"},
				"action":        map[string]any{"type": "string", "enum": []string{"set_maintain", "trigger_check", "restart_service"}},
				"maintain_mode": map[string]any{"type": "boolean"},
				"service_name":  map[string]any{"type": "string"},
			},
		},
		Handler: t.handleControl,
	})
}

func (t *Toolset) handleListNodes(ctx context.Context, _, _ string, rawArgs json.RawMessage) (any, error) {
	var args struct {
		OnlineOnly bool   `json:"online_only"`
		Keyword    string `json:"keyword"`
		Page       int    `json:"page"`
		PageSize   int    `json:"page_size"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if args.PageSize <= 0 {
		args.PageSize = 50
	}
	nodes, total, err := t.repo.ListNodes(ctx, store.NodeFilter{
		OnlineOnly: args.OnlineOnly,
		Keyword:    args.Keyword,
		Page:       args.Page,
		PageSize:   args.PageSize,
	})
	if err != nil {
		return nil, err
	}
	type nodeSummary struct {
		ID                  string         `json:"id"`
		Hostname            string         `json:"hostname"`
		PrimaryIP           string         `json:"primary_ip"`
		Platform            string         `json:"platform"`
		CPUCores            int32          `json:"cpu_cores"`
		MemTotalBytes       uint64         `json:"mem_total_bytes"`
		Online              bool           `json:"online"`
		MaintainMode        bool           `json:"maintain_mode"`
		MetricsAlertEnabled bool           `json:"metrics_alert_enabled"`
		LastSeenAt          time.Time      `json:"last_seen_at"`
		Labels              map[string]any `json:"labels,omitempty"`
		LatestMetrics       map[string]any `json:"latest_metrics,omitempty"`
	}
	items := make([]nodeSummary, 0, len(nodes))
	for _, n := range nodes {
		var lbls, met map[string]any
		_ = json.Unmarshal([]byte(n.LabelsJSON), &lbls)
		_ = json.Unmarshal([]byte(n.LastMetricsJSON), &met)
		items = append(items, nodeSummary{
			ID:                  n.ID,
			Hostname:            n.Hostname,
			PrimaryIP:           n.PrimaryIP,
			Platform:            n.Platform,
			CPUCores:            n.CPUCores,
			MemTotalBytes:       n.MemTotalBytes,
			Online:              n.Online && t.backend.IsNodeOnline(n.ID),
			MaintainMode:        n.MaintainMode,
			MetricsAlertEnabled: n.IsMetricsAlertEnabled(),
			LastSeenAt:          n.LastSeenAt,
			Labels:              lbls,
			LatestMetrics:       met,
		})
	}
	return map[string]any{
		"total": total,
		"nodes": items,
	}, nil
}

func (t *Toolset) handleGetNodeDetail(ctx context.Context, _, _ string, rawArgs json.RawMessage) (any, error) {
	var args struct {
		NodeID       string `json:"node_id"`
		MetricsLimit int    `json:"metrics_limit"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.NodeID) == "" {
		return nil, fmt.Errorf("node_id is required")
	}
	node, err := t.repo.GetNode(ctx, args.NodeID)
	if err != nil {
		return nil, err
	}
	limit := args.MetricsLimit
	if limit <= 0 {
		limit = 10
	}
	history, err := t.repo.ListNodeMetrics(ctx, args.NodeID, time.Time{}, limit)
	if err != nil {
		return nil, err
	}
	var ports, disks, labels, latest any
	_ = json.Unmarshal([]byte(node.ListeningPortsJSON), &ports)
	_ = json.Unmarshal([]byte(node.DisksJSON), &disks)
	_ = json.Unmarshal([]byte(node.LabelsJSON), &labels)
	_ = json.Unmarshal([]byte(node.LastMetricsJSON), &latest)

	return map[string]any{
		"node": map[string]any{
			"id":                    node.ID,
			"hostname":              node.Hostname,
			"primary_ip":            node.PrimaryIP,
			"os":                    node.OS,
			"platform":              node.Platform,
			"arch":                  node.Arch,
			"kernel_version":        node.KernelVersion,
			"cpu_model":             node.CPUModel,
			"cpu_cores":             node.CPUCores,
			"mem_total_bytes":       node.MemTotalBytes,
			"online":                node.Online && t.backend.IsNodeOnline(node.ID),
			"maintain_mode":         node.MaintainMode,
			"metrics_alert_enabled": node.IsMetricsAlertEnabled(),
			"agent_version":         node.AgentVersion,
			"last_seen_at":          node.LastSeenAt,
			"labels":                labels,
			"disks":                 disks,
			"listening_ports":       ports,
			"latest_metrics":        latest,
		},
		"recent_metrics": history,
	}, nil
}

func (t *Toolset) handleListServices(ctx context.Context, _, _ string, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Keyword  string `json:"keyword"`
		Enabled  *bool  `json:"enabled"`
		Page     int    `json:"page"`
		PageSize int    `json:"page_size"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	svcs, total, err := t.repo.ListServices(ctx, args.Page, args.PageSize, "", args.Keyword, args.Enabled)
	if err != nil {
		return nil, err
	}
	type svcWithBindings struct {
		Service store.Service `json:"service"`
		Nodes   []string      `json:"bound_nodes"`
	}
	out := make([]svcWithBindings, 0, len(svcs))
	for _, s := range svcs {
		nodes, _ := t.repo.GetServiceBindings(ctx, s.ID)
		out = append(out, svcWithBindings{Service: s, Nodes: nodes})
	}
	return map[string]any{
		"total":    total,
		"services": out,
	}, nil
}

func (t *Toolset) handleGetHealEvents(ctx context.Context, _, _ string, rawArgs json.RawMessage) (any, error) {
	var args struct {
		NodeID      string `json:"node_id"`
		ServiceName string `json:"service_name"`
		Limit       int    `json:"limit"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if args.Limit <= 0 {
		args.Limit = 20
	}
	events, total, err := t.repo.ListHealEvents(ctx, args.NodeID, args.ServiceName, 1, args.Limit)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"total":  total,
		"events": events,
	}, nil
}

func (t *Toolset) handleReadRemoteLog(ctx context.Context, source, caller string, rawArgs json.RawMessage) (any, error) {
	var args struct {
		NodeID    string `json:"node_id"`
		FilePath  string `json:"file_path"`
		TailLines int32  `json:"tail_lines"`
		Keyword   string `json:"keyword"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if args.NodeID == "" || args.FilePath == "" {
		return nil, fmt.Errorf("node_id and file_path are required")
	}
	if args.TailLines <= 0 {
		args.TailLines = 100
	}
	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	resp, err := t.backend.RequestLogRead(reqCtx, args.NodeID, &talospb.LogReadRequest{
		FilePath:  args.FilePath,
		TailLines: args.TailLines,
		Keyword:   args.Keyword,
	})
	_ = t.repo.CreateAuditLog(ctx, &store.AuditLog{
		Source:  source,
		Actor:   caller,
		Action:  "read_remote_log",
		Target:  args.NodeID + ":" + args.FilePath,
		Detail:  fmt.Sprintf("tail=%d", args.TailLines),
		Allowed: err == nil && resp.GetError() == "",
		Reason: func() string {
			if err != nil {
				return err.Error()
			}
			return resp.GetError()
		}(),
	})
	if err != nil {
		return nil, err
	}
	if resp.GetError() != "" {
		return nil, fmt.Errorf("%s", resp.GetError())
	}
	return map[string]any{
		"node_id":   args.NodeID,
		"file_path": resp.GetFilePath(),
		"lines":     resp.GetLines(),
		"truncated": resp.GetTruncated(),
	}, nil
}

func (t *Toolset) handleExecuteRemoteCommand(ctx context.Context, source, caller string, rawArgs json.RawMessage) (any, error) {
	var args struct {
		NodeID     string `json:"node_id"`
		Command    string `json:"command"`
		WorkDir    string `json:"work_dir"`
		TimeoutSec int32  `json:"timeout_sec"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if args.NodeID == "" || args.Command == "" {
		return nil, fmt.Errorf("node_id and command are required")
	}
	if args.TimeoutSec <= 0 {
		args.TimeoutSec = 30
	}

	taskRec, err := t.backend.DispatchTask(
		ctx,
		args.NodeID,
		args.Command,
		args.WorkDir,
		"",
		args.TimeoutSec,
		source,
		caller,
		t.cfg.AI.ReadOnlyMode,
	)
	if err != nil {
		return nil, err
	}

	waitCtx, cancel := context.WithTimeout(ctx, time.Duration(args.TimeoutSec+5)*time.Second)
	defer cancel()
	doneRec, err := t.backend.WaitTaskCompletion(waitCtx, taskRec.TaskID)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"task_id":     doneRec.TaskID,
		"node_id":     doneRec.NodeID,
		"status":      doneRec.Status,
		"exit_code":   doneRec.ExitCode,
		"duration_ms": doneRec.DurationMs,
		"truncated":   doneRec.Truncated,
		"output":      doneRec.Output,
	}, nil
}

func (t *Toolset) handleControl(ctx context.Context, source, caller string, rawArgs json.RawMessage) (any, error) {
	var args struct {
		NodeID       string `json:"node_id"`
		Action       string `json:"action"`
		MaintainMode bool   `json:"maintain_mode"`
		ServiceName  string `json:"service_name"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if args.NodeID == "" || args.Action == "" {
		return nil, fmt.Errorf("node_id and action are required")
	}
	if t.cfg.AI.ReadOnlyMode {
		errMsg := "control_node_or_service is blocked because ai.read_only_mode=true"
		_ = t.repo.CreateAuditLog(ctx, &store.AuditLog{
			Source:  source,
			Actor:   caller,
			Action:  "control_agent:" + args.Action,
			Target:  args.NodeID,
			Detail:  "read_only_mode",
			Allowed: false,
			Reason:  errMsg,
		})
		return nil, fmt.Errorf("%s", errMsg)
	}

	cmd := &talospb.ControlAgentCommand{}
	switch args.Action {
	case "set_maintain":
		cmd.HasMaintainMode = true
		cmd.MaintainMode = args.MaintainMode
	case "trigger_check":
		cmd.TriggerImmediateCheck = true
	case "restart_service":
		if args.ServiceName == "" {
			return nil, fmt.Errorf("service_name is required for restart_service")
		}
		cmd.RestartServiceName = args.ServiceName
	default:
		return nil, fmt.Errorf("unsupported control action %q", args.Action)
	}

	if err := t.backend.SendControl(ctx, args.NodeID, cmd, caller, source); err != nil {
		return nil, err
	}
	return map[string]any{
		"node_id": args.NodeID,
		"action":  args.Action,
		"status":  "dispatched",
	}, nil
}
