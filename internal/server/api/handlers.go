package api

import (
	talospb "Talos/internal/proto"
	"Talos/internal/server/ai"
	"Talos/internal/server/store"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func writeJSON(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func queryInt(r *http.Request, key string, def int) int {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return v
}

func callerFromReq(r *http.Request) string {
	c := strings.TrimSpace(r.Header.Get("X-Caller"))
	if c == "" {
		c = r.RemoteAddr
	}
	return c
}

type nodeResponse struct {
	ID                  string         `json:"id"`
	Hostname            string         `json:"hostname"`
	PrimaryIP           string         `json:"primary_ip"`
	AllIPs              []string       `json:"all_ips,omitempty"`
	OS                  string         `json:"os"`
	Platform            string         `json:"platform"`
	Arch                string         `json:"arch"`
	KernelVersion       string         `json:"kernel_version"`
	CPUModel            string         `json:"cpu_model"`
	CPUCores            int32          `json:"cpu_cores"`
	MemTotalBytes       uint64         `json:"mem_total_bytes"`
	Disks               any            `json:"disks,omitempty"`
	ListeningPorts      any            `json:"listening_ports,omitempty"`
	Labels              map[string]any `json:"labels,omitempty"`
	AgentVersion        string         `json:"agent_version"`
	Online              bool           `json:"online"`
	MaintainMode        bool           `json:"maintain_mode"`
	MetricsAlertEnabled bool           `json:"metrics_alert_enabled"`
	LastSeenAt          time.Time      `json:"last_seen_at"`
	LatestMetrics       any            `json:"latest_metrics,omitempty"`
}

func (h *Handler) toNodeResponse(n store.Node, detailed bool) nodeResponse {
	var labels, latest map[string]any
	_ = json.Unmarshal([]byte(n.LabelsJSON), &labels)
	_ = json.Unmarshal([]byte(n.LastMetricsJSON), &latest)

	resp := nodeResponse{
		ID:                  n.ID,
		Hostname:            n.Hostname,
		PrimaryIP:           n.PrimaryIP,
		OS:                  n.OS,
		Platform:            n.Platform,
		Arch:                n.Arch,
		KernelVersion:       n.KernelVersion,
		CPUModel:            n.CPUModel,
		CPUCores:            n.CPUCores,
		MemTotalBytes:       n.MemTotalBytes,
		Labels:              labels,
		AgentVersion:        n.AgentVersion,
		Online:              n.Online && h.hub.IsNodeOnline(n.ID),
		MaintainMode:        n.MaintainMode,
		MetricsAlertEnabled: n.IsMetricsAlertEnabled(),
		LastSeenAt:          n.LastSeenAt,
		LatestMetrics:       latest,
	}
	if detailed {
		var allIPs []string
		var disks, ports any
		_ = json.Unmarshal([]byte(n.AllIPsJSON), &allIPs)
		_ = json.Unmarshal([]byte(n.DisksJSON), &disks)
		_ = json.Unmarshal([]byte(n.ListeningPortsJSON), &ports)
		resp.AllIPs = allIPs
		resp.Disks = disks
		resp.ListeningPorts = ports
	}
	return resp
}

func (h *Handler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) handleListNodes(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	onlineOnly := q.Get("online_only") == "true" || q.Get("online_only") == "1"
	nodes, total, err := h.repo.ListNodes(r.Context(), store.NodeFilter{
		OnlineOnly: onlineOnly,
		Keyword:    q.Get("keyword"),
		LabelKey:   q.Get("label_key"),
		LabelValue: q.Get("label_value"),
		Page:       queryInt(r, "page", 1),
		PageSize:   queryInt(r, "page_size", 50),
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	items := make([]nodeResponse, 0, len(nodes))
	for _, n := range nodes {
		items = append(items, h.toNodeResponse(n, false))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total": total,
		"nodes": items,
	})
}

func (h *Handler) handleGetNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	node, err := h.repo.GetNode(r.Context(), id)
	if err != nil {
		if store.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "node not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, h.toNodeResponse(*node, true))
}

func (h *Handler) handleGetNodeMetrics(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	minutes := queryInt(r, "minutes", 60)
	limit := queryInt(r, "limit", 200)
	var since time.Time
	if minutes > 0 {
		since = time.Now().Add(-time.Duration(minutes) * time.Minute)
	}
	metrics, err := h.repo.ListNodeMetrics(r.Context(), id, since, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"node_id": id,
		"metrics": metrics,
	})
}

func (h *Handler) handleControlNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		MaintainMode          *bool  `json:"maintain_mode"`
		CollectIntervalSec    int32  `json:"collect_interval_sec"`
		TriggerImmediateCheck bool   `json:"trigger_immediate_check"`
		RestartServiceName    string `json:"restart_service_name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	cmd := &talospb.ControlAgentCommand{
		CollectIntervalSec:    req.CollectIntervalSec,
		TriggerImmediateCheck: req.TriggerImmediateCheck,
		RestartServiceName:    req.RestartServiceName,
	}
	if req.MaintainMode != nil {
		cmd.HasMaintainMode = true
		cmd.MaintainMode = *req.MaintainMode
	}

	if err := h.hub.SendControl(r.Context(), id, cmd, callerFromReq(r), "api"); err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "dispatched"})
}

func (h *Handler) handleSetNodeMetricsAlert(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		Enabled *bool `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Enabled == nil {
		writeError(w, http.StatusBadRequest, "enabled (boolean) is required")
		return
	}
	node, err := h.hub.SetNodeMetricsAlertEnabled(r.Context(), id, *req.Enabled, callerFromReq(r), "api")
	if err != nil {
		if store.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "node not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, h.toNodeResponse(*node, false))
}

func (h *Handler) handleReadNodeLog(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		FilePath  string `json:"file_path"`
		TailLines int32  `json:"tail_lines"`
		Keyword   string `json:"keyword"`
		MaxBytes  int32  `json:"max_bytes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.FilePath) == "" {
		writeError(w, http.StatusBadRequest, "file_path is required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	resp, err := h.hub.RequestLogRead(ctx, id, &talospb.LogReadRequest{
		FilePath:  req.FilePath,
		TailLines: req.TailLines,
		Keyword:   req.Keyword,
		MaxBytes:  req.MaxBytes,
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	if resp.GetError() != "" {
		writeError(w, http.StatusBadRequest, resp.GetError())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"node_id":   id,
		"file_path": resp.GetFilePath(),
		"lines":     resp.GetLines(),
		"truncated": resp.GetTruncated(),
	})
}

func (h *Handler) handleSyncNodeFile(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		TargetPath     string `json:"target_path"`
		Content        string `json:"content"`
		ContentBase64  string `json:"content_base64"`
		FileMode       uint32 `json:"file_mode"`
		SHA256         string `json:"sha256"`
		BackupExisting bool   `json:"backup_existing"`
		PostCmd        string `json:"post_cmd"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.TargetPath) == "" {
		writeError(w, http.StatusBadRequest, "target_path is required")
		return
	}

	var data []byte
	if req.ContentBase64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(req.ContentBase64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid content_base64: "+err.Error())
			return
		}
		data = decoded
	} else {
		data = []byte(req.Content)
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	resp, err := h.hub.RequestFileSync(ctx, id, &talospb.FileSyncCommand{
		TargetPath:     req.TargetPath,
		Content:        data,
		FileMode:       req.FileMode,
		Sha256:         req.SHA256,
		BackupExisting: req.BackupExisting,
		PostCmd:        req.PostCmd,
	}, callerFromReq(r), "api")
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	if !resp.GetSuccess() {
		writeError(w, http.StatusBadRequest, resp.GetError())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"node_id":     id,
		"target_path": resp.GetTargetPath(),
		"backup_path": resp.GetBackupPath(),
		"sha256":      resp.GetSha256(),
		"success":     true,
	})
}

func parseOptionalBoolQuery(raw string) (*bool, error) {
	trimmed := strings.TrimSpace(strings.ToLower(raw))
	if trimmed == "" {
		return nil, nil
	}
	switch trimmed {
	case "true", "1":
		return store.BoolPtr(true), nil
	case "false", "0":
		return store.BoolPtr(false), nil
	default:
		return nil, fmt.Errorf("invalid enabled parameter %q: expected true, false, 1, or 0", raw)
	}
}

func (h *Handler) handleListServices(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	enabledFilter, err := parseOptionalBoolQuery(q.Get("enabled"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	list, total, err := h.repo.ListServices(
		r.Context(),
		queryInt(r, "page", 1),
		queryInt(r, "page_size", 50),
		q.Get("search_field"),
		q.Get("keyword"),
		enabledFilter,
	)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total":    total,
		"services": list,
	})
}

func (h *Handler) handleCreateService(w http.ResponseWriter, r *http.Request) {
	var svc store.Service
	if err := json.NewDecoder(r.Body).Decode(&svc); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if strings.TrimSpace(svc.Name) == "" {
		writeError(w, http.StatusBadRequest, "service name is required")
		return
	}
	svc.ID = 0
	if err := h.repo.SaveService(r.Context(), &svc); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, svc)
}

func (h *Handler) handleUpdateService(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || id == 0 {
		writeError(w, http.StatusBadRequest, "invalid service id")
		return
	}
	prev, err := h.repo.GetService(r.Context(), id)
	if err != nil {
		if store.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "service not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	var svc store.Service
	if err := json.NewDecoder(r.Body).Decode(&svc); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if strings.TrimSpace(svc.Name) == "" {
		writeError(w, http.StatusBadRequest, "service name is required")
		return
	}
	svc.ID = id
	if err := h.repo.SaveService(r.Context(), &svc); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	nodeIDs, _ := h.repo.GetServiceBindings(r.Context(), id)
	if !svc.IsEnabled() || prev.Name != svc.Name {
		h.hub.ClearServiceHealState(nodeIDs, prev.Name, svc.Name)
	}
	for _, nid := range nodeIDs {
		h.hub.SyncNodeServices(r.Context(), nid)
	}
	if prev.IsEnabled() != svc.IsEnabled() {
		h.recordServiceMonitorToggled(r.Context(), &svc, nodeIDs, callerFromReq(r))
	}
	writeJSON(w, http.StatusOK, svc)
}

func (h *Handler) handleSetServiceEnabled(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || id == 0 {
		writeError(w, http.StatusBadRequest, "invalid service id")
		return
	}
	var req struct {
		Enabled *bool `json:"enabled"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Enabled == nil {
		writeError(w, http.StatusBadRequest, "enabled (boolean) is required")
		return
	}

	svc, err := h.repo.SetServiceEnabled(r.Context(), id, *req.Enabled)
	if err != nil {
		if store.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "service not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	nodeIDs, _ := h.repo.GetServiceBindings(r.Context(), id)
	if !*req.Enabled {
		h.hub.ClearServiceHealState(nodeIDs, svc.Name)
	}
	for _, nid := range nodeIDs {
		h.hub.SyncNodeServices(r.Context(), nid)
	}
	h.recordServiceMonitorToggled(r.Context(), svc, nodeIDs, callerFromReq(r))
	writeJSON(w, http.StatusOK, svc)
}

func (h *Handler) recordServiceMonitorToggled(ctx context.Context, svc *store.Service, nodeIDs []string, actor string) {
	if svc == nil {
		return
	}
	enabled := svc.IsEnabled()
	detail, _ := json.Marshal(map[string]any{
		"service_id": svc.ID,
		"enabled":    enabled,
		"node_ids":   nodeIDs,
	})
	_ = h.repo.CreateAuditLog(ctx, &store.AuditLog{
		Source:  "api",
		Actor:   actor,
		Action:  "toggle_service_monitor",
		Target:  svc.Name,
		Detail:  string(detail),
		Allowed: true,
	})
	stateLabel := "started"
	if !enabled {
		stateLabel = "stopped"
	}
	h.hub.PublishGlobalEvent(store.GlobalEvent{
		Type:        "service.monitor_toggled",
		Title:       fmt.Sprintf("Service %s monitoring %s", svc.Name, stateLabel),
		Detail:      fmt.Sprintf("service_id=%d env=%s enabled=%t synced_nodes=%d", svc.ID, svc.Env, enabled, len(nodeIDs)),
		Severity:    "info",
		TimestampMs: time.Now().UnixMilli(),
		Data: map[string]any{
			"service_id":   svc.ID,
			"service_name": svc.Name,
			"env":          svc.Env,
			"enabled":      enabled,
			"node_ids":     nodeIDs,
		},
	})
}

func (h *Handler) handleDeleteService(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || id == 0 {
		writeError(w, http.StatusBadRequest, "invalid service id")
		return
	}
	affected, err := h.repo.DeleteService(r.Context(), id)
	if err != nil {
		if store.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "service not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	for _, nid := range affected {
		h.hub.SyncNodeServices(r.Context(), nid)
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": id})
}

func (h *Handler) handleGetServiceBindings(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || id == 0 {
		writeError(w, http.StatusBadRequest, "invalid service id")
		return
	}
	nodes, err := h.repo.GetServiceBindings(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service_id": id,
		"node_ids":   nodes,
	})
}

func (h *Handler) handleReplaceServiceBindings(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || id == 0 {
		writeError(w, http.StatusBadRequest, "invalid service id")
		return
	}
	var req struct {
		NodeIDs []string `json:"node_ids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	affected, err := h.repo.ReplaceServiceBindings(r.Context(), id, req.NodeIDs)
	if err != nil {
		if store.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "service not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	for _, target := range affected {
		h.hub.SyncNodeServices(r.Context(), target)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service_id":     id,
		"node_ids":       req.NodeIDs,
		"synced_targets": affected,
	})
}

func (h *Handler) handleCreateTask(w http.ResponseWriter, r *http.Request) {
	var req struct {
		NodeID     string `json:"node_id"`
		Command    string `json:"command"`
		WorkDir    string `json:"work_dir"`
		RunAsUser  string `json:"run_as_user"`
		TimeoutSec int32  `json:"timeout_sec"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if strings.TrimSpace(req.NodeID) == "" || strings.TrimSpace(req.Command) == "" {
		writeError(w, http.StatusBadRequest, "node_id and command are required")
		return
	}
	taskRec, err := h.hub.DispatchTask(
		r.Context(),
		req.NodeID,
		req.Command,
		req.WorkDir,
		req.RunAsUser,
		req.TimeoutSec,
		"api",
		callerFromReq(r),
		false,
	)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	if r.URL.Query().Get("wait") == "true" || r.URL.Query().Get("wait") == "1" {
		timeout := time.Duration(req.TimeoutSec) * time.Second
		if timeout <= 0 {
			timeout = 60 * time.Second
		}
		waitCtx, cancel := context.WithTimeout(r.Context(), timeout+5*time.Second)
		defer cancel()
		doneRec, waitErr := h.hub.WaitTaskCompletion(waitCtx, taskRec.TaskID)
		if waitErr != nil {
			writeError(w, http.StatusGatewayTimeout, waitErr.Error())
			return
		}
		writeJSON(w, http.StatusOK, doneRec)
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]any{
		"task_id":    taskRec.TaskID,
		"node_id":    taskRec.NodeID,
		"status":     taskRec.Status,
		"stream_url": "/api/v1/tasks/" + taskRec.TaskID + "/stream",
	})
}

func (h *Handler) handleListTasks(w http.ResponseWriter, r *http.Request) {
	list, total, err := h.repo.ListTaskExecutions(
		r.Context(),
		r.URL.Query().Get("node_id"),
		queryInt(r, "page", 1),
		queryInt(r, "page_size", 20),
	)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total": total,
		"tasks": list,
	})
}

func (h *Handler) handleGetTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	taskRec, err := h.repo.GetTaskExecution(r.Context(), id)
	if err != nil {
		if store.IsNotFound(err) {
			writeError(w, http.StatusNotFound, "task not found")
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, taskRec)
}

func (h *Handler) handleCancelTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := h.hub.CancelTask(r.Context(), id); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"task_id": id,
		"status":  "cancelling",
	})
}

func (h *Handler) handleListHealEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	list, total, err := h.repo.ListHealEvents(
		r.Context(),
		q.Get("node_id"),
		q.Get("service_name"),
		queryInt(r, "page", 1),
		queryInt(r, "page_size", 20),
	)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total":  total,
		"events": list,
	})
}

func (h *Handler) handleListAuditLogs(w http.ResponseWriter, r *http.Request) {
	list, total, err := h.repo.ListAuditLogs(
		r.Context(),
		r.URL.Query().Get("source"),
		queryInt(r, "page", 1),
		queryInt(r, "page_size", 20),
	)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"total": total,
		"logs":  list,
	})
}

func (h *Handler) handleListAITools(w http.ResponseWriter, _ *http.Request) {
	if h.toolset == nil {
		writeError(w, http.StatusServiceUnavailable, "AI toolset unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"read_only_mode": h.cfg.AI.ReadOnlyMode,
		"tools":          h.toolset.Definitions(),
	})
}

func (h *Handler) handleCallAITool(w http.ResponseWriter, r *http.Request) {
	if h.toolset == nil {
		writeError(w, http.StatusServiceUnavailable, "AI toolset unavailable")
		return
	}
	var req struct {
		Tool      string          `json:"tool"`
		Arguments json.RawMessage `json:"arguments"`
		Caller    string          `json:"caller"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Tool == "" {
		writeError(w, http.StatusBadRequest, "tool is required")
		return
	}
	caller := req.Caller
	if caller == "" {
		caller = callerFromReq(r)
	}
	res, err := h.toolset.Execute(r.Context(), "ai", caller, req.Tool, req.Arguments)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tool":   req.Tool,
		"result": res,
	})
}

func (h *Handler) handleAIChat(w http.ResponseWriter, r *http.Request) {
	if h.llm == nil {
		writeError(w, http.StatusServiceUnavailable, "AI chat client unavailable")
		return
	}
	var req ai.ChatRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.Caller == "" {
		req.Caller = callerFromReq(r)
	}
	resp, err := h.llm.Chat(r.Context(), req)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) handleTestAlert(w http.ResponseWriter, r *http.Request) {
	var req struct {
		MailTo string `json:"mail_to"`
	}
	if r.Body != nil {
		_ = json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req)
	}
	if err := h.hub.SendTestAlert(r.Context(), req.MailTo); err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "sent",
	})
}

func (h *Handler) handleGetMetricsAlertSettings(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.hub.GetMetricsAlertSettings())
}

func (h *Handler) handleUpdateMetricsAlertSettings(w http.ResponseWriter, r *http.Request) {
	var req store.MetricsAlertSettings
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if err := store.ValidateMetricsAlertSettings(req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	resp, err := h.hub.UpdateMetricsAlertSettings(r.Context(), req, callerFromReq(r), "api")
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *Handler) handleResetMetricsAlertSettings(w http.ResponseWriter, r *http.Request) {
	resp, err := h.hub.ResetMetricsAlertSettings(r.Context(), callerFromReq(r), "api")
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
