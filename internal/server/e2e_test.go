package server_test

import (
	"Talos/conf"
	"Talos/internal/agent"
	"Talos/internal/server"
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestEndToEndAgentServerSSEAndAI(t *testing.T) {
	tmp := t.TempDir()

	// 1. Mock OpenAI-compatible server for both tool-calling chat and auto-diagnosis.
	var chatCalls atomic.Int32
	mockLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
			Tools []any `json:"tools"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")

		// Auto-diagnosis path has no tools and mentions "服务自愈事件自动根因诊断".
		if len(req.Tools) == 0 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []any{
					map[string]any{
						"message": map[string]any{
							"role":    "assistant",
							"content": "根因：目标监听端口未启动，建议核查服务启动日志与依赖连接。",
						},
					},
				},
			})
			return
		}

		n := chatCalls.Add(1)
		if n == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []any{
					map[string]any{
						"message": map[string]any{
							"role": "assistant",
							"tool_calls": []any{
								map[string]any{
									"id":   "call_1",
									"type": "function",
									"function": map[string]any{
										"name":      "list_nodes",
										"arguments": `{"online_only": true}`,
									},
								},
							},
						},
					},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{
				map[string]any{
					"message": map[string]any{
						"role":    "assistant",
						"content": "目前集群在线节点正常，已完成负载检查。",
					},
				},
			},
		})
	}))
	defer mockLLM.Close()

	// 2. Start Talos Server on ephemeral ports with SQLite.
	srvCfg := &conf.ServerConf{
		HTTPAddr:              "127.0.0.1:0",
		GRPCAddr:              "127.0.0.1:0",
		NodeOfflineTimeoutSec: 30,
		Database: conf.DatabaseConf{
			Driver:        "sqlite",
			DSN:           filepath.Join(tmp, "server.db"),
			RetentionDays: 7,
		},
		Security: conf.SecurityConf{
			AuthToken: "e2e-agent-token",
			APIKey:    "e2e-api-key",
		},
		MetricsAlert: conf.MetricsAlertConf{
			Enabled: false,
		},
		AI: conf.AIConf{
			Enabled:             true,
			BaseURL:             mockLLM.URL,
			APIKey:              "mock-key",
			Model:               "mock-model",
			TimeoutSec:          10,
			ReadOnlyMode:        true,
			AutoDiagnoseOnAlert: true,
		},
	}

	srv, err := server.New(srvCfg)
	if err != nil {
		t.Fatalf("server.New failed: %v", err)
	}

	rootCtx, cancelRoot := context.WithCancel(context.Background())
	defer cancelRoot()

	waitSrv, err := srv.Start(rootCtx)
	if err != nil {
		t.Fatalf("srv.Start failed: %v", err)
	}
	srvErrCh := make(chan error, 1)
	go func() {
		srvErrCh <- waitSrv()
	}()
	t.Cleanup(func() {
		cancelRoot()
		select {
		case err := <-srvErrCh:
			if err != nil {
				t.Logf("server exit: %v", err)
			}
		case <-time.After(5 * time.Second):
		}
	})

	baseHTTP := "http://" + srv.HTTPAddr()

	// 3. Start Talos Agent connecting to Server gRPC endpoint.
	nodeID := "e2e-node-1"
	agCfg := &conf.AgentConf{
		NodeID:                nodeID,
		HostName:              "e2e-host",
		Labels:                map[string]string{"env": "e2e"},
		ServerAddr:            srv.GRPCAddr(),
		LocalAPIAddr:          "",
		StateDir:              filepath.Join(tmp, "agent-state"),
		CollectIntervalSec:    1,
		CheckIntervalSec:      1,
		DefaultTaskTimeoutSec: 15,
		EventBufferSize:       64,
		AuthToken:             "e2e-agent-token",
	}
	ag, err := agent.New(agCfg)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}
	agErrCh := make(chan error, 1)
	go func() {
		agErrCh <- ag.Run(rootCtx)
	}()

	// Wait until node is registered & online and has sent initial metrics.
	waitUntil(t, 8*time.Second, func() bool {
		if !srv.Hub().IsNodeOnline(nodeID) {
			return false
		}
		var out struct {
			Metrics []any `json:"metrics"`
		}
		code := doJSON(t, "GET", baseHTTP+"/api/v1/nodes/"+nodeID+"/metrics", "e2e-api-key", nil, &out)
		return code == 200 && len(out.Metrics) > 0
	})

	// Verify unauthenticated health/liveness endpoints even when APIKey is enabled.
	for _, probePath := range []string{"/healthz", "/ping"} {
		var probeResp struct {
			Status string `json:"status"`
		}
		if probeCode := doJSON(t, "GET", baseHTTP+probePath, "", nil, &probeResp); probeCode != http.StatusOK || probeResp.Status != "ok" {
			t.Fatalf("expected 200 ok on %s without API key, got code=%d resp=%+v", probePath, probeCode, probeResp)
		}
	}

	// Verify API key enforcement.
	code := doJSON(t, "GET", baseHTTP+"/api/v1/nodes", "wrong-key", nil, nil)
	if code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong API key, got %d", code)
	}

	// 4. Remote task execution + real-time SSE output streaming.
	var taskCreateResp struct {
		TaskID string `json:"task_id"`
	}
	code = doJSON(t, "POST", baseHTTP+"/api/v1/tasks", "e2e-api-key", map[string]any{
		"node_id":     nodeID,
		"command":     `echo "step-one"; sleep 0.1; echo "step-err" >&2; echo "step-two"`,
		"timeout_sec": 10,
	}, &taskCreateResp)
	if code != http.StatusAccepted || taskCreateResp.TaskID == "" {
		t.Fatalf("create task failed: code=%d resp=%+v", code, taskCreateResp)
	}

	sseReq, _ := http.NewRequest("GET", baseHTTP+"/api/v1/tasks/"+taskCreateResp.TaskID+"/stream", nil)
	sseReq.Header.Set("X-API-Key", "e2e-api-key")
	sseResp, err := (&http.Client{Timeout: 10 * time.Second}).Do(sseReq)
	if err != nil {
		t.Fatalf("open SSE stream failed: %v", err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != 200 {
		t.Fatalf("expected SSE 200, got %d", sseResp.StatusCode)
	}

	var sseBody strings.Builder
	scanner := bufio.NewScanner(sseResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		sseBody.WriteString(line)
		sseBody.WriteByte('\n')
		if strings.HasPrefix(line, "event: done") {
			// Read next data line too.
			if scanner.Scan() {
				sseBody.WriteString(scanner.Text())
				sseBody.WriteByte('\n')
			}
			break
		}
	}
	streamText := sseBody.String()
	for _, want := range []string{"step-one", "step-err", "step-two", "event: done"} {
		if !strings.Contains(streamText, want) {
			t.Fatalf("SSE output missing %q:\n%s", want, streamText)
		}
	}

	// 5. File sync + remote log read + sensitive path protection.
	remoteLogPath := filepath.Join(tmp, "remote-app.log")
	code = doJSON(t, "POST", baseHTTP+"/api/v1/nodes/"+nodeID+"/files", "e2e-api-key", map[string]any{
		"target_path": remoteLogPath,
		"content":     "INFO boot\nERROR connection refused\nINFO retry\n",
		"file_mode":   0644,
	}, nil)
	if code != http.StatusOK {
		t.Fatalf("sync file failed with status %d", code)
	}

	var logResp struct {
		Lines []string `json:"lines"`
	}
	code = doJSON(t, "POST", baseHTTP+"/api/v1/nodes/"+nodeID+"/logs", "e2e-api-key", map[string]any{
		"file_path":  remoteLogPath,
		"tail_lines": 10,
		"keyword":    "ERROR",
	}, &logResp)
	if code != http.StatusOK || len(logResp.Lines) != 1 || !strings.Contains(logResp.Lines[0], "connection refused") {
		t.Fatalf("unexpected remote log read: code=%d resp=%+v", code, logResp)
	}

	code = doJSON(t, "POST", baseHTTP+"/api/v1/nodes/"+nodeID+"/logs", "e2e-api-key", map[string]any{
		"file_path":  "/etc/shadow",
		"tail_lines": 5,
	}, nil)
	if code == http.StatusOK {
		t.Fatal("expected /etc/shadow remote log read to be denied")
	}

	// 6. Service self-healing + crash snapshot + AI auto-diagnosis.
	closedLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	closedPort := closedLn.Addr().(*net.TCPAddr).Port
	_ = closedLn.Close()

	healedFlag := filepath.Join(tmp, "service-healed.flag")
	var svcCreated struct {
		ID uint64 `json:"id"`
	}
	code = doJSON(t, "POST", baseHTTP+"/api/v1/services", "e2e-api-key", map[string]any{
		"name":               "orders-api",
		"env":                "e2e",
		"check_type":         "port",
		"port":               closedPort,
		"check_port":         true,
		"log_path":           remoteLogPath,
		"heal_cmd":           "echo restarting orders-api; touch " + healedFlag,
		"restart_limit":      2,
		"check_interval_sec": 1,
		"cooldown_sec":       1,
	}, &svcCreated)
	if code != http.StatusCreated || svcCreated.ID == 0 {
		t.Fatalf("create service failed: code=%d", code)
	}

	code = doJSON(t, "PUT", fmt.Sprintf("%s/api/v1/services/%d/bindings", baseHTTP, svcCreated.ID), "e2e-api-key", map[string]any{
		"node_ids": []string{nodeID},
	}, nil)
	if code != http.StatusOK {
		t.Fatalf("bind service failed: code=%d", code)
	}

	var latestHealDiagnosis string
	waitUntil(t, 10*time.Second, func() bool {
		if _, err := os.Stat(healedFlag); err != nil {
			return false
		}
		var evOut struct {
			Events []struct {
				EventType           string `json:"event_type"`
				LogSnapshot         string `json:"log_snapshot"`
				MetricsSnapshotJSON string `json:"metrics_snapshot_json"`
				AIDiagnosis         string `json:"ai_diagnosis"`
			} `json:"events"`
		}
		c := doJSON(t, "GET", baseHTTP+"/api/v1/heal-events?node_id="+nodeID, "e2e-api-key", nil, &evOut)
		if c != 200 || len(evOut.Events) == 0 {
			return false
		}
		for _, e := range evOut.Events {
			if e.LogSnapshot != "" && e.MetricsSnapshotJSON != "" && e.AIDiagnosis != "" {
				latestHealDiagnosis = e.AIDiagnosis
				return true
			}
		}
		return false
	})
	if !strings.Contains(latestHealDiagnosis, "根因") {
		t.Fatalf("expected AI diagnosis, got %q", latestHealDiagnosis)
	}

	// 7. MCP JSON-RPC & AI Chat & Audit Logs verification.
	var mcpListResp struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	code = doJSON(t, "POST", baseHTTP+"/mcp", "e2e-api-key", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	}, &mcpListResp)
	if code != 200 || len(mcpListResp.Result.Tools) < 6 {
		t.Fatalf("unexpected MCP tools/list: code=%d tools=%+v", code, mcpListResp.Result.Tools)
	}

	// MCP execute read-only command succeeds.
	var mcpExecOK struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	code = doJSON(t, "POST", baseHTTP+"/mcp", "e2e-api-key", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "execute_remote_command",
			"arguments": map[string]any{
				"node_id": nodeID,
				"command": "uname -s",
			},
		},
	}, &mcpExecOK)
	if code != 200 || mcpExecOK.Result.IsError {
		t.Fatalf("expected MCP read-only command to succeed, got %+v", mcpExecOK)
	}

	// MCP mutating command must be blocked under ai.read_only_mode=true.
	var mcpExecBlocked struct {
		Result struct {
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	code = doJSON(t, "POST", baseHTTP+"/mcp", "e2e-api-key", map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "execute_remote_command",
			"arguments": map[string]any{
				"node_id": nodeID,
				"command": "touch /tmp/blocked_by_ai_readonly",
			},
		},
	}, &mcpExecBlocked)
	if code != 200 || !mcpExecBlocked.Result.IsError {
		t.Fatalf("expected mutating command to be blocked by AI read-only mode")
	}

	// AI chat tool-calling loop.
	var chatResp struct {
		Reply      string `json:"reply"`
		ToolTraces []struct {
			Tool string `json:"tool"`
		} `json:"tool_traces"`
	}
	code = doJSON(t, "POST", baseHTTP+"/api/v1/ai/chat", "e2e-api-key", map[string]any{
		"prompt": "帮我检查当前在线节点情况",
	}, &chatResp)
	if code != 200 || len(chatResp.ToolTraces) != 1 || chatResp.ToolTraces[0].Tool != "list_nodes" {
		t.Fatalf("unexpected AI chat response: code=%d resp=%+v", code, chatResp)
	}

	// Audit logs contain both allowed and blocked entries.
	var auditResp struct {
		Logs []struct {
			Source  string `json:"source"`
			Allowed bool   `json:"allowed"`
		} `json:"logs"`
	}
	code = doJSON(t, "GET", baseHTTP+"/api/v1/audit-logs", "e2e-api-key", nil, &auditResp)
	if code != 200 || len(auditResp.Logs) < 3 {
		t.Fatalf("expected audit logs, got code=%d len=%d", code, len(auditResp.Logs))
	}
	hasBlocked := false
	for _, l := range auditResp.Logs {
		if !l.Allowed {
			hasBlocked = true
		}
	}
	if !hasBlocked {
		t.Fatalf("expected at least one blocked audit log entry")
	}
}

func TestServiceMonitoringToggleEndToEnd(t *testing.T) {
	tmp := t.TempDir()

	srvCfg := &conf.ServerConf{
		HTTPAddr:              "127.0.0.1:0",
		GRPCAddr:              "127.0.0.1:0",
		NodeOfflineTimeoutSec: 30,
		Database: conf.DatabaseConf{
			Driver:        "sqlite",
			DSN:           filepath.Join(tmp, "toggle.db"),
			RetentionDays: 7,
		},
		Security: conf.SecurityConf{
			AuthToken: "toggle-token",
			APIKey:    "toggle-api-key",
		},
		MetricsAlert: conf.MetricsAlertConf{Enabled: false},
		AI:           conf.AIConf{Enabled: false},
	}

	srv, err := server.New(srvCfg)
	if err != nil {
		t.Fatalf("server.New failed: %v", err)
	}

	rootCtx, cancelRoot := context.WithCancel(context.Background())
	defer cancelRoot()

	waitSrv, err := srv.Start(rootCtx)
	if err != nil {
		t.Fatalf("srv.Start failed: %v", err)
	}
	srvErrCh := make(chan error, 1)
	go func() { srvErrCh <- waitSrv() }()
	t.Cleanup(func() {
		cancelRoot()
		select {
		case <-srvErrCh:
		case <-time.After(5 * time.Second):
		}
	})

	baseHTTP := "http://" + srv.HTTPAddr()
	nodeID := "toggle-node-1"
	ag, err := agent.New(&conf.AgentConf{
		NodeID:                nodeID,
		HostName:              "toggle-host",
		ServerAddr:            srv.GRPCAddr(),
		LocalAPIAddr:          "",
		StateDir:              filepath.Join(tmp, "agent-state"),
		CollectIntervalSec:    2,
		CheckIntervalSec:      1,
		DefaultTaskTimeoutSec: 10,
		EventBufferSize:       64,
		AuthToken:             "toggle-token",
	})
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}
	go func() { _ = ag.Run(rootCtx) }()

	waitUntil(t, 8*time.Second, func() bool {
		return srv.Hub().IsNodeOnline(nodeID)
	})

	// Reserve a closed port so health checks fail deterministically.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	closedPort := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	// 1. Default enabled=true when omitted on create.
	var defaultSvc struct {
		ID      uint64 `json:"id"`
		Enabled *bool  `json:"enabled"`
	}
	code := doJSON(t, "POST", baseHTTP+"/api/v1/services", "toggle-api-key", map[string]any{
		"name":       "default-enabled-svc",
		"env":        "prod",
		"check_type": "port",
		"port":       closedPort,
		"check_port": true,
	}, &defaultSvc)
	if code != http.StatusCreated || defaultSvc.ID == 0 || defaultSvc.Enabled == nil || !*defaultSvc.Enabled {
		t.Fatalf("expected default enabled=true, got code=%d resp=%+v", code, defaultSvc)
	}

	// 2. Explicit enabled=false on create: bind to online node and verify no checks/healing occur.
	healFlag := filepath.Join(tmp, "toggle-healed.flag")
	var disabledSvc struct {
		ID      uint64 `json:"id"`
		Name    string `json:"name"`
		Enabled *bool  `json:"enabled"`
	}
	code = doJSON(t, "POST", baseHTTP+"/api/v1/services", "toggle-api-key", map[string]any{
		"name":               "toggle-svc",
		"env":                "prod",
		"check_type":         "port",
		"port":               closedPort,
		"check_port":         true,
		"heal_cmd":           "touch " + healFlag,
		"restart_limit":      1,
		"check_interval_sec": 1,
		"cooldown_sec":       1,
		"enabled":            false,
	}, &disabledSvc)
	if code != http.StatusCreated || disabledSvc.ID == 0 || disabledSvc.Enabled == nil || *disabledSvc.Enabled {
		t.Fatalf("expected explicit enabled=false on create, got code=%d resp=%+v", code, disabledSvc)
	}

	code = doJSON(t, "PUT", fmt.Sprintf("%s/api/v1/services/%d/bindings", baseHTTP, disabledSvc.ID), "toggle-api-key", map[string]any{
		"node_ids": []string{nodeID},
	}, nil)
	if code != http.StatusOK {
		t.Fatalf("bind disabled service failed: code=%d", code)
	}

	// 3. List filtering by enabled query parameter + invalid parameter validation.
	var listResp struct {
		Total    int64 `json:"total"`
		Services []struct {
			ID      uint64 `json:"id"`
			Name    string `json:"name"`
			Enabled *bool  `json:"enabled"`
		} `json:"services"`
	}
	if c := doJSON(t, "GET", baseHTTP+"/api/v1/services?enabled=true", "toggle-api-key", nil, &listResp); c != 200 || listResp.Total != 1 || listResp.Services[0].ID != defaultSvc.ID {
		t.Fatalf("enabled=true filter mismatch: code=%d resp=%+v", c, listResp)
	}
	if c := doJSON(t, "GET", baseHTTP+"/api/v1/services?enabled=0", "toggle-api-key", nil, &listResp); c != 200 || listResp.Total != 1 || listResp.Services[0].ID != disabledSvc.ID {
		t.Fatalf("enabled=0 filter mismatch: code=%d resp=%+v", c, listResp)
	}
	if c := doJSON(t, "GET", baseHTTP+"/api/v1/services?enabled=invalid", "toggle-api-key", nil, nil); c != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid enabled query, got %d", c)
	}

	// 4. PUT /services/{id} omitting enabled preserves false.
	var updatedSvc struct {
		ID      uint64 `json:"id"`
		Owner   string `json:"owner"`
		Enabled *bool  `json:"enabled"`
	}
	code = doJSON(t, "PUT", fmt.Sprintf("%s/api/v1/services/%d", baseHTTP, disabledSvc.ID), "toggle-api-key", map[string]any{
		"name":               "toggle-svc",
		"env":                "prod",
		"owner":              "ops-owner",
		"check_type":         "port",
		"port":               closedPort,
		"check_port":         true,
		"heal_cmd":           "touch " + healFlag,
		"restart_limit":      1,
		"check_interval_sec": 1,
		"cooldown_sec":       1,
	}, &updatedSvc)
	if code != http.StatusOK || updatedSvc.Enabled == nil || *updatedSvc.Enabled || updatedSvc.Owner != "ops-owner" {
		t.Fatalf("expected PUT without enabled to preserve false, got code=%d resp=%+v", code, updatedSvc)
	}

	// Verify agent has NOT received the disabled service and has not run heal_cmd.
	time.Sleep(1500 * time.Millisecond)
	if snap := ag.Supervisor().Snapshot(); len(snap) != 0 {
		t.Fatalf("expected 0 active services on agent while disabled, got %+v", snap)
	}
	if _, err := os.Stat(healFlag); err == nil {
		t.Fatalf("heal command should not have executed while service monitoring is stopped")
	}

	// 5. Dedicated toggle endpoint validation (400 missing body field, 404 unknown id).
	if c := doJSON(t, "PUT", fmt.Sprintf("%s/api/v1/services/%d/enabled", baseHTTP, disabledSvc.ID), "toggle-api-key", map[string]any{}, nil); c != http.StatusBadRequest {
		t.Fatalf("expected 400 when enabled field is missing, got %d", c)
	}
	if c := doJSON(t, "PUT", baseHTTP+"/api/v1/services/99999/enabled", "toggle-api-key", map[string]any{"enabled": false}, nil); c != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown service id, got %d", c)
	}

	// Subscribe to Hub GlobalEvents to verify service.monitor_toggled SSE publication.
	evCh, unsubEvents := srv.Hub().SubscribeEvents()
	defer unsubEvents()

	// 6. Toggle ON -> agent immediately receives service and executes heal_cmd -> RESTARTING + EXHAUSTED.
	var toggledResp struct {
		ID      uint64 `json:"id"`
		Enabled *bool  `json:"enabled"`
	}
	code = doJSON(t, "PUT", fmt.Sprintf("%s/api/v1/services/%d/enabled", baseHTTP, disabledSvc.ID), "toggle-api-key", map[string]any{
		"enabled": true,
	}, &toggledResp)
	if code != http.StatusOK || toggledResp.Enabled == nil || !*toggledResp.Enabled {
		t.Fatalf("expected toggle ON to return enabled=true, got code=%d resp=%+v", code, toggledResp)
	}

	// Verify GlobalEvent service.monitor_toggled was broadcast.
	gotToggleEvent := false
	deadline := time.After(3 * time.Second)
	for !gotToggleEvent {
		select {
		case ev := <-evCh:
			if ev.Type == "service.monitor_toggled" {
				gotToggleEvent = true
			}
		case <-deadline:
			t.Fatal("expected service.monitor_toggled global event")
		}
	}

	countExhausted := func() int {
		var out struct {
			Events []struct {
				EventType string `json:"event_type"`
			} `json:"events"`
		}
		if c := doJSON(t, "GET", baseHTTP+"/api/v1/heal-events?node_id="+nodeID+"&service_name=toggle-svc", "toggle-api-key", nil, &out); c != 200 {
			return 0
		}
		n := 0
		for _, e := range out.Events {
			if e.EventType == "EXHAUSTED" {
				n++
			}
		}
		return n
	}

	waitUntil(t, 10*time.Second, func() bool {
		if _, err := os.Stat(healFlag); err != nil {
			return false
		}
		return countExhausted() == 1
	})

	// 7. Toggle OFF -> agent removes service, stops healing, keeps bindings, writes audit log.
	code = doJSON(t, "PUT", fmt.Sprintf("%s/api/v1/services/%d/enabled", baseHTTP, disabledSvc.ID), "toggle-api-key", map[string]any{
		"enabled": false,
	}, &toggledResp)
	if code != http.StatusOK || toggledResp.Enabled == nil || *toggledResp.Enabled {
		t.Fatalf("expected toggle OFF to return enabled=false, got code=%d resp=%+v", code, toggledResp)
	}

	waitUntil(t, 5*time.Second, func() bool {
		return len(ag.Supervisor().Snapshot()) == 0
	})
	_ = os.Remove(healFlag)
	time.Sleep(1500 * time.Millisecond)
	if _, err := os.Stat(healFlag); err == nil {
		t.Fatal("heal command should not run after monitoring was stopped")
	}

	var bindResp struct {
		NodeIDs []string `json:"node_ids"`
	}
	if c := doJSON(t, "GET", fmt.Sprintf("%s/api/v1/services/%d/bindings", baseHTTP, disabledSvc.ID), "toggle-api-key", nil, &bindResp); c != 200 || len(bindResp.NodeIDs) != 1 || bindResp.NodeIDs[0] != nodeID {
		t.Fatalf("expected bindings intact while stopped, got code=%d resp=%+v", c, bindResp)
	}

	var auditResp struct {
		Logs []struct {
			Action string `json:"action"`
			Target string `json:"target"`
		} `json:"logs"`
	}
	if c := doJSON(t, "GET", baseHTTP+"/api/v1/audit-logs?source=api", "toggle-api-key", nil, &auditResp); c != 200 {
		t.Fatalf("list audit logs failed: %d", c)
	}
	toggleAudits := 0
	for _, l := range auditResp.Logs {
		if l.Action == "toggle_service_monitor" && l.Target == "toggle-svc" {
			toggleAudits++
		}
	}
	if toggleAudits < 2 {
		t.Fatalf("expected at least 2 toggle_service_monitor audit entries, got %d", toggleAudits)
	}

	// 8. Re-enable -> stale healState was cleared on disable, so new outage emits a second EXHAUSTED event.
	code = doJSON(t, "PUT", fmt.Sprintf("%s/api/v1/services/%d/enabled", baseHTTP, disabledSvc.ID), "toggle-api-key", map[string]any{
		"enabled": true,
	}, &toggledResp)
	if code != http.StatusOK || toggledResp.Enabled == nil || !*toggledResp.Enabled {
		t.Fatalf("expected re-enable to succeed, got code=%d resp=%+v", code, toggledResp)
	}
	waitUntil(t, 10*time.Second, func() bool {
		if _, err := os.Stat(healFlag); err != nil {
			return false
		}
		return countExhausted() == 2
	})
}

func doJSON(t *testing.T, method, url, apiKey string, body any, out any) int {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, url, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("X-API-Key", apiKey)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("do request %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("decode response from %s %s (status=%d body=%s): %v", method, url, resp.StatusCode, string(raw), err)
		}
	}
	return resp.StatusCode
}

func waitUntil(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}
