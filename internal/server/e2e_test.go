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
