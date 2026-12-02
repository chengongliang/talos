package notifier

import (
	"Talos/conf"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestNotifierMailDingTalkAndSuppression(t *testing.T) {
	var (
		mu         sync.Mutex
		mailReqs   []map[string]any
		dingReqs   []map[string]any
		mailTokens []string
		dingTokens []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/mail":
			mailReqs = append(mailReqs, body)
			mailTokens = append(mailTokens, r.Header.Get("token"))
		case "/dingtalk":
			dingReqs = append(dingReqs, body)
			dingTokens = append(dingTokens, r.Header.Get("token"))
		default:
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"code":0,"msg":"ok"}`))
	}))
	defer srv.Close()

	n := New(conf.AlertConf{
		Enabled:           true,
		DingTalkAPI:       srv.URL + "/dingtalk",
		DingTalkToken:     "test-gateway-token",
		DingTalkRobot:     "test",
		MailAPI:           srv.URL + "/mail",
		MailToken:         "test-gateway-token",
		MailSender:        "sender1",
		MaintainRecipient: "fallback@example.com",
		SuppressSeconds:   300,
	})

	msg := Message{
		DedupeKey:   "heal:n1:demo-api:EXHAUSTED",
		Title:       "[自愈耗尽] [node-01 (10.0.0.12)] demo-api (prod)",
		Content:     "Reason: process down\nRestarts: 1/1",
		Severity:    "critical",
		NodeID:      "10.0.0.12-demo0001",
		Host:        "node-01 (10.0.0.12)",
		Service:     "demo-api",
		Env:         "prod",
		Owner:       "运维负责人",
		EventType:   "EXHAUSTED",
		AIDiagnosis: "进程启动缺少配置文件",
		MailTo:      "owner@example.com",
	}

	// First alert goes to both mail and dingtalk.
	if err := n.Notify(context.Background(), msg); err != nil {
		t.Fatalf("first Notify failed: %v", err)
	}
	// Duplicate warning/critical with same DedupeKey within cooldown is suppressed.
	if err := n.Notify(context.Background(), msg); err != nil {
		t.Fatalf("suppressed Notify failed: %v", err)
	}
	// Recovery bypasses suppression even with the same DedupeKey.
	recMsg := msg
	recMsg.Severity = "recovery"
	recMsg.EventType = "RECOVERED"
	recMsg.Title = "[服务恢复] [node-01 (10.0.0.12)] demo-api (prod)"
	if err := n.Notify(context.Background(), recMsg); err != nil {
		t.Fatalf("recovery Notify failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(mailReqs) != 2 || len(dingReqs) != 2 {
		t.Fatalf("expected 2 mail and 2 dingtalk calls, got mail=%d dingtalk=%d", len(mailReqs), len(dingReqs))
	}
	if mailTokens[0] != "test-gateway-token" || dingTokens[0] != "test-gateway-token" {
		t.Fatalf("unexpected token headers: mail=%v ding=%v", mailTokens, dingTokens)
	}

	mailQuery := mailReqs[0]["query"].(map[string]any)
	if mailQuery["sender"] != "sender1" || mailQuery["to"] != "owner@example.com" {
		t.Fatalf("unexpected mail query: %#v", mailQuery)
	}
	mailHTML, _ := mailQuery["content"].(string)
	if !strings.Contains(mailHTML, "运维负责人") || !strings.Contains(mailHTML, "进程启动缺少配置文件") {
		t.Fatalf("expected owner and AI diagnosis in mail HTML, got: %s", mailHTML)
	}

	dingQuery := dingReqs[0]["query"].(map[string]any)
	if dingQuery["robot"] != "test" || dingQuery["msgtype"] != "markdown" {
		t.Fatalf("unexpected dingtalk query: %#v", dingQuery)
	}
	mdMap := dingQuery["markdown"].(map[string]any)
	mdText, _ := mdMap["text"].(string)
	if !strings.Contains(mdText, "🔴 自愈耗尽") || !strings.Contains(mdText, "进程启动缺少配置文件") {
		t.Fatalf("expected critical badge and AI diagnosis in dingtalk markdown, got: %s", mdText)
	}
}

func TestNotifierOrphanRecoverySuppressedAndRuntimeCooldown(t *testing.T) {
	var (
		mu       sync.Mutex
		received []map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, body)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	n := New(conf.AlertConf{
		Enabled:         true,
		WebhookURL:      srv.URL + "/hook",
		SuppressSeconds: 300,
	})
	ctx := context.Background()

	// 1. Metric alert: warn -> recovery -> suppressed warn -> orphan recovery MUST be dropped.
	metricWarn := Message{
		DedupeKey:   "metric:node-1:cpu",
		IncidentKey: "metric:node-1:cpu",
		Title:       "[node-1] High CPU",
		Severity:    "warning",
	}
	metricRec := Message{
		DedupeKey:   "metric:node-1:cpu",
		IncidentKey: "metric:node-1:cpu",
		Title:       "[node-1] CPU recovered",
		Severity:    "recovery",
	}
	_ = n.Notify(ctx, metricWarn) // #1 sent (active=true)
	_ = n.Notify(ctx, metricRec)  // #2 sent (active=false)
	_ = n.Notify(ctx, metricRec)  // duplicate recovery -> dropped (active=false)
	_ = n.Notify(ctx, metricWarn) // suppressed by 300s cooldown (active stays false)
	_ = n.Notify(ctx, metricRec)  // orphan recovery -> MUST be dropped

	// 2. HealEvent with shared IncidentKey across event types.
	healRestart := Message{
		DedupeKey:   "heal:node-1:api:RESTARTING",
		IncidentKey: "heal:node-1:api",
		Title:       "restarting",
		Severity:    "warning",
	}
	healRec := Message{
		DedupeKey:   "heal:node-1:api:RECOVERED",
		IncidentKey: "heal:node-1:api",
		Title:       "recovered",
		Severity:    "recovery",
	}
	_ = n.Notify(ctx, healRestart) // #3 sent
	_ = n.Notify(ctx, healRec)     // #4 sent
	_ = n.Notify(ctx, healRestart) // suppressed by 300s cooldown
	_ = n.Notify(ctx, healRec)     // orphan recovery -> MUST be dropped

	// 3. Test alert with empty DedupeKey/IncidentKey and recovery severity always sends.
	_ = n.Notify(ctx, Message{
		Title:    "test alert",
		Severity: "recovery",
	}) // #5 sent

	// 4. Runtime suppress_seconds = 0 allows immediate re-delivery, and ClearIncidentPrefix suppresses subsequent recovery.
	n.SetSuppressSeconds(0)
	if n.SuppressSeconds() != 0 {
		t.Fatalf("expected SuppressSeconds=0, got %d", n.SuppressSeconds())
	}
	_ = n.Notify(ctx, metricWarn) // #6 sent (active=true)
	n.ClearIncidentPrefix("metric:node-1:")
	_ = n.Notify(ctx, metricRec) // cleared -> dropped

	mu.Lock()
	gotCount := len(received)
	mu.Unlock()
	if gotCount != 6 {
		t.Fatalf("expected exactly 6 delivered notifications, got %d: %+v", gotCount, received)
	}
}
