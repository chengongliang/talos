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
