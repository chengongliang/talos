package ai

import (
	"Talos/conf"
	"Talos/internal/server/store"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestAuditNoRawContent(t *testing.T) {
	repo, err := store.Open(conf.DatabaseConf{Driver: "sqlite", DSN: filepath.Join(t.TempDir(), "audit.db")})
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "secret-marker", 503) }))
	defer provider.Close()
	cfg := &conf.ServerConf{AI: conf.AIConf{Enabled: true, BaseURL: provider.URL, ReadOnlyMode: true}}
	ts := NewToolset(cfg, repo, nil)
	client := NewLLMClient(cfg.AI, repo, ts)
	ctx := context.Background()
	if _, err = client.Chat(ctx, ChatRequest{Caller: "alice", Prompt: "secret-marker"}); err == nil {
		t.Fatal("provider error expected")
	}
	if _, err = ts.Execute(ctx, "ai", "alice", "control_node_or_service", []byte(`{"action":"trigger_check","node_id":"node","extra":"secret-marker"}`)); err == nil {
		t.Fatal("read-only denial expected")
	}
	client.DiagnoseHealEvent(ctx, &store.HealEvent{EventID: "incident-1", LogSnapshot: "secret-marker"}, nil)
	logs, _, err := repo.ListAuditLogs(ctx, "ai", 1, 20)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, item := range logs {
		if strings.Contains(item.Detail+item.Reason, "secret-marker") || item.Allowed {
			t.Fatal("unredacted or successful audit")
		}
		seen[item.Action] = true
		if item.Action == "auto_diagnosis" && item.Target != "incident-1" {
			t.Fatal("missing incident id")
		}
	}
	if !seen["ai_chat"] || !seen["ai_tool"] || !seen["auto_diagnosis"] {
		t.Fatalf("audit records %v", seen)
	}
}
