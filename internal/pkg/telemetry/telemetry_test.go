package telemetry

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestTraceparentPropagationAndOTLPExport(t *testing.T) {
	var (
		mu      sync.Mutex
		gotBody []byte
		gotPath string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotBody = b
		gotPath = r.URL.Path
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	Init(Config{
		Enabled:      true,
		ServiceName:  "talos-server-test",
		OTLPEndpoint: srv.URL,
	})

	inHdr := http.Header{}
	inHdr.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	ctx := ExtractHTTPHeaders(context.Background(), inHdr)
	ctx, sp := StartSpan(ctx, "talos-ai", "gen_ai.chat", SpanKindClient,
		Str(AttrGenAISystem, "openai_compatible"),
		Str(AttrGenAIRequestModel, "qwen3-coder"),
		Int(AttrGenAIInputTokens, 100),
		Int(AttrGenAIOutputTokens, 50),
	)
	if got := TraceIDFromContext(ctx); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("expected trace id propagated, got %q", got)
	}
	outHdr := http.Header{}
	InjectHTTPHeaders(ctx, outHdr)
	if outHdr.Get("traceparent") == "" {
		t.Fatal("expected traceparent header injected")
	}
	sp.SetStatus(StatusOK, "")
	sp.End()

	if err := Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if gotPath != "/v1/traces" {
		t.Fatalf("expected /v1/traces, got %q", gotPath)
	}
	var parsed map[string]any
	if err := json.Unmarshal(gotBody, &parsed); err != nil {
		t.Fatalf("invalid OTLP JSON: %v", err)
	}
	if _, ok := parsed["resourceSpans"]; !ok {
		t.Fatalf("missing resourceSpans: %s", string(gotBody))
	}
}

func TestTracerEnqueueAfterShutdownDoesNotPanic(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	Init(Config{
		Enabled:      true,
		ServiceName:  "talos-shutdown-test",
		OTLPEndpoint: srv.URL,
	})
	_, sp := StartSpan(context.Background(), "talos-test", "in-flight", SpanKindInternal)
	if err := Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown error: %v", err)
	}
	// Ending an in-flight span after Shutdown must not panic on a closed channel.
	sp.End()
}
