package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestTracingMiddlewareSkipsProbePaths(t *testing.T) {
	h := &Handler{}
	mw := h.tracingMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	skipped := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/healthz"},
		{http.MethodGet, "/ping"},
		{http.MethodGet, "/readyz"},
		{http.MethodGet, "/livez"},
		{http.MethodGet, "/metrics"},
		{http.MethodGet, "/favicon.ico"},
		{http.MethodOptions, "/api/v1/nodes"},
	}
	for _, tc := range skipped {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		rec := httptest.NewRecorder()
		mw.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s %s returned %d", tc.method, tc.path, rec.Code)
		}
		if got := rec.Header().Get("X-Trace-Id"); got != "" {
			t.Fatalf("expected %s %s to skip tracing, got X-Trace-Id=%q", tc.method, tc.path, got)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/nodes", nil)
	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, req)
	if rec.Header().Get("X-Trace-Id") == "" {
		t.Fatal("expected /api/v1/nodes to emit X-Trace-Id")
	}
}
