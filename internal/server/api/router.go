package api

import (
	"Talos/conf"
	"Talos/internal/pkg/telemetry"
	talospb "Talos/internal/proto"
	"Talos/internal/server/ai"
	"Talos/internal/server/store"
	"context"
	"crypto/subtle"
	"net/http"
	"strings"
)

// HubService defines the control-plane operations required by HTTP/SSE handlers.
type HubService interface {
	ai.Backend
	CancelTask(ctx context.Context, taskID string) error
	RequestFileSync(ctx context.Context, nodeID string, cmd *talospb.FileSyncCommand, actor, source string) (*talospb.FileSyncResponse, error)
	SubscribeTask(taskID string) (history []store.TaskChunkEvent, ch <-chan store.TaskChunkEvent, done bool, unsubscribe func())
	SubscribeEvents() (ch <-chan store.GlobalEvent, unsubscribe func())
	PublishGlobalEvent(ev store.GlobalEvent)
	ClearServiceHealState(nodeIDs []string, serviceNames ...string)
	GetMetricsAlertSettings() store.MetricsAlertSettingsResponse
	UpdateMetricsAlertSettings(ctx context.Context, settings store.MetricsAlertSettings, actor, source string) (store.MetricsAlertSettingsResponse, error)
	ResetMetricsAlertSettings(ctx context.Context, actor, source string) (store.MetricsAlertSettingsResponse, error)
	SetNodeMetricsAlertEnabled(ctx context.Context, nodeID string, enabled bool, actor, source string) (*store.Node, error)
	SendTestAlert(ctx context.Context, mailTo string) error
}

// Handler groups HTTP REST, SSE, and AI/MCP handlers.
type Handler struct {
	cfg      *conf.ServerConf
	repo     *store.Repo
	hub      HubService
	toolset  *ai.Toolset
	mcp      *ai.MCPServer
	llm      *ai.LLMClient
	binaries *agentBinaryCatalog
}

// NewRouter constructs the complete HTTP/SSE/MCP router with CORS and API Key auth middleware.
func NewRouter(cfg *conf.ServerConf, repo *store.Repo, hub HubService, toolset *ai.Toolset, mcpSrv *ai.MCPServer, llm *ai.LLMClient) http.Handler {
	binDir := ""
	if cfg != nil {
		binDir = cfg.AgentInstall.BinDir
	}
	h := &Handler{
		cfg:      cfg,
		repo:     repo,
		hub:      hub,
		toolset:  toolset,
		mcp:      mcpSrv,
		llm:      llm,
		binaries: newAgentBinaryCatalog(binDir),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("GET /ping", h.handleHealthz)

	// Agent one-click installer & binary distribution
	mux.HandleFunc("GET /api/v1/agents/install-info", h.handleAgentInstallInfo)
	mux.HandleFunc("GET /api/v1/agents/install.sh", h.handleAgentInstallScript)
	mux.HandleFunc("GET /api/v1/agents/download", h.handleAgentDownload)

	// Nodes & metrics
	mux.HandleFunc("GET /api/v1/nodes", h.handleListNodes)
	mux.HandleFunc("GET /api/v1/nodes/{id}", h.handleGetNode)
	mux.HandleFunc("GET /api/v1/nodes/{id}/metrics", h.handleGetNodeMetrics)
	mux.HandleFunc("POST /api/v1/nodes/{id}/control", h.handleControlNode)
	mux.HandleFunc("PUT /api/v1/nodes/{id}/metrics-alert", h.handleSetNodeMetricsAlert)
	mux.HandleFunc("POST /api/v1/nodes/{id}/logs", h.handleReadNodeLog)
	mux.HandleFunc("POST /api/v1/nodes/{id}/files", h.handleSyncNodeFile)
	mux.HandleFunc("POST /api/v1/nodes/{id}/discover-services", h.handleDiscoverNodeServices)
	mux.HandleFunc("POST /api/v1/nodes/{id}/quick-monitor", h.handleQuickMonitorServices)

	// Services & bindings
	mux.HandleFunc("GET /api/v1/services", h.handleListServices)
	mux.HandleFunc("POST /api/v1/services", h.handleCreateService)
	mux.HandleFunc("PUT /api/v1/services/{id}", h.handleUpdateService)
	mux.HandleFunc("PUT /api/v1/services/{id}/enabled", h.handleSetServiceEnabled)
	mux.HandleFunc("DELETE /api/v1/services/{id}", h.handleDeleteService)
	mux.HandleFunc("GET /api/v1/services/{id}/bindings", h.handleGetServiceBindings)
	mux.HandleFunc("PUT /api/v1/services/{id}/bindings", h.handleReplaceServiceBindings)

	// Remote tasks & real-time SSE streams
	mux.HandleFunc("POST /api/v1/tasks", h.handleCreateTask)
	mux.HandleFunc("GET /api/v1/tasks", h.handleListTasks)
	mux.HandleFunc("GET /api/v1/tasks/{id}", h.handleGetTask)
	mux.HandleFunc("POST /api/v1/tasks/{id}/cancel", h.handleCancelTask)
	mux.HandleFunc("GET /api/v1/tasks/{id}/stream", h.handleStreamTaskSSE)
	mux.HandleFunc("GET /api/v1/events/stream", h.handleStreamEventsSSE)

	// Self-healing history, runtime settings & security audit logs
	mux.HandleFunc("GET /api/v1/heal-events", h.handleListHealEvents)
	mux.HandleFunc("GET /api/v1/audit-logs", h.handleListAuditLogs)
	mux.HandleFunc("POST /api/v1/alerts/test", h.handleTestAlert)
	mux.HandleFunc("GET /api/v1/settings/metrics-alert", h.handleGetMetricsAlertSettings)
	mux.HandleFunc("PUT /api/v1/settings/metrics-alert", h.handleUpdateMetricsAlertSettings)
	mux.HandleFunc("POST /api/v1/settings/metrics-alert/reset", h.handleResetMetricsAlertSettings)

	// MCP & AI integration
	if mcpSrv != nil {
		mux.Handle("/mcp", mcpSrv)
	}
	mux.HandleFunc("GET /api/v1/ai/tools", h.handleListAITools)
	mux.HandleFunc("POST /api/v1/ai/call", h.handleCallAITool)
	mux.HandleFunc("POST /api/v1/ai/chat", h.handleAIChat)

	return h.corsMiddleware(h.tracingMiddleware(h.authMiddleware(mux)))
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Flush() {
	if fl, ok := sr.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
}

func shouldSkipTracing(method, rawPath string) bool {
	if strings.EqualFold(method, http.MethodOptions) {
		return true
	}
	p := strings.TrimSpace(rawPath)
	if len(p) > 1 {
		p = strings.TrimRight(p, "/")
	}
	switch p {
	case "/healthz", "/ping", "/readyz", "/livez", "/metrics", "/favicon.ico":
		return true
	default:
		return false
	}
}

func (h *Handler) tracingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if shouldSkipTracing(r.Method, r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		ctx := telemetry.ExtractHTTPHeaders(r.Context(), r.Header)
		ctx, span := telemetry.StartSpan(ctx, "talos-server/http", r.Method+" "+r.URL.Path, telemetry.SpanKindServer,
			telemetry.Str("http.request.method", r.Method),
			telemetry.Str("url.path", r.URL.Path),
		)
		defer span.End()

		if tid := telemetry.TraceIDFromContext(ctx); tid != "" {
			w.Header().Set("X-Trace-Id", tid)
		}
		if tp := telemetry.SpanContextFromContext(ctx).Traceparent(); tp != "" {
			w.Header().Set("traceparent", tp)
		}

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r.WithContext(ctx))

		span.SetAttributes(telemetry.Int("http.response.status_code", rec.status))
		if rec.status >= 500 {
			span.SetStatus(telemetry.StatusError, http.StatusText(rec.status))
		} else {
			span.SetStatus(telemetry.StatusOK, "")
		}
	})
}

func (h *Handler) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-API-Key, X-Caller, traceparent, tracestate")
		w.Header().Set("Access-Control-Expose-Headers", "X-Trace-Id, traceparent")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/ping", "/api/v1/agents/install.sh", "/api/v1/agents/download":
			next.ServeHTTP(w, r)
			return
		}
		expected := strings.TrimSpace(h.cfg.Security.APIKey)
		if expected == "" {
			r.Header.Del("X-Caller")
			next.ServeHTTP(w, r)
			return
		}

		provided := strings.TrimSpace(r.Header.Get("X-API-Key"))
		if provided == "" {
			auth := strings.TrimSpace(r.Header.Get("Authorization"))
			if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
				provided = strings.TrimSpace(auth[7:])
			}
		}
		if provided == "" {
			provided = strings.TrimSpace(r.URL.Query().Get("api_key"))
		}

		if subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized: invalid or missing API key")
			return
		}
		next.ServeHTTP(w, r)
	})
}
