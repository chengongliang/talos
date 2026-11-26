package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

func (a *Agent) startLocalAPI(ctx context.Context) error {
	if a.cfg.LocalAPIAddr == "" {
		return nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":    "ok",
			"node_id":   a.cfg.NodeID,
			"connected": a.client.Connected(),
			"version":   AgentVersion,
		})
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		metrics, _ := a.collector.CollectMetrics(r.Context(), false)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"node_id":       a.cfg.NodeID,
			"connected":     a.client.Connected(),
			"maintain_mode": a.supervisor.MaintainMode(),
			"services":      a.supervisor.Snapshot(),
			"metrics":       metrics,
		})
	})

	srv := &http.Server{
		Addr:              a.cfg.LocalAPIAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return srv.Shutdown(shutCtx)
	case err := <-errCh:
		return err
	}
}
