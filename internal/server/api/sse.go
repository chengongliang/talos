package api

import (
	"Talos/internal/server/store"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

func prepareSSE(w http.ResponseWriter) (http.Flusher, bool) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return nil, false
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	return flusher, true
}

func writeSSEEvent(w http.ResponseWriter, flusher http.Flusher, eventName string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if eventName != "" {
		if _, err := fmt.Fprintf(w, "event: %s\n", eventName); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", string(b)); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func (h *Handler) handleStreamTaskSSE(w http.ResponseWriter, r *http.Request) {
	taskID := r.PathValue("id")
	history, ch, done, unsub := h.hub.SubscribeTask(taskID)
	defer unsub()

	// If no active/buffered chunks exist in memory, check persisted task execution history.
	if len(history) == 0 && !done {
		rec, err := h.repo.GetTaskExecution(r.Context(), taskID)
		if err != nil {
			if store.IsNotFound(err) && !strings.HasPrefix(taskID, "heal:") {
				writeError(w, http.StatusNotFound, "task not found")
				return
			}
		} else if rec.Status == "finished" || rec.Status == "failed" || rec.Status == "cancelled" {
			flusher, ok := prepareSSE(w)
			if !ok {
				return
			}
			if rec.Output != "" {
				for _, line := range strings.Split(rec.Output, "\n") {
					_ = writeSSEEvent(w, flusher, "stdout", store.TaskChunkEvent{
						TaskID: taskID,
						Stage:  "stdout",
						Chunk:  line,
					})
				}
			}
			_ = writeSSEEvent(w, flusher, "done", store.TaskChunkEvent{
				TaskID:     taskID,
				Stage:      rec.Status,
				ExitCode:   rec.ExitCode,
				DurationMs: rec.DurationMs,
			})
			return
		}
	}

	flusher, ok := prepareSSE(w)
	if !ok {
		return
	}

	isTerminal := func(stage string) bool {
		return stage == "finished" || stage == "failed" || stage == "cancelled"
	}

	for _, ev := range history {
		evName := ev.Stage
		if isTerminal(ev.Stage) {
			evName = "done"
		}
		if err := writeSSEEvent(w, flusher, evName, ev); err != nil {
			return
		}
		if isTerminal(ev.Stage) {
			return
		}
	}
	if done {
		return
	}

	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-keepalive.C:
			_, _ = fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		case ev, open := <-ch:
			if !open {
				return
			}
			evName := ev.Stage
			if isTerminal(ev.Stage) {
				evName = "done"
			}
			if err := writeSSEEvent(w, flusher, evName, ev); err != nil {
				return
			}
			if isTerminal(ev.Stage) {
				return
			}
		}
	}
}

func (h *Handler) handleStreamEventsSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := prepareSSE(w)
	if !ok {
		return
	}

	ch, unsub := h.hub.SubscribeEvents()
	defer unsub()

	_ = writeSSEEvent(w, flusher, "connected", map[string]any{
		"status":       "subscribed",
		"timestamp_ms": time.Now().UnixMilli(),
	})

	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-keepalive.C:
			_, _ = fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		case ev, open := <-ch:
			if !open {
				return
			}
			if err := writeSSEEvent(w, flusher, ev.Type, ev); err != nil {
				return
			}
		}
	}
}
