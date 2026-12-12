package ai

import (
	"Talos/internal/server/store"
	"context"
	"encoding/json"
	"github.com/google/uuid"
	"log"
	"time"
)

type requestKey struct{}

func withRequest(ctx context.Context) (context.Context, string) {
	if id, ok := ctx.Value(requestKey{}).(string); ok {
		return ctx, id
	}
	id := uuid.NewString()
	return context.WithValue(ctx, requestKey{}, id), id
}

// Correlate requests without copying prompts, tool arguments, log contents or provider errors.
func recordOutcome(ctx context.Context, repo *store.Repo, source, actor, action, target, id string, ok bool) {
	if repo == nil {
		return
	}
	auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	detail, _ := json.Marshal(map[string]string{"request_id": id})
	entry := store.AuditLog{Source: source, Actor: actor, Action: action, Target: target, Detail: string(detail), Allowed: ok}
	if !ok {
		entry.Reason = "failed_or_denied"
	}
	if err := repo.CreateAuditLog(auditCtx, &entry); err != nil {
		log.Printf("[ai] unable to save audit for %s", id)
	}
}
