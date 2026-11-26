package agent

import (
	"Talos/conf"
	"Talos/internal/pkg/executor"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/google/uuid"
)

// Agent coordinates host telemetry collection, service self-healing, and server communication.
type Agent struct {
	cfg        *conf.AgentConf
	collector  *Collector
	exec       *executor.StreamExecutor
	client     *StreamClient
	supervisor *Supervisor
}

// New creates a configured Agent instance and resolves its stable NodeID.
func New(cfg *conf.AgentConf) (*Agent, error) {
	if cfg == nil {
		return nil, fmt.Errorf("agent config is nil")
	}
	if err := ensureNodeID(cfg); err != nil {
		return nil, err
	}

	guard, err := executor.NewCommandGuard(cfg.BlockedCmdPatterns)
	if err != nil {
		return nil, err
	}
	exec := executor.NewStreamExecutor(guard)
	collector := NewCollector(cfg.NodeID, cfg.HostName, cfg.Labels)
	client := NewStreamClient(cfg, collector, exec)
	supervisor := NewSupervisor(cfg.StateDir, cfg.CheckIntervalSec, exec, collector, client)
	client.AttachSupervisor(supervisor)

	return &Agent{
		cfg:        cfg,
		collector:  collector,
		exec:       exec,
		client:     client,
		supervisor: supervisor,
	}, nil
}

// Supervisor exposes the service supervisor for diagnostics/testing.
func (a *Agent) Supervisor() *Supervisor {
	return a.supervisor
}

// Connected reports whether the gRPC stream to Server is established.
func (a *Agent) Connected() bool {
	return a.client.Connected()
}

// Run starts the agent subsystems and blocks until ctx is cancelled.
func (a *Agent) Run(ctx context.Context) error {
	if err := a.supervisor.LoadPersistedServices(); err != nil {
		log.Printf("[agent] load persisted services warning: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 1)

	wg.Add(1)
	go func() {
		defer wg.Done()
		a.supervisor.Run(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		a.client.Run(ctx)
	}()

	if a.cfg.LocalAPIAddr != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := a.startLocalAPI(ctx); err != nil {
				select {
				case errCh <- err:
				default:
				}
			}
		}()
	}

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-errCh:
		runErr = err
	}

	wg.Wait()
	return runErr
}

func ensureNodeID(cfg *conf.AgentConf) error {
	if strings.TrimSpace(cfg.NodeID) != "" {
		return nil
	}
	if cfg.StateDir != "" {
		idFile := filepath.Join(cfg.StateDir, "node_id")
		if b, err := os.ReadFile(idFile); err == nil {
			if existing := strings.TrimSpace(string(b)); existing != "" {
				cfg.NodeID = existing
				return nil
			}
		}
		if err := os.MkdirAll(cfg.StateDir, 0755); err != nil {
			return fmt.Errorf("create state_dir %q: %w", cfg.StateDir, err)
		}
		generated := generateDefaultNodeID(cfg.HostName)
		if err := os.WriteFile(idFile, []byte(generated+"\n"), 0600); err != nil {
			return fmt.Errorf("persist node_id: %w", err)
		}
		cfg.NodeID = generated
		return nil
	}
	cfg.NodeID = generateDefaultNodeID(cfg.HostName)
	return nil
}

func generateDefaultNodeID(hostName string) string {
	hn := strings.TrimSpace(hostName)
	if hn == "" {
		hn, _ = os.Hostname()
	}
	if hn == "" {
		hn = "node"
	}
	return fmt.Sprintf("%s-%s", hn, uuid.NewString()[:8])
}
