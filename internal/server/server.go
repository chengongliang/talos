package server

import (
	"Talos/conf"
	"Talos/internal/pkg/executor"
	"Talos/internal/pkg/notifier"
	talospb "Talos/internal/proto"
	"Talos/internal/server/ai"
	"Talos/internal/server/api"
	"Talos/internal/server/store"
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"
)

// Server orchestrates the database repository, gRPC AgentChannel, HTTP/SSE API, MCP server, and AI diagnosis client.
type Server struct {
	cfg      *conf.ServerConf
	repo     *store.Repo
	hub      *SessionHub
	toolset  *ai.Toolset
	mcp      *ai.MCPServer
	llm      *ai.LLMClient
	router   http.Handler
	grpcAddr string
	httpAddr string
}

// New initializes all Talos Server components.
func New(cfg *conf.ServerConf) (*Server, error) {
	if cfg == nil {
		return nil, fmt.Errorf("server config is nil")
	}
	repo, err := store.Open(cfg.Database)
	if err != nil {
		return nil, err
	}
	guard, err := executor.NewCommandGuard(cfg.Security.BlockedCmdPatterns)
	if err != nil {
		_ = repo.Close()
		return nil, err
	}
	notif := notifier.New(cfg.Alert)
	hub := NewSessionHub(cfg, repo, guard, notif)
	toolset := ai.NewToolset(cfg, repo, hub)
	mcpSrv := ai.NewMCPServer(toolset)
	llmClient := ai.NewLLMClient(cfg.AI, repo, toolset)
	hub.SetAIHook(llmClient)

	router := api.NewRouter(cfg, repo, hub, toolset, mcpSrv, llmClient)

	return &Server{
		cfg:     cfg,
		repo:    repo,
		hub:     hub,
		toolset: toolset,
		mcp:     mcpSrv,
		llm:     llmClient,
		router:  router,
	}, nil
}

// Repo exposes the database repository.
func (s *Server) Repo() *store.Repo {
	return s.repo
}

// Hub exposes the SessionHub.
func (s *Server) Hub() *SessionHub {
	return s.hub
}

// HTTPAddr returns the bound HTTP listen address once Run has started listeners.
func (s *Server) HTTPAddr() string {
	return s.httpAddr
}

// GRPCAddr returns the bound gRPC listen address once Run has started listeners.
func (s *Server) GRPCAddr() string {
	return s.grpcAddr
}

// StartListeners binds both HTTP and gRPC TCP listeners (resolving :0 ephemeral ports) and starts serving asynchronously.
// Call Wait or cancel ctx to trigger graceful shutdown.
func (s *Server) Start(ctx context.Context) (wait func() error, err error) {
	grpcLn, err := net.Listen("tcp", s.cfg.GRPCAddr)
	if err != nil {
		return nil, fmt.Errorf("listen grpc %s: %w", s.cfg.GRPCAddr, err)
	}
	httpLn, err := net.Listen("tcp", s.cfg.HTTPAddr)
	if err != nil {
		_ = grpcLn.Close()
		return nil, fmt.Errorf("listen http %s: %w", s.cfg.HTTPAddr, err)
	}

	s.grpcAddr = grpcLn.Addr().String()
	s.httpAddr = httpLn.Addr().String()

	grpcSrv := grpc.NewServer()
	talospb.RegisterAgentChannelServer(grpcSrv, s.hub)

	httpSrv := &http.Server{
		Handler:           s.router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		s.hub.RunMaintenanceLoops(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Printf("[server] gRPC AgentChannel listening on %s", s.grpcAddr)
		if serveErr := grpcSrv.Serve(grpcLn); serveErr != nil {
			select {
			case errCh <- fmt.Errorf("grpc serve: %w", serveErr):
			default:
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Printf("[server] HTTP/SSE/MCP API listening on %s", s.httpAddr)
		if serveErr := httpSrv.Serve(httpLn); serveErr != nil && serveErr != http.ErrServerClosed {
			select {
			case errCh <- fmt.Errorf("http serve: %w", serveErr):
			default:
			}
		}
	}()

	wait = func() error {
		var runErr error
		select {
		case <-ctx.Done():
		case runErr = <-errCh:
		}

		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)

		stopped := make(chan struct{})
		go func() {
			grpcSrv.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(3 * time.Second):
			grpcSrv.Stop()
		}

		wg.Wait()
		_ = s.repo.Close()
		return runErr
	}
	return wait, nil
}

// Run starts the server and blocks until ctx is cancelled or a fatal listener error occurs.
func (s *Server) Run(ctx context.Context) error {
	wait, err := s.Start(ctx)
	if err != nil {
		return err
	}
	return wait()
}
