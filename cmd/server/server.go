package main

import (
	"Talos/conf"
	"Talos/internal/pkg/telemetry"
	"Talos/internal/pkg/tz"
	"Talos/internal/server"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata"
)

const version = "2.0.0"

func main() {
	tz.EnsureUTC8()
	args := os.Args[1:]
	if len(args) > 0 {
		switch args[0] {
		case "version", "-v", "--version":
			fmt.Printf("talos-server %s\n", version)
			return
		case "run":
			args = args[1:]
		}
	}

	fs := flag.NewFlagSet("talos-server", flag.ExitOnError)
	var (
		configFile = fs.String("c", "", "path to server.toml config file")
		confDir    = fs.String("cd", "/etc/talos", "directory containing server.toml")
		httpAddr   = fs.String("http", "", "HTTP/SSE/MCP listen address")
		grpcAddr   = fs.String("grpc", "", "gRPC AgentChannel listen address")
		authToken  = fs.String("token", "", "override agent-server auth token")
		apiKey     = fs.String("api-key", "", "override HTTP/MCP API key")
	)
	_ = fs.Parse(args)

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	opts := conf.ServerLoadOptions{
		ConfigFile: *configFile,
		ConfDir:    *confDir,
	}
	if visited["http"] {
		opts.HTTPAddr = httpAddr
	}
	if visited["grpc"] {
		opts.GRPCAddr = grpcAddr
	}
	if visited["token"] {
		opts.AuthToken = authToken
	}
	if visited["api-key"] {
		opts.APIKey = apiKey
	}

	cfg, err := conf.LoadServerConfig(opts)
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}

	srv, err := server.New(cfg)
	if err != nil {
		log.Fatalf("init server failed: %v", err)
	}

	telemetry.Init(telemetry.LoadConfigFromEnv("talos-server"))
	defer func() {
		sdCtx, sdCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer sdCancel()
		_ = telemetry.Shutdown(sdCtx)
	}()

	log.Printf("Starting talos-server v%s (http=%s, grpc=%s, db=%s)", version, cfg.HTTPAddr, cfg.GRPCAddr, cfg.Database.Driver)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := srv.Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("server exited with error: %v", err)
	}
	log.Println("talos-server stopped gracefully")
}
