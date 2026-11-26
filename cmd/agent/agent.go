package main

import (
	"Talos/conf"
	"Talos/internal/agent"
	"Talos/internal/pkg/tz"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
)

const version = "2.0.0"

func main() {
	tz.EnsureUTC8()
	args := os.Args[1:]
	if len(args) > 0 {
		switch args[0] {
		case "version", "-v", "--version":
			fmt.Printf("talos-agent %s\n", version)
			return
		case "run":
			args = args[1:]
		}
	}

	fs := flag.NewFlagSet("talos-agent", flag.ExitOnError)
	var (
		configFile = fs.String("c", "", "path to agent.toml config file")
		confDir    = fs.String("cd", "/etc/talos", "directory containing agent.toml")
		serverAddr = fs.String("server", "", "server gRPC address (host:port)")
		localAddr  = fs.String("local", "", "local read-only HTTP status address (e.g. 127.0.0.1:50051)")
		nodeID     = fs.String("node-id", "", "override node ID")
		stateDir   = fs.String("state-dir", "", "override local state directory")
		authToken  = fs.String("token", "", "override cluster auth token")
	)
	_ = fs.Parse(args)

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	opts := conf.AgentLoadOptions{
		ConfigFile: *configFile,
		ConfDir:    *confDir,
	}
	if visited["server"] {
		opts.ServerAddr = serverAddr
	}
	if visited["local"] {
		opts.LocalAddr = localAddr
	}
	if visited["node-id"] {
		opts.NodeID = nodeID
	}
	if visited["state-dir"] {
		opts.StateDir = stateDir
	}
	if visited["token"] {
		opts.AuthToken = authToken
	}

	cfg, err := conf.LoadAgentConfig(opts)
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}

	ag, err := agent.New(cfg)
	if err != nil {
		log.Fatalf("init agent failed: %v", err)
	}

	log.Printf("Starting talos-agent v%s (node_id=%s, server=%s)", version, cfg.NodeID, cfg.ServerAddr)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := ag.Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("agent exited with error: %v", err)
	}
	log.Println("talos-agent stopped gracefully")
}
