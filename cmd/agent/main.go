package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"xray-agent/config"
	"xray-agent/internal/client"
	agentSync "xray-agent/internal/sync"
	"xray-agent/internal/xray"
)

var (
	version = "1.0.0"
)

func main() {
	configPath := flag.String("config", "config.yaml", "Path to configuration file")
	showVersion := flag.Bool("v", false, "Show version")
	flag.Parse()

	if *showVersion {
		fmt.Printf("xray-agent version %s\n", version)
		os.Exit(0)
	}

	log.Printf("[INFO] Initializing Xray Agent v%s...", version)

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("[FATAL] Failed to load configuration: %v", err)
	}

	store, err := agentSync.NewStore(cfg.StateFile)
	if err != nil {
		log.Fatalf("[FATAL] Failed to initialize state store: %v", err)
	}

	noderClient := client.NewNoderClient(cfg)
	xrayMgr := xray.NewManager(cfg.Xray.GrpcAddr, cfg.Xray.HealthCheckSec)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initial Xray connection attempt
	initCtx, initCancel := context.WithTimeout(ctx, 3*time.Second)
	if err := xrayMgr.Connect(initCtx); err != nil {
		log.Printf("[WARN] Initial connect to Xray gRPC failed: %v (will retry in background)", err)
	} else {
		log.Printf("[INFO] Connected to Xray gRPC at %s", cfg.Xray.GrpcAddr)
	}
	initCancel()

	// Start Xray connection & crash watcher (§8.1)
	go xrayMgr.StartHealthWatcher(ctx)

	// Initialize and run sync engine
	engine := agentSync.NewEngine(cfg, noderClient, xrayMgr, store)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		log.Printf("[INFO] Received signal %v, shutting down...", sig)
		cancel()
	}()

	engine.Start(ctx)

	_ = xrayMgr.Close()
	log.Println("[INFO] Xray Agent cleanly stopped.")
}
