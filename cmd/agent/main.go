package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/qualvey/xgent/config"
	"github.com/qualvey/xgent/internal/client"
	"github.com/qualvey/xgent/internal/logger"
	"github.com/qualvey/xgent/internal/model"
	agentSync "github.com/qualvey/xgent/internal/sync"
	"github.com/qualvey/xgent/internal/xray"
)

var (
	version   = "1.0.0"
	commit    = "dev"
	buildTime = "unknown"
)

func main() {
	configPath := flag.String("config", "config.yaml", "Path to configuration file")
	showVersion := flag.Bool("v", false, "Show version")
	queryUsers := flag.Bool("q", false, "Query Xray user info from RPC for configured endpoints")
	flag.Parse()

	if *showVersion {
		fmt.Printf("xray-agent version %s (commit %s, built %s)\n", version, commit, buildTime)
		os.Exit(0)
	}

	if *queryUsers {
		cfg, err := config.ReadConfig(*configPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "failed to load configuration from %s: %v\n", *configPath, err)
			os.Exit(1)
		}
		if err := runQueryUsers(cfg); err != nil {
			fmt.Fprintf(os.Stderr, "query failed: %v\n", err)
			os.Exit(1)
		}
		return
	}

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load configuration from %s: %v\n", *configPath, err)
		os.Exit(1)
	}

	// Initialize structured logger per spec §9.1
	logger.InitLogger(cfg.AgentID, cfg.Log)

	slog.Info("initializing xray agent",
		slog.String("version", version),
		slog.String("commit", commit),
		slog.String("build_time", buildTime),
		slog.String("hostname", cfg.Hostname),
		slog.String("log_level", cfg.Log.Level),
		slog.String("log_format", cfg.Log.Format),
	)

	// Supervisor: guarantee xray binary + base config + running process
	// before any gRPC traffic. Fail-fast so systemd retries.
	supervisor := xray.NewSupervisor(cfg.Xray)
	supCtx, supCancel := context.WithTimeout(context.Background(), 5*time.Minute)
	if err := supervisor.Ensure(supCtx); err != nil {
		supCancel()
		slog.Error("xray supervisor ensure failed, exiting for systemd retry", slog.Any("error", err))
		os.Exit(1)
	}
	supCancel()

	store, err := agentSync.NewStore(cfg.StateFile)
	if err != nil {
		slog.Error("failed to initialize state store", slog.String("state_file", cfg.StateFile), slog.Any("error", err))
		os.Exit(1)
	}

	noderClient := client.NewNoderClient(cfg)
	xrayMgr := xray.NewManager(cfg.Xray.GrpcAddr, cfg.Xray.HealthCheckSec)
	// gRPC 不通 → 先 restart xray 再触发 ReapplyAll（后台 watcher 内）。
	xrayMgr.SetRestartFunc(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := supervisor.Restart(ctx); err != nil {
			slog.Warn("supervisor restart xray failed", slog.Any("error", err))
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initial Xray connection attempt
	initCtx, initCancel := context.WithTimeout(ctx, 3*time.Second)
	if err := xrayMgr.Connect(initCtx); err != nil {
		slog.Warn("initial connect to xray grpc failed, will retry in background",
			slog.String("grpc_addr", cfg.Xray.GrpcAddr),
			slog.Any("error", err),
		)
	} else {
		slog.Info("connected to xray grpc", slog.String("grpc_addr", cfg.Xray.GrpcAddr))
	}
	initCancel()

	// Initialize sync engine (which registers OnReconnect handler)
	engine := agentSync.NewEngine(cfg, noderClient, xrayMgr, store)

	// Start Xray connection & crash watcher (§8.1)
	go xrayMgr.StartHealthWatcher(ctx)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		slog.Info("received signal, shutting down gracefully", slog.String("signal", sig.String()))
		cancel()
	}()

	engine.Start(ctx)

	_ = xrayMgr.Close()
	slog.Info("xray agent cleanly stopped")
}

type queryInboundUsers struct {
	InboundTag string               `json:"inbound_tag"`
	Users      []model.XrayUserInfo `json:"users"`
}

func runQueryUsers(cfg *config.Config) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	xrayMgr := xray.NewManager(cfg.Xray.GrpcAddr, cfg.Xray.HealthCheckSec)
	if err := xrayMgr.Connect(ctx); err != nil {
		return fmt.Errorf("connect xray grpc %s: %w", cfg.Xray.GrpcAddr, err)
	}
	defer func() { _ = xrayMgr.Close() }()

	tags := make([]string, 0, len(cfg.Endpoints))
	seen := make(map[string]struct{}, len(cfg.Endpoints))
	for _, ep := range cfg.Endpoints {
		if ep.InboundTag == "" {
			continue
		}
		if _, ok := seen[ep.InboundTag]; ok {
			continue
		}
		seen[ep.InboundTag] = struct{}{}
		tags = append(tags, ep.InboundTag)
	}

	if len(tags) == 0 {
		inbounds, err := xrayMgr.ListInbounds(ctx)
		if err != nil {
			return fmt.Errorf("list inbounds: %w", err)
		}
		for _, ib := range inbounds {
			if ib.Tag == "" {
				continue
			}
			if _, ok := seen[ib.Tag]; ok {
				continue
			}
			seen[ib.Tag] = struct{}{}
			tags = append(tags, ib.Tag)
		}
	}

	results := make([]queryInboundUsers, 0, len(tags))
	for _, tag := range tags {
		users, err := xrayMgr.ListInboundUsers(ctx, tag)
		if err != nil {
			return fmt.Errorf("list users for inbound %s: %w", tag, err)
		}
		if users == nil {
			users = []model.XrayUserInfo{}
		}
		results = append(results, queryInboundUsers{
			InboundTag: tag,
			Users:      users,
		})
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(results)
}
