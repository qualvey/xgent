package xray

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	statsCmd "github.com/xtls/xray-core/app/stats/command"
)

func TestHealthWatcherUptimeResetRecovery(t *testing.T) {
	addr, _, statsSrv, cleanup := startMockGRPCServer(t, 200)
	defer cleanup()

	mgr := NewManager(addr, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Connect(ctx); err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer mgr.Close()

	var reconnected atomic.Int32
	mgr.RegisterOnReconnect(func() {
		reconnected.Add(1)
	})

	go mgr.StartHealthWatcher(ctx)

	// Wait for first health check to establish baseline uptime (200s)
	time.Sleep(1200 * time.Millisecond)

	if reconnected.Load() != 0 {
		t.Fatalf("expected 0 reconnects before uptime reset, got %d", reconnected.Load())
	}

	// Simulate Xray restart: process uptime drops from 200s to 1s
	statsSrv.uptime.Store(1)

	// Wait for health check to detect restart and trigger callback
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if reconnected.Load() > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	if reconnected.Load() == 0 {
		t.Errorf("expected onReconnect to be triggered after uptime reset, but was not")
	}
}

func TestHealthWatcherServerRestartRecovery(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	addr := lis.Addr().String()

	var mu sync.Mutex
	srv := grpc.NewServer()
	proxymanCmd.RegisterHandlerServiceServer(srv, &mockHandlerServer{})
	statsSrv := &mockStatsServer{}
	statsSrv.uptime.Store(50)
	statsCmd.RegisterStatsServiceServer(srv, statsSrv)

	go func() {
		_ = srv.Serve(lis)
	}()

	mgr := NewManager(addr, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Connect(ctx); err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer mgr.Close()

	var reconnected atomic.Int32
	mgr.RegisterOnReconnect(func() {
		reconnected.Add(1)
	})

	go mgr.StartHealthWatcher(ctx)

	time.Sleep(500 * time.Millisecond)

	// Stop server to simulate crash/restart
	mu.Lock()
	srv.Stop()
	_ = lis.Close()
	mu.Unlock()

	time.Sleep(300 * time.Millisecond)

	// Restart server on same port
	newLis, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("failed to re-listen on %s: %v", addr, err)
	}
	defer newLis.Close()

	newSrv := grpc.NewServer()
	proxymanCmd.RegisterHandlerServiceServer(newSrv, &mockHandlerServer{})
	statsCmd.RegisterStatsServiceServer(newSrv, statsSrv)
	defer newSrv.Stop()

	go func() {
		_ = newSrv.Serve(newLis)
	}()

	// Wait for health watcher to recover and trigger onReconnect callback
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if reconnected.Load() > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	if reconnected.Load() == 0 {
		t.Errorf("expected onReconnect callback to be triggered after server recovery")
	}
}

func TestHealthWatcherRapidContextCancel(t *testing.T) {
	addr, _, _, cleanup := startMockGRPCServer(t, 100)
	defer cleanup()

	mgr := NewManager(addr, 1)
	ctx, cancel := context.WithCancel(context.Background())

	if err := mgr.Connect(ctx); err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer mgr.Close()

	// Launch health watcher and cancel context immediately
	done := make(chan struct{})
	go func() {
		mgr.StartHealthWatcher(ctx)
		close(done)
	}()

	cancel()

	select {
	case <-done:
		// Succeeded in exiting cleanly
	case <-time.After(2 * time.Second):
		t.Fatalf("StartHealthWatcher did not terminate promptly upon context cancellation")
	}
}
