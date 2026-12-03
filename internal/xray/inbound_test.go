package xray

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/xtls/xray-core/app/proxyman"
	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	realityTransport "github.com/xtls/xray-core/transport/internet/reality"

	"github.com/qualvey/xgent/internal/model"
)

func TestManagerRealityInboundConfig(t *testing.T) {
	// 32-byte base64 URL-safe key: 43 chars
	// "mB7v5gK-x8kL0P9Q1R2S3T4U5V6W7X8Y9Z0a1b2c3d4"
	spec := &model.InboundSpec{
		Tag:         "in-443",
		Protocol:    "vless",
		Listen:      "0.0.0.0",
		Port:        443,
		Network:     "tcp",
		Security:    "reality",
		ServerNames: []string{"cdn.jsdelivr.net"},
		Dest:        "cdn.jsdelivr.net:443",
		PrivateKey:  "mB7v5gK-x8kL0P9Q1R2S3T4U5V6W7X8Y9Z0a1b2c3d4",
		ShortIDs:    []string{"abcd1234"},
	}

	cfg, err := buildInboundHandlerConfig(spec)
	if err != nil {
		t.Fatalf("buildInboundHandlerConfig failed: %v", err)
	}

	rcInst, err := cfg.ReceiverSettings.GetInstance()
	if err != nil {
		t.Fatalf("ReceiverSettings GetInstance failed: %v", err)
	}
	rc, ok := rcInst.(*proxyman.ReceiverConfig)
	if !ok || rc.StreamSettings == nil {
		t.Fatalf("expected ReceiverConfig with StreamSettings")
	}

	if rc.StreamSettings.SecurityType != "reality" {
		t.Errorf("expected security type reality, got %s", rc.StreamSettings.SecurityType)
	}

	if len(rc.StreamSettings.SecuritySettings) == 0 {
		t.Fatalf("expected reality security settings")
	}

	secInst, err := rc.StreamSettings.SecuritySettings[0].GetInstance()
	if err != nil {
		t.Fatalf("reality security settings GetInstance failed: %v", err)
	}
	realityCfg, ok := secInst.(*realityTransport.Config)
	if !ok {
		t.Fatalf("expected reality Config")
	}

	if len(realityCfg.PrivateKey) != 32 {
		t.Errorf("expected decoded 32-byte private key, got len=%d", len(realityCfg.PrivateKey))
	}
	if len(realityCfg.ShortIds) != 1 || len(realityCfg.ShortIds[0]) != 4 {
		t.Errorf("expected 1 short_id with 4 hex bytes, got %v", realityCfg.ShortIds)
	}
	if realityCfg.Dest != "cdn.jsdelivr.net:443" || realityCfg.Type != "tcp" {
		t.Errorf("expected dest cdn.jsdelivr.net:443 and type tcp, got dest=%s type=%s", realityCfg.Dest, realityCfg.Type)
	}

	// nil spec test
	if _, err := buildInboundHandlerConfig(nil); err == nil {
		t.Errorf("expected error for nil inbound spec")
	}
}

func TestManagerInboundCRUD(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	srv := grpc.NewServer()
	hSrv := newFullMockHandlerServer()
	proxymanCmd.RegisterHandlerServiceServer(srv, hSrv)

	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	defer lis.Close()

	mgr := NewManager(lis.Addr().String(), 1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := mgr.Connect(ctx); err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer mgr.Close()

	inSpec := &model.InboundSpec{
		Tag:      "in-443",
		Protocol: "vless",
		Listen:   "0.0.0.0",
		Port:     443,
		Network:  "tcp",
		Security: "reality",
		Dest:     "1.1.1.1:443",
		ShortIDs: []string{"abcd"},
	}
	if err := mgr.AddInbound(ctx, inSpec); err != nil {
		t.Fatalf("AddInbound failed: %v", err)
	}

	inList, err := mgr.ListInbounds(ctx)
	if err != nil {
		t.Fatalf("ListInbounds failed: %v", err)
	}
	if len(inList) != 1 || inList[0].Tag != "in-443" || inList[0].Port != 443 || inList[0].Protocol != "vless" {
		t.Fatalf("unexpected inbound list: %+v", inList)
	}

	if err := mgr.RemoveInbound(ctx, "in-443"); err != nil {
		t.Fatalf("RemoveInbound failed: %v", err)
	}
	inListAfter, _ := mgr.ListInbounds(ctx)
	if len(inListAfter) != 0 {
		t.Fatalf("expected 0 inbounds after remove, got %d", len(inListAfter))
	}
}
