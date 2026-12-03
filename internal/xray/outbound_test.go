package xray

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	"github.com/xtls/xray-core/proxy/socks"

	"github.com/qualvey/xgent/internal/model"
)

func TestManagerOutboundAuthAndShadowsocks(t *testing.T) {
	// 1. SOCKS with auth
	socksSpec := &model.OutboundSpec{
		Tag:           "landing-hk",
		Protocol:      "socks",
		ServerAddress: "10.0.0.2",
		ServerPort:    1080,
		Username:      "myuser",
		Password:      "mypassword",
	}

	cfg, err := buildOutboundHandlerConfig(socksSpec)
	if err != nil {
		t.Fatalf("buildOutboundHandlerConfig for socks failed: %v", err)
	}
	proxyInst, err := cfg.ProxySettings.GetInstance()
	if err != nil {
		t.Fatalf("ProxySettings GetInstance failed: %v", err)
	}
	socksClient, ok := proxyInst.(*socks.ClientConfig)
	if !ok || socksClient.Server == nil || socksClient.Server.User == nil {
		t.Fatalf("expected socks ClientConfig with user credentials")
	}

	// 2. Shadowsocks
	ssSpec := &model.OutboundSpec{
		Tag:           "landing-ss",
		Protocol:      "shadowsocks",
		ServerAddress: "1.2.3.4",
		ServerPort:    8388,
		Password:      "sspass",
		Cipher:        "chacha20-poly1305",
	}

	ssCfg, err := buildOutboundHandlerConfig(ssSpec)
	if err != nil {
		t.Fatalf("buildOutboundHandlerConfig for shadowsocks failed: %v", err)
	}
	ssInst, err := ssCfg.ProxySettings.GetInstance()
	if err != nil {
		t.Fatalf("ss ProxySettings GetInstance failed: %v", err)
	}
	ssClient, ok := ssInst.(*shadowsocks.ClientConfig)
	if !ok || ssClient.Server == nil || ssClient.Server.User == nil {
		t.Fatalf("expected shadowsocks ClientConfig with server and user")
	}
	if ssClient.Server.Address.AsAddress().String() != "1.2.3.4" || ssClient.Server.Port != 8388 {
		t.Errorf("ss endpoint mismatch: %+v", ssClient.Server)
	}

	// 3. Nil spec test
	if _, err := buildOutboundHandlerConfig(nil); err == nil {
		t.Errorf("expected error for nil outbound spec")
	}
}

func TestManagerOutboundCRUD(t *testing.T) {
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

	outSpec := &model.OutboundSpec{
		Tag:           "landing-hk",
		Protocol:      "socks",
		ServerAddress: "192.168.1.100",
		ServerPort:    1080,
	}
	if err := mgr.AddOutbound(ctx, outSpec); err != nil {
		t.Fatalf("AddOutbound failed: %v", err)
	}

	outList, err := mgr.ListOutbounds(ctx)
	if err != nil {
		t.Fatalf("ListOutbounds failed: %v", err)
	}
	if len(outList) != 1 || outList[0].Tag != "landing-hk" || outList[0].Protocol != "socks" || outList[0].ServerAddress != "192.168.1.100" || outList[0].ServerPort != 1080 {
		t.Fatalf("unexpected outbound list: %+v", outList)
	}

	// Add Shadowsocks outbound and verify ListOutbounds decodes server address and port
	ssSpec := &model.OutboundSpec{
		Tag:           "landing-ss",
		Protocol:      "shadowsocks",
		ServerAddress: "1.2.3.4",
		ServerPort:    8388,
		Password:      "pass123",
	}
	if err := mgr.AddOutbound(ctx, ssSpec); err != nil {
		t.Fatalf("AddOutbound shadowsocks failed: %v", err)
	}

	outList2, err := mgr.ListOutbounds(ctx)
	if err != nil {
		t.Fatalf("ListOutbounds failed: %v", err)
	}
	if len(outList2) != 2 {
		t.Fatalf("expected 2 outbounds, got %d", len(outList2))
	}
	var foundSS bool
	for _, o := range outList2 {
		if o.Tag == "landing-ss" {
			foundSS = true
			if o.Protocol != "shadowsocks" || o.ServerAddress != "1.2.3.4" || o.ServerPort != 8388 {
				t.Fatalf("shadowsocks outbound decode mismatch: %+v", o)
			}
		}
	}
	if !foundSS {
		t.Fatalf("landing-ss not found in outbounds: %+v", outList2)
	}

	if err := mgr.RemoveOutbound(ctx, "landing-hk"); err != nil {
		t.Fatalf("RemoveOutbound failed: %v", err)
	}
	if err := mgr.RemoveOutbound(ctx, "landing-ss"); err != nil {
		t.Fatalf("RemoveOutbound failed: %v", err)
	}
	outListAfter, _ := mgr.ListOutbounds(ctx)
	if len(outListAfter) != 0 {
		t.Fatalf("expected 0 outbounds after remove, got %d", len(outListAfter))
	}
}
