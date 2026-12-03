package xray

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"

	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	"github.com/xtls/xray-core/app/router"
	routerCmd "github.com/xtls/xray-core/app/router/command"
	statsCmd "github.com/xtls/xray-core/app/stats/command"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/core"
)

type mockHandlerServer struct {
	proxymanCmd.UnimplementedHandlerServiceServer
}

func (s *mockHandlerServer) ListInbounds(ctx context.Context, req *proxymanCmd.ListInboundsRequest) (*proxymanCmd.ListInboundsResponse, error) {
	return &proxymanCmd.ListInboundsResponse{}, nil
}

type mockStatsServer struct {
	statsCmd.UnimplementedStatsServiceServer
	uptime atomic.Uint32
}

func (s *mockStatsServer) GetSysStats(ctx context.Context, req *statsCmd.SysStatsRequest) (*statsCmd.SysStatsResponse, error) {
	return &statsCmd.SysStatsResponse{
		Uptime: s.uptime.Load(),
	}, nil
}

func (s *mockStatsServer) QueryStats(ctx context.Context, req *statsCmd.QueryStatsRequest) (*statsCmd.QueryStatsResponse, error) {
	return &statsCmd.QueryStatsResponse{
		Stat: []*statsCmd.Stat{
			{Name: "user>>>test@example.com>>>traffic>>>downlink", Value: 1024},
			{Name: "user>>>test@example.com>>>traffic>>>uplink", Value: 2048},
		},
	}, nil
}

func startMockGRPCServer(t *testing.T, initialUptime uint32) (string, *grpc.Server, *mockStatsServer, func()) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on random port: %v", err)
	}

	s := grpc.NewServer()
	proxymanCmd.RegisterHandlerServiceServer(s, &mockHandlerServer{})
	statsSrv := &mockStatsServer{}
	statsSrv.uptime.Store(initialUptime)
	statsCmd.RegisterStatsServiceServer(s, statsSrv)

	go func() {
		_ = s.Serve(lis)
	}()

	addr := lis.Addr().String()
	cleanup := func() {
		s.Stop()
		_ = lis.Close()
	}

	return addr, s, statsSrv, cleanup
}

type mockHandlerServerWithUsers struct {
	proxymanCmd.UnimplementedHandlerServiceServer
	users []*protocol.User
}

func (s *mockHandlerServerWithUsers) ListInbounds(ctx context.Context, req *proxymanCmd.ListInboundsRequest) (*proxymanCmd.ListInboundsResponse, error) {
	return &proxymanCmd.ListInboundsResponse{}, nil
}

func (s *mockHandlerServerWithUsers) GetInboundUsers(ctx context.Context, req *proxymanCmd.GetInboundUserRequest) (*proxymanCmd.GetInboundUserResponse, error) {
	if req.GetTag() != "in-443" {
		return &proxymanCmd.GetInboundUserResponse{}, nil
	}
	return &proxymanCmd.GetInboundUserResponse{Users: s.users}, nil
}

type fullMockHandlerServer struct {
	proxymanCmd.UnimplementedHandlerServiceServer
	mu        sync.Mutex
	inbounds  map[string]*core.InboundHandlerConfig
	outbounds map[string]*core.OutboundHandlerConfig
}

func newFullMockHandlerServer() *fullMockHandlerServer {
	return &fullMockHandlerServer{
		inbounds:  make(map[string]*core.InboundHandlerConfig),
		outbounds: make(map[string]*core.OutboundHandlerConfig),
	}
}

func (s *fullMockHandlerServer) AddInbound(ctx context.Context, req *proxymanCmd.AddInboundRequest) (*proxymanCmd.AddInboundResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inbounds[req.Inbound.Tag] = req.Inbound
	return &proxymanCmd.AddInboundResponse{}, nil
}

func (s *fullMockHandlerServer) RemoveInbound(ctx context.Context, req *proxymanCmd.RemoveInboundRequest) (*proxymanCmd.RemoveInboundResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.inbounds, req.Tag)
	return &proxymanCmd.RemoveInboundResponse{}, nil
}

func (s *fullMockHandlerServer) ListInbounds(ctx context.Context, req *proxymanCmd.ListInboundsRequest) (*proxymanCmd.ListInboundsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*core.InboundHandlerConfig
	for _, in := range s.inbounds {
		list = append(list, in)
	}
	return &proxymanCmd.ListInboundsResponse{Inbounds: list}, nil
}

func (s *fullMockHandlerServer) AddOutbound(ctx context.Context, req *proxymanCmd.AddOutboundRequest) (*proxymanCmd.AddOutboundResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outbounds[req.Outbound.Tag] = req.Outbound
	return &proxymanCmd.AddOutboundResponse{}, nil
}

func (s *fullMockHandlerServer) RemoveOutbound(ctx context.Context, req *proxymanCmd.RemoveOutboundRequest) (*proxymanCmd.RemoveOutboundResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.outbounds, req.Tag)
	return &proxymanCmd.RemoveOutboundResponse{}, nil
}

func (s *fullMockHandlerServer) ListOutbounds(ctx context.Context, req *proxymanCmd.ListOutboundsRequest) (*proxymanCmd.ListOutboundsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*core.OutboundHandlerConfig
	for _, out := range s.outbounds {
		list = append(list, out)
	}
	return &proxymanCmd.ListOutboundsResponse{Outbounds: list}, nil
}

type fullMockRoutingServer struct {
	routerCmd.UnimplementedRoutingServiceServer
	mu    sync.Mutex
	rules map[string]*routerCmd.ListRuleItem
}

func newFullMockRoutingServer() *fullMockRoutingServer {
	return &fullMockRoutingServer{
		rules: make(map[string]*routerCmd.ListRuleItem),
	}
}

func (s *fullMockRoutingServer) AddRule(ctx context.Context, req *routerCmd.AddRuleRequest) (*routerCmd.AddRuleResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst, err := req.Config.GetInstance()
	if err == nil {
		if rule, ok := inst.(*router.RoutingRule); ok {
			s.rules[rule.RuleTag] = &routerCmd.ListRuleItem{
				RuleTag: rule.RuleTag,
				Tag:     rule.GetTag(),
			}
		}
	}
	return &routerCmd.AddRuleResponse{}, nil
}

func (s *fullMockRoutingServer) RemoveRule(ctx context.Context, req *routerCmd.RemoveRuleRequest) (*routerCmd.RemoveRuleResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.rules, req.RuleTag)
	return &routerCmd.RemoveRuleResponse{}, nil
}

func (s *fullMockRoutingServer) ListRule(ctx context.Context, req *routerCmd.ListRuleRequest) (*routerCmd.ListRuleResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*routerCmd.ListRuleItem
	for _, r := range s.rules {
		list = append(list, r)
	}
	return &routerCmd.ListRuleResponse{Rules: list}, nil
}
