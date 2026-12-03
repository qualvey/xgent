package xray

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	proxymanCmd "github.com/xtls/xray-core/app/proxyman/command"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	"github.com/xtls/xray-core/proxy/trojan"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vmess"

	"github.com/qualvey/xgent/internal/model"
)

func TestBuildProtoUser(t *testing.T) {
	tests := []struct {
		name       string
		user       *model.LocalUserState
		wantErr    bool
		errContain string
		verify     func(t *testing.T, u *protocol.User)
	}{
		{
			name: "VLESS valid",
			user: &model.LocalUserState{
				Email:  "user@vless",
				Scheme: "vless",
				UUID:   "a0a0a0a0-0000-0000-0000-000000000000",
				Flow:   "xtls-rprx-vision",
			},
			wantErr: false,
			verify: func(t *testing.T, u *protocol.User) {
				if u.Email != "user@vless" {
					t.Errorf("expected email user@vless, got %s", u.Email)
				}
				inst, err := u.Account.GetInstance()
				if err != nil {
					t.Fatalf("account GetInstance failed: %v", err)
				}
				acct, ok := inst.(*vless.Account)
				if !ok {
					t.Fatalf("expected *vless.Account, got %T", inst)
				}
				if acct.Id != "a0a0a0a0-0000-0000-0000-000000000000" || acct.Flow != "xtls-rprx-vision" || acct.Encryption != "none" {
					t.Errorf("vless account mismatch: %+v", acct)
				}
			},
		},
		{
			name: "VLESS missing UUID",
			user: &model.LocalUserState{
				Email:  "user@vless",
				Scheme: "vless",
			},
			wantErr:    true,
			errContain: "uuid is required for vless",
		},
		{
			name: "VMess valid",
			user: &model.LocalUserState{
				Email:  "user@vmess",
				Scheme: "vmess",
				UUID:   "b1b1b1b1-1111-1111-1111-111111111111",
			},
			wantErr: false,
			verify: func(t *testing.T, u *protocol.User) {
				if u.Email != "user@vmess" {
					t.Errorf("expected email user@vmess, got %s", u.Email)
				}
				inst, err := u.Account.GetInstance()
				if err != nil {
					t.Fatalf("account GetInstance failed: %v", err)
				}
				acct, ok := inst.(*vmess.Account)
				if !ok {
					t.Fatalf("expected *vmess.Account, got %T", inst)
				}
				if acct.Id != "b1b1b1b1-1111-1111-1111-111111111111" {
					t.Errorf("vmess account mismatch: %+v", acct)
				}
			},
		},
		{
			name: "VMess missing UUID",
			user: &model.LocalUserState{
				Email:  "user@vmess",
				Scheme: "vmess",
			},
			wantErr:    true,
			errContain: "uuid is required for vmess",
		},
		{
			name: "Trojan valid",
			user: &model.LocalUserState{
				Email:    "user@trojan",
				Scheme:   "trojan",
				Password: "supersecretpwd",
			},
			wantErr: false,
			verify: func(t *testing.T, u *protocol.User) {
				inst, err := u.Account.GetInstance()
				if err != nil {
					t.Fatalf("account GetInstance failed: %v", err)
				}
				acct, ok := inst.(*trojan.Account)
				if !ok {
					t.Fatalf("expected *trojan.Account, got %T", inst)
				}
				if acct.Password != "supersecretpwd" {
					t.Errorf("trojan account password mismatch: %s", acct.Password)
				}
			},
		},
		{
			name: "Trojan missing password",
			user: &model.LocalUserState{
				Email:  "user@trojan",
				Scheme: "trojan",
			},
			wantErr:    true,
			errContain: "password is required for trojan",
		},
		{
			name: "Shadowsocks default cipher",
			user: &model.LocalUserState{
				Email:    "user@ss",
				Scheme:   "shadowsocks",
				Password: "sspassword",
			},
			wantErr: false,
			verify: func(t *testing.T, u *protocol.User) {
				inst, err := u.Account.GetInstance()
				if err != nil {
					t.Fatalf("account GetInstance failed: %v", err)
				}
				acct, ok := inst.(*shadowsocks.Account)
				if !ok {
					t.Fatalf("expected *shadowsocks.Account, got %T", inst)
				}
				if acct.Password != "sspassword" || acct.CipherType != shadowsocks.CipherType_CHACHA20_POLY1305 {
					t.Errorf("ss default cipher mismatch: %+v", acct)
				}
			},
		},
		{
			name: "Shadowsocks custom cipher",
			user: &model.LocalUserState{
				Email:    "user@ss",
				Scheme:   "shadowsocks",
				Password: "sspassword",
				Cipher:   "aes-256-gcm",
			},
			wantErr: false,
			verify: func(t *testing.T, u *protocol.User) {
				inst, err := u.Account.GetInstance()
				if err != nil {
					t.Fatalf("account GetInstance failed: %v", err)
				}
				acct, ok := inst.(*shadowsocks.Account)
				if !ok {
					t.Fatalf("expected *shadowsocks.Account, got %T", inst)
				}
				if acct.CipherType != shadowsocks.CipherType_AES_256_GCM {
					t.Errorf("expected AES_256_GCM, got %v", acct.CipherType)
				}
			},
		},
		{
			name: "Shadowsocks missing password",
			user: &model.LocalUserState{
				Email:  "user@ss",
				Scheme: "shadowsocks",
			},
			wantErr:    true,
			errContain: "password is required for shadowsocks",
		},
		{
			name: "Unsupported scheme",
			user: &model.LocalUserState{
				Email:  "user@unknown",
				Scheme: "wireguard",
			},
			wantErr:    true,
			errContain: "unsupported protocol scheme",
		},
		{
			name:       "nil user",
			user:       nil,
			wantErr:    true,
			errContain: "user state cannot be nil",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := buildProtoUser(tt.user)
			if (err != nil) != tt.wantErr {
				t.Fatalf("buildProtoUser() error = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantErr {
				if tt.errContain != "" && err != nil && !contains(err.Error(), tt.errContain) {
					t.Errorf("expected error containing %q, got %v", tt.errContain, err)
				}
				return
			}
			if tt.verify != nil {
				tt.verify(t, got)
			}
		})
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(substr) == 0 || (len(s) > 0 && len(substr) > 0 && containsSubstr(s, substr)))
}

func containsSubstr(s, substr string) bool {
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestListInboundUsersDecode(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	srv := grpc.NewServer()
	proxymanCmd.RegisterHandlerServiceServer(srv, &mockHandlerServerWithUsers{users: []*protocol.User{
		{Email: "c_vless@x", Account: serial.ToTypedMessage(&vless.Account{Id: "uuid-1", Flow: "xtls-rprx-vision"})},
		{Email: "c_vmess@x", Account: serial.ToTypedMessage(&vmess.Account{Id: "uuid-2"})},
		{Email: "c_trojan@x", Account: serial.ToTypedMessage(&trojan.Account{Password: "secret"})},
		{Email: "c_ss@x", Account: serial.ToTypedMessage(&shadowsocks.Account{Password: "pw", CipherType: shadowsocks.CipherType_AES_256_GCM})},
		nil,                       // 脏数据必须过滤
		{Email: "", Account: nil}, // 空 email 必须过滤
		{Email: "c_broken@x"},     // 无 Account -> unknown
	}})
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

	got, err := mgr.ListInboundUsers(ctx, "in-443")
	if err != nil {
		t.Fatalf("ListInboundUsers failed: %v", err)
	}
	if len(got) != 5 {
		t.Fatalf("expected 5 users after filtering, got %d: %+v", len(got), got)
	}
	byEmail := map[string]int{}
	for i, u := range got {
		byEmail[u.Email] = i
	}
	if got[byEmail["c_vless@x"]].Scheme != "vless" || got[byEmail["c_vless@x"]].UUID != "uuid-1" ||
		got[byEmail["c_vless@x"]].Flow != "xtls-rprx-vision" {
		t.Errorf("vless decode wrong: %+v", got[byEmail["c_vless@x"]])
	}
	if got[byEmail["c_vmess@x"]].Scheme != "vmess" || got[byEmail["c_vmess@x"]].UUID != "uuid-2" {
		t.Errorf("vmess decode wrong: %+v", got[byEmail["c_vmess@x"]])
	}
	if got[byEmail["c_trojan@x"]].Scheme != "trojan" || got[byEmail["c_trojan@x"]].Password != "secret" {
		t.Errorf("trojan decode wrong: %+v", got[byEmail["c_trojan@x"]])
	}
	ss := got[byEmail["c_ss@x"]]
	if ss.Scheme != "shadowsocks" || ss.Cipher != "AES_256_GCM" {
		t.Errorf("ss decode wrong: %+v", ss)
	}
	if got[byEmail["c_broken@x"]].Scheme != "unknown" {
		t.Errorf("missing account must decode to unknown scheme: %+v", got[byEmail["c_broken@x"]])
	}

	// 未知 tag 返回空列表而非错误
	empty, err := mgr.ListInboundUsers(ctx, "in-404")
	if err != nil || len(empty) != 0 {
		t.Fatalf("unknown tag should return empty list, got %+v, err=%v", empty, err)
	}

	// nil user decode check
	nilDecoded := decodeXrayUser(nil)
	if nilDecoded.Scheme != "unknown" {
		t.Errorf("expected unknown scheme for nil user, got %s", nilDecoded.Scheme)
	}
}
