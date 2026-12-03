package sync

import "strings"

// Supported user credential schemes (xray-core proxyman user management).
// Anything else (e.g. tuic, hysteria, wireguard) cannot be applied via Xray
// HandlerService and must be ignored locally + reported as failed/rejected.
func IsSupportedUserScheme(scheme string) bool {
	switch strings.ToLower(strings.TrimSpace(scheme)) {
	case "vless", "vmess", "trojan", "shadowsocks":
		return true
	default:
		return false
	}
}

// Supported inbound protocols for Xray AddInbound (see internal/xray/inbound.go
// buildInboundHandlerConfig). Unsupported ones (e.g. tuic) must be ignored
// locally + reported as failed/rejected instead of calling Xray RPC.
func IsSupportedInboundProtocol(protocol string) bool {
	switch strings.ToLower(strings.TrimSpace(protocol)) {
	case "vless", "vmess", "trojan", "shadowsocks":
		return true
	default:
		return false
	}
}
