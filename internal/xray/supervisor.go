package xray

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/qualvey/xgent/config"
)

const (
	DefaultXrayVersion = "v26.11.9"
	DefaultBinPath     = "/usr/local/bin/xray"

	SystemdConfigPath = "/usr/local/etc/xray/config.json"
	OpenRCConfigPath  = "/etc/xray/config.json"

	SystemdUnitPath = "/etc/systemd/system/xray.service"
	OpenRCInitPath  = "/etc/init.d/xray"

	xrayDownloadBase = "https://github.com/XTLS/Xray-core/releases/download"
	xrayInstallURL   = "https://github.com/XTLS/Xray-install/raw/main/install-release.sh"
)

type ServiceManager string

const (
	ManagerSystemd ServiceManager = "systemd"
	ManagerOpenRC  ServiceManager = "openrc"
	ManagerNone    ServiceManager = "none"
)

// DetectServiceManager mirrors shellx/xray.sh dispatch order:
// rc-service present -> OpenRC, else systemctl present -> systemd.
func DetectServiceManager() ServiceManager {
	if _, err := exec.LookPath("rc-service"); err == nil {
		return ManagerOpenRC
	}
	if _, err := exec.LookPath("systemctl"); err == nil {
		return ManagerSystemd
	}
	return ManagerNone
}

type Supervisor struct {
	cfg config.XrayConfig
	mu  sync.Mutex
	cmd *exec.Cmd
}

func NewSupervisor(cfg config.XrayConfig) *Supervisor {
	return &Supervisor{cfg: cfg}
}

func (s *Supervisor) ResolveBinPath() string {
	if s.cfg.BinPath != "" {
		return s.cfg.BinPath
	}
	return DefaultBinPath
}

func (s *Supervisor) ResolveConfigPath() string {
	if s.cfg.ConfigPath != "" {
		return s.cfg.ConfigPath
	}
	if DetectServiceManager() == ManagerOpenRC {
		return OpenRCConfigPath
	}
	return SystemdConfigPath
}

func (s *Supervisor) ResolveVersion() string {
	v := strings.TrimSpace(s.cfg.Version)
	if v == "" {
		return DefaultXrayVersion
	}
	if !strings.HasPrefix(v, "v") {
		return "v" + v
	}
	return v
}

func (s *Supervisor) AutoInstallEnabled() bool {
	if s.cfg.AutoInstall == nil {
		return true
	}
	return *s.cfg.AutoInstall
}

func (s *Supervisor) grpcHostPort() (string, int) {
	addr := strings.TrimSpace(s.cfg.GrpcAddr)
	if addr == "" {
		return "127.0.0.1", 8900
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "127.0.0.1", 8900
	}
	if host == "" {
		host = "127.0.0.1"
	}
	p, err := strconv.Atoi(portStr)
	if err != nil || p <= 0 || p > 65535 {
		return host, 8900
	}
	return host, p
}

// Ensure guarantees binary + base config + running process, in that order.
func (s *Supervisor) Ensure(ctx context.Context) error {
	if s.AutoInstallEnabled() {
		if err := s.EnsureBinary(ctx); err != nil {
			return fmt.Errorf("ensure xray binary: %w", err)
		}
	} else {
		slog.Info("xray auto_install disabled, skipping binary install")
	}
	if err := s.EnsureBaseConfig(); err != nil {
		return fmt.Errorf("ensure xray base config: %w", err)
	}
	if err := s.EnsureRunning(ctx); err != nil {
		return fmt.Errorf("ensure xray running: %w", err)
	}
	return nil
}

func normalizeVersion(v string) string {
	v = strings.TrimSpace(v)
	v = strings.TrimPrefix(v, "v")
	return "v" + v
}

var xrayVersionRe = regexp.MustCompile(`(?i)xray[^\d]*([\d]+\.[\d]+\.[\d]+)`)

// InstalledVersion runs `xray version` and extracts the semver.
func (s *Supervisor) InstalledVersion() (string, error) {
	bin := s.ResolveBinPath()
	if _, err := os.Stat(bin); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, bin, "version").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("run %s version: %w: %s", bin, err, strings.TrimSpace(string(out)))
	}
	m := xrayVersionRe.FindStringSubmatch(string(out))
	if len(m) < 2 {
		return "", fmt.Errorf("cannot parse version from: %q", strings.TrimSpace(string(out)))
	}
	return normalizeVersion(m[1]), nil
}

// EnsureBinary installs or upgrades xray when missing or version-mismatched.
func (s *Supervisor) EnsureBinary(ctx context.Context) error {
	want := normalizeVersion(s.ResolveVersion())
	got, err := s.InstalledVersion()
	if err == nil && got == want {
		slog.Info("xray binary version matched", slog.String("version", got))
		return nil
	}
	if err != nil {
		slog.Info("xray binary missing or unreadable, installing",
			slog.String("want", want), slog.Any("error", err))
	} else {
		slog.Info("xray version mismatch, reinstalling",
			slog.String("want", want), slog.String("got", got))
	}
	switch DetectServiceManager() {
	case ManagerOpenRC:
		return s.installOpenRC(ctx, want)
	default:
		return s.installSystemd(ctx, want)
	}
}

func openRCZipArch() (string, error) {
	switch runtime.GOARCH {
	case "amd64":
		return "64", nil
	case "386":
		return "32", nil
	case "arm64":
		return "arm64-v8a", nil
	case "arm":
		return "arm32-v7a", nil
	default:
		return "", fmt.Errorf("unsupported arch for openrc install: %s", runtime.GOARCH)
	}
}

func downloadFile(ctx context.Context, url, dest string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 120 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download %s: http %s", url, resp.Status)
	}
	f, err := os.Create(dest)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err := io.Copy(f, resp.Body); err != nil {
		return err
	}
	return nil
}

var hex64Re = regexp.MustCompile(`[a-fA-F0-9]{64}`)

func verifyZipDigest(zipPath, dgstPath string) error {
	dgstBytes, err := os.ReadFile(dgstPath)
	if err != nil {
		return fmt.Errorf("read dgst: %w", err)
	}
	m := hex64Re.Find(dgstBytes)
	if m == nil {
		return fmt.Errorf("no sha256 found in dgst file")
	}
	want := strings.ToLower(string(m))
	h := sha256.New()
	f, err := os.Open(zipPath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if got != want {
		return fmt.Errorf("sha256 mismatch: got %s want %s", got, want)
	}
	return nil
}

func extractXrayFromZip(zipPath, dest string) error {
	r, err := zip.OpenReader(zipPath)
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	for _, f := range r.File {
		if f.Name != "xray" && !strings.HasSuffix(f.Name, "/xray") {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		out, err := os.OpenFile(dest, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
		if err != nil {
			_ = rc.Close()
			return err
		}
		_, copyErr := io.Copy(out, rc)
		_ = rc.Close()
		_ = out.Close()
		if copyErr != nil {
			return copyErr
		}
		if err := os.Chmod(dest, 0o755); err != nil {
			return err
		}
		return nil
	}
	return fmt.Errorf("xray binary not found in %s", zipPath)
}

const openRCInitScript = `#!/sbin/openrc-run

name="xray"
description="xray service"
command="/usr/local/bin/xray"
command_args="run -config /etc/xray/config.json"
command_background=true
pidfile="/run/xray.pid"
directory="/etc/xray"

depend() {
    need net
    after network-online
}
`

func (s *Supervisor) installOpenRC(ctx context.Context, version string) error {
	zipArch, err := openRCZipArch()
	if err != nil {
		return err
	}
	base := "/tmp"
	if st, err := os.Stat("/dev/shm"); err == nil && st.IsDir() {
		base = "/dev/shm"
	}
	tmp, err := os.MkdirTemp(base, "xray-install-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()

	zipURL := fmt.Sprintf("%s/%s/Xray-linux-%s.zip", xrayDownloadBase, version, zipArch)
	zipPath := filepath.Join(tmp, "xray.zip")
	dgstPath := zipPath + ".dgst"
	slog.Info("downloading xray (openrc)", slog.String("url", zipURL))
	if err := downloadFile(ctx, zipURL, zipPath); err != nil {
		return err
	}
	if err := downloadFile(ctx, zipURL+".dgst", dgstPath); err != nil {
		return err
	}
	if err := verifyZipDigest(zipPath, dgstPath); err != nil {
		return err
	}
	binTmp := filepath.Join(tmp, "xray")
	if err := extractXrayFromZip(zipPath, binTmp); err != nil {
		return err
	}
	binPath := s.ResolveBinPath()
	if err := os.MkdirAll(filepath.Dir(binPath), 0o755); err != nil {
		return err
	}
	data, err := os.ReadFile(binTmp)
	if err != nil {
		return err
	}
	if err := os.WriteFile(binPath, data, 0o755); err != nil {
		return fmt.Errorf("install xray to %s (need root?): %w", binPath, err)
	}
	_ = os.Chmod(binPath, 0o755)

	for _, d := range []string{"/etc/xray", "/var/log/xray"} {
		_ = os.MkdirAll(d, 0o755)
	}
	if _, err := os.Stat(OpenRCInitPath); os.IsNotExist(err) {
		if err := os.WriteFile(OpenRCInitPath, []byte(openRCInitScript), 0o755); err != nil {
			slog.Warn("write openrc init script failed", slog.Any("error", err))
		} else {
			_ = os.Chmod(OpenRCInitPath, 0o755)
		}
	}
	if _, err := exec.LookPath("rc-update"); err == nil {
		_ = exec.CommandContext(ctx, "rc-update", "add", "xray", "default").Run()
	}
	slog.Info("xray installed (openrc)", slog.String("version", version), slog.String("bin", binPath))
	return nil
}

func (s *Supervisor) installSystemd(ctx context.Context, version string) error {
	base := "/tmp"
	if st, err := os.Stat("/dev/shm"); err == nil && st.IsDir() {
		base = "/dev/shm"
	}
	tmp, err := os.MkdirTemp(base, "xray-install-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	scriptPath := filepath.Join(tmp, "install-release.sh")
	dlCtx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	slog.Info("downloading xray install script", slog.String("url", xrayInstallURL))
	if err := downloadFile(dlCtx, xrayInstallURL, scriptPath); err != nil {
		return err
	}
	args := []string{scriptPath, "install"}
	if version != "" {
		args = append(args, "--version", version)
	}
	cmd := withRoot(ctx, "bash", args...)
	out, err := cmd.CombinedOutput()
	slog.Info("xray official install finished", slog.String("output_tail", tailLines(string(out), 20)))
	if err != nil {
		return fmt.Errorf("install-release.sh failed: %w: %s", err, tailLines(string(out), 40))
	}
	return nil
}

func tailLines(s string, n int) string {
	lines := strings.Split(s, "\n")
	if len(lines) <= n {
		return s
	}
	return strings.Join(lines[len(lines)-n:], "\n")
}

func withRoot(ctx context.Context, name string, args ...string) *exec.Cmd {
	if os.Geteuid() != 0 {
		if sudo, err := exec.LookPath("sudo"); err == nil {
			full := append([]string{name}, args...)
			return exec.CommandContext(ctx, sudo, full...)
		}
	}
	return exec.CommandContext(ctx, name, args...)
}

// ---- base config ----

func (s *Supervisor) baseTemplate() map[string]any {
	_, port := s.grpcHostPort()
	return map[string]any{
		"log": map[string]any{
			"loglevel": "warning",
			"access":   "/var/log/xray/xray.log",
			"error":    "/var/log/xray/xray.log",
		},
		"api": map[string]any{
			"tag":      "api",
			"services": []any{"HandlerService", "StatsService"},
		},
		"stats": map[string]any{},
		"policy": map[string]any{
			"levels": map[string]any{
				"0": map[string]any{
					"statsUserUplink":   true,
					"statsUserDownlink": true,
				},
			},
			"system": map[string]any{
				"statsInboundUplink":    true,
				"statsInboundDownlink":  true,
				"statsOutboundUplink":   true,
				"statsOutboundDownlink": true,
			},
		},
		"inbounds": []any{
			map[string]any{
				"listen":   "127.0.0.1",
				"port":     port,
				"protocol": "dokodemo-door",
				"settings": map[string]any{"address": "127.0.0.1"},
				"tag":      "api",
			},
		},
		"outbounds": []any{
			map[string]any{"protocol": "freedom", "tag": "direct"},
		},
		"routing": map[string]any{
			"domainStrategy": "AsIs",
			"rules": []any{
				map[string]any{
					"type":        "field",
					"inboundTag":  []any{"api"},
					"outboundTag": "api",
				},
			},
		},
	}
}

// EnsureBaseConfig writes the template when missing, otherwise merges missing
// api/stats/policy/dokodemo-door/routing pieces without touching business inbounds.
func (s *Supervisor) EnsureBaseConfig() error {
	path := s.ResolveConfigPath()
	if _, err := os.Stat(path); os.IsNotExist(err) {
		tpl := s.baseTemplate()
		if err := writeJSONFile(path, tpl); err != nil {
			return err
		}
		slog.Info("wrote xray base config", slog.String("path", path))
		s.fixPermissions(path)
		return nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var cfg map[string]any
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	if cfg == nil {
		cfg = map[string]any{}
	}
	changed := mergeBaseConfig(cfg, s.grpcHostPortPort())
	if !changed {
		return nil
	}
	if err := writeJSONFile(path, cfg); err != nil {
		return err
	}
	slog.Info("patched xray base config (non-destructive)", slog.String("path", path))
	s.fixPermissions(path)
	return nil
}

func (s *Supervisor) grpcHostPortPort() int {
	_, p := s.grpcHostPort()
	return p
}

func writeJSONFile(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o640); err != nil {
		return fmt.Errorf("write %s (need root?): %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func asMap(v any) (map[string]any, bool) {
	m, ok := v.(map[string]any)
	return m, ok
}

func mergeBaseConfig(cfg map[string]any, apiPort int) bool {
	changed := false

	// api.services must contain HandlerService + StatsService
	api, _ := asMap(cfg["api"])
	if api == nil {
		api = map[string]any{}
		cfg["api"] = api
		changed = true
	}
	if api["tag"] != "api" {
		api["tag"] = "api"
		changed = true
	}
	svcs := toStringSet(api["services"])
	if !svcs["HandlerService"] || !svcs["StatsService"] {
		api["services"] = []any{"HandlerService", "StatsService"}
		changed = true
	}

	// stats{}
	if st, ok := asMap(cfg["stats"]); !ok || st == nil {
		cfg["stats"] = map[string]any{}
		changed = true
	}

	// policy.levels."0".statsUser* + policy.system.stats*
	pol, _ := asMap(cfg["policy"])
	if pol == nil {
		pol = map[string]any{}
		cfg["policy"] = pol
		changed = true
	}
	lvls, _ := asMap(pol["levels"])
	if lvls == nil {
		lvls = map[string]any{}
		pol["levels"] = lvls
		changed = true
	}
	l0, _ := asMap(lvls["0"])
	if l0 == nil {
		l0 = map[string]any{}
		lvls["0"] = l0
		changed = true
	}
	if l0["statsUserUplink"] != true {
		l0["statsUserUplink"] = true
		changed = true
	}
	if l0["statsUserDownlink"] != true {
		l0["statsUserDownlink"] = true
		changed = true
	}
	sys, _ := asMap(pol["system"])
	if sys == nil {
		sys = map[string]any{}
		pol["system"] = sys
		changed = true
	}
	for _, k := range []string{"statsInboundUplink", "statsInboundDownlink", "statsOutboundUplink", "statsOutboundDownlink"} {
		if sys[k] != true {
			sys[k] = true
			changed = true
		}
	}

	// inbounds: ensure dokodemo-door tag=api present with correct port
	var inbounds []any
	if ib, ok := cfg["inbounds"].([]any); ok {
		inbounds = ib
	}
	foundAPI := false
	for _, item := range inbounds {
		m, ok := asMap(item)
		if !ok {
			continue
		}
		if m["tag"] == "api" {
			foundAPI = true
			if m["protocol"] != "dokodemo-door" {
				m["protocol"] = "dokodemo-door"
				changed = true
			}
			if !numbersEqual(m["port"], apiPort) {
				m["port"] = apiPort
				changed = true
			}
			if m["listen"] != "127.0.0.1" {
				m["listen"] = "127.0.0.1"
				changed = true
			}
			st, _ := asMap(m["settings"])
			if st == nil {
				st = map[string]any{}
				m["settings"] = st
				changed = true
			}
			if st["address"] != "127.0.0.1" {
				st["address"] = "127.0.0.1"
				changed = true
			}
		}
	}
	if !foundAPI {
		inbounds = append(inbounds, map[string]any{
			"listen":   "127.0.0.1",
			"port":     apiPort,
			"protocol": "dokodemo-door",
			"settings": map[string]any{"address": "127.0.0.1"},
			"tag":      "api",
		})
		cfg["inbounds"] = inbounds
		changed = true
	}

	// outbounds: keep business ones; ensure non-empty
	if obs, ok := cfg["outbounds"].([]any); !ok || len(obs) == 0 {
		cfg["outbounds"] = []any{map[string]any{"protocol": "freedom", "tag": "direct"}}
		changed = true
	}

	// routing.rules: ensure api rule
	rt, _ := asMap(cfg["routing"])
	if rt == nil {
		rt = map[string]any{}
		cfg["routing"] = rt
		changed = true
	}
	var rules []any
	if r, ok := rt["rules"].([]any); ok {
		rules = r
	}
	hasAPIRule := false
	for _, item := range rules {
		m, ok := asMap(item)
		if !ok {
			continue
		}
		if m["outboundTag"] == "api" && containsAPIInbound(m["inboundTag"]) {
			hasAPIRule = true
			break
		}
	}
	if !hasAPIRule {
		rules = append(rules, map[string]any{
			"type":        "field",
			"inboundTag":  []any{"api"},
			"outboundTag": "api",
		})
		rt["rules"] = rules
		changed = true
	}
	if _, ok := rt["domainStrategy"]; !ok {
		rt["domainStrategy"] = "AsIs"
		changed = true
	}

	// log: ensure present, don't overwrite
	if lg, ok := asMap(cfg["log"]); !ok || lg == nil {
		cfg["log"] = map[string]any{
			"loglevel": "warning",
			"access":   "/var/log/xray/xray.log",
			"error":    "/var/log/xray/xray.log",
		}
		changed = true
	}

	return changed
}

func toStringSet(v any) map[string]bool {
	out := map[string]bool{}
	switch t := v.(type) {
	case []any:
		for _, e := range t {
			if s, ok := e.(string); ok {
				out[s] = true
			}
		}
	case []string:
		for _, s := range t {
			out[s] = true
		}
	}
	return out
}

func numbersEqual(v any, want int) bool {
	switch t := v.(type) {
	case int:
		return t == want
	case int64:
		return int(t) == want
	case float64:
		return int(t) == want
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return int(i) == want
		}
	}
	return false
}

func containsAPIInbound(v any) bool {
	switch t := v.(type) {
	case []any:
		for _, e := range t {
			if s, ok := e.(string); ok && s == "api" {
				return true
			}
		}
	case []string:
		for _, s := range t {
			if s == "api" {
				return true
			}
		}
	case string:
		return t == "api"
	}
	return false
}

// fixPermissions mirrors shellx/linux/xray.sh: config dir 750 root:xray,
// config 640 root:xray, log dir 700 xray:xray. Best-effort when not root.
func (s *Supervisor) fixPermissions(configPath string) {
	mgr := DetectServiceManager()
	logDir := "/var/log/xray"
	if mgr == ManagerOpenRC {
		_ = os.MkdirAll(filepath.Dir(configPath), 0o755)
		_ = os.Chmod(configPath, 0o600)
		return
	}
	// systemd path
	_ = os.MkdirAll(filepath.Dir(configPath), 0o750)
	_ = os.Chmod(filepath.Dir(configPath), 0o750)
	_ = os.Chmod(configPath, 0o640)
	if os.Geteuid() != 0 {
		// Non-root (dev/test): skip chown/sysusers/sudo entirely.
		return
	}
	_ = os.MkdirAll(logDir, 0o700)
	_ = os.Chmod(logDir, 0o700)
	if _, err := exec.LookPath("systemd-sysusers"); err == nil {
		_ = exec.Command("systemd-sysusers", "u", "xray", "-", `"Xray"`, "/var/empty").Run()
	}
	tryChown(filepath.Dir(configPath), "root:xray")
	tryChown(configPath, "root:xray")
	tryChown(logDir, "xray:xray")
	logFile := filepath.Join(logDir, "xray.log")
	if f, err := os.OpenFile(logFile, os.O_CREATE|os.O_WRONLY, 0o640); err == nil {
		_ = f.Close()
	}
	tryChown(logFile, "xray:xray")
	_ = os.Chmod(logFile, 0o640)
}

func tryChown(path, spec string) {
	if _, err := exec.LookPath("chown"); err != nil {
		return
	}
	_ = withRoot(context.Background(), "chown", spec, path).Run()
}

// ---- running ----

const systemdUnitTemplate = `[Unit]
Description=Xray Service
Documentation=https://xtls.github.io/
After=network.target nss-lookup.target

[Service]
User=xray
Group=xray
CapabilityBoundingSet=CAP_NET_ADMIN CAP_NET_BIND_SERVICE CAP_NET_RAW
AmbientCapabilities=CAP_NET_ADMIN CAP_NET_BIND_SERVICE CAP_NET_RAW
NoNewPrivileges=yes
UMask=0077
ExecStart=/usr/local/bin/xray run -config /usr/local/etc/xray/config.json
Restart=on-failure
RestartPreventExitStatus=23
LimitNPROC=10000
LimitNOFILE=1000000
RuntimeDirectory=xray
RuntimeDirectoryMode=0755

[Install]
WantedBy=multi-user.target
`

// EnsureRunning starts xray via systemd/openrc, falling back to exec child.
func (s *Supervisor) EnsureRunning(ctx context.Context) error {
	switch DetectServiceManager() {
	case ManagerSystemd:
		return s.ensureRunningSystemd(ctx)
	case ManagerOpenRC:
		return s.ensureRunningOpenRC(ctx)
	default:
		return s.ensureRunningExec()
	}
}

func (s *Supervisor) ensureRunningSystemd(ctx context.Context) error {
	if _, err := os.Stat(SystemdUnitPath); os.IsNotExist(err) {
		if s.AutoInstallEnabled() {
			if err := os.WriteFile(SystemdUnitPath, []byte(systemdUnitTemplateFor(s.ResolveBinPath(), s.ResolveConfigPath())), 0o644); err != nil {
				slog.Warn("write xray.service failed (need root?)", slog.Any("error", err))
			} else {
				_ = withRoot(ctx, "systemctl", "daemon-reload").Run()
			}
		}
	}
	if err := withRoot(ctx, "systemctl", "is-active", "--quiet", "xray").Run(); err == nil {
		return nil
	}
	slog.Info("xray.service not active, enabling and starting")
	if out, err := withRoot(ctx, "systemctl", "enable", "--now", "xray").CombinedOutput(); err != nil {
		// Fallback to explicit daemon-reload + restart, mimics shellx configure().
		_ = withRoot(ctx, "systemctl", "daemon-reload").Run()
		if out2, err2 := withRoot(ctx, "systemctl", "restart", "xray").CombinedOutput(); err2 != nil {
			return fmt.Errorf("systemctl enable/start xray: %v: %s / restart: %v: %s", err, strings.TrimSpace(string(out)), err2, strings.TrimSpace(string(out2)))
		}
		return nil
	}
	return nil
}

func systemdUnitTemplateFor(bin, cfg string) string {
	out := systemdUnitTemplate
	if bin != "/usr/local/bin/xray" {
		out = strings.ReplaceAll(out, "/usr/local/bin/xray", bin)
	}
	if cfg != "/usr/local/etc/xray/config.json" {
		out = strings.ReplaceAll(out, "/usr/local/etc/xray/config.json", cfg)
	}
	return out
}

func (s *Supervisor) ensureRunningOpenRC(ctx context.Context) error {
	if err := exec.CommandContext(ctx, "rc-service", "xray", "status").Run(); err == nil {
		return nil
	}
	slog.Info("xray (openrc) not running, starting")
	if err := withRoot(ctx, "rc-service", "xray", "restart").Run(); err != nil {
		if err2 := withRoot(ctx, "rc-service", "xray", "start").Run(); err2 != nil {
			return fmt.Errorf("rc-service xray restart/start: %v / %v", err, err2)
		}
	}
	return nil
}

func (s *Supervisor) ensureRunningExec() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cmd != nil && s.cmd.Process != nil {
		if err := s.cmd.Process.Signal(nil); err == nil {
			return nil
		}
	}
	bin := s.ResolveBinPath()
	cfg := s.ResolveConfigPath()
	cmd := exec.Command(bin, "run", "-config", cfg)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start xray exec fallback: %w", err)
	}
	s.cmd = cmd
	slog.Info("started xray via exec fallback", slog.Int("pid", cmd.Process.Pid))
	go func() {
		_ = cmd.Wait()
	}()
	return nil
}

// Restart tries systemctl / rc-service / exec fallback in order.
func (s *Supervisor) Restart(ctx context.Context) error {
	switch DetectServiceManager() {
	case ManagerSystemd:
		if out, err := withRoot(ctx, "systemctl", "restart", "xray").CombinedOutput(); err != nil {
			return fmt.Errorf("systemctl restart xray: %w: %s", err, strings.TrimSpace(string(out)))
		}
		return nil
	case ManagerOpenRC:
		if err := withRoot(ctx, "rc-service", "xray", "restart").Run(); err != nil {
			return fmt.Errorf("rc-service restart xray: %w", err)
		}
		return nil
	default:
		s.mu.Lock()
		if s.cmd != nil && s.cmd.Process != nil {
			_ = s.cmd.Process.Kill()
		}
		s.cmd = nil
		s.mu.Unlock()
		return s.ensureRunningExec()
	}
}
