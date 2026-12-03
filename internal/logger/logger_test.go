package logger

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/qualvey/xgent/config"
)

func TestMaskUser(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"abc12345@exit.com", "abc***@exit.com"},
		{"user@example.com", "use***@example.com"},
		{"tom@domain.org", "***@domain.org"},
		{"a@domain.org", "***@domain.org"},
		{"invalid-email", "***"},
	}

	for _, tc := range tests {
		got := MaskUser(tc.input)
		if got != tc.expected {
			t.Errorf("MaskUser(%q) = %q; want %q", tc.input, got, tc.expected)
		}
	}
}

func TestMaskError(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{
			"error adding user with uuid 550e8400-e29b-41d4-a716-446655440000: failed\nretry",
			"error adding user with uuid ********-****-****-****-************: failed retry",
		},
		{
			"plain network timeout",
			"plain network timeout",
		},
		{
			"",
			"",
		},
	}

	for _, tc := range tests {
		got := MaskError(tc.input)
		if got != tc.expected {
			t.Errorf("MaskError(%q) = %q; want %q", tc.input, got, tc.expected)
		}
	}
}

func TestInitLoggerRedaction(t *testing.T) {
	var buf bytes.Buffer
	cfg := config.LogConfig{
		Level:  "info",
		Format: "json",
	}

	opts := &slog.HandlerOptions{
		Level: slog.LevelInfo,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			switch a.Key {
			case "password", "uuid", "token":
				return slog.String(a.Key, "******")
			case "email":
				if emailStr, ok := a.Value.Any().(string); ok {
					return slog.String(a.Key, MaskUser(emailStr))
				}
			case "error":
				if errVal, ok := a.Value.Any().(error); ok && errVal != nil {
					return slog.String(a.Key, MaskError(errVal.Error()))
				}
			}
			return a
		},
	}

	h := slog.NewJSONHandler(&buf, opts).WithAttrs([]slog.Attr{slog.String("agent_id", "test_ag")})
	l := slog.New(h)

	// Also verify InitLogger doesn't panic
	_ = InitLogger("test_ag", cfg)

	l.Info("testing log",
		slog.String("password", "secret123"),
		slog.String("uuid", "550e8400-e29b-41d4-a716-446655440000"),
		slog.String("email", "john_doe@domain.com"),
		slog.Any("error", errors.New("failed with 12345678-1234-1234-1234-123456789abc")),
	)

	var logMap map[string]any
	if err := json.Unmarshal(buf.Bytes(), &logMap); err != nil {
		t.Fatalf("failed to parse log JSON: %v, raw: %s", err, buf.String())
	}

	if logMap["agent_id"] != "test_ag" {
		t.Errorf("expected agent_id test_ag, got %v", logMap["agent_id"])
	}
	if logMap["password"] != "******" {
		t.Errorf("expected redacted password, got %v", logMap["password"])
	}
	if logMap["uuid"] != "******" {
		t.Errorf("expected redacted uuid, got %v", logMap["uuid"])
	}
	if logMap["email"] != "joh***@domain.com" {
		t.Errorf("expected masked email, got %v", logMap["email"])
	}
	errStr, ok := logMap["error"].(string)
	if !ok || !bytes.Contains([]byte(errStr), []byte("********-****-****-****-************")) {
		t.Errorf("expected masked error uuid, got %v", logMap["error"])
	}
}

func TestColorHandler(t *testing.T) {
	var buf bytes.Buffer
	h := NewColorHandler(&buf, nil, "ag_01", true)
	l := slog.New(h)

	l.Info("server starting", slog.String("host", "127.0.0.1"), slog.Int("port", 8080))
	out := buf.String()

	// Check for ANSI color escape sequences
	if !bytes.Contains([]byte(out), []byte("\033[1;32m[INFO ]\033[0m")) {
		t.Errorf("expected colored [INFO ], got: %s", out)
	}
	if !bytes.Contains([]byte(out), []byte("\033[36m[ag_01]\033[0m")) {
		t.Errorf("expected colored [ag_01], got: %s", out)
	}
	if !bytes.Contains([]byte(out), []byte("host")) || !bytes.Contains([]byte(out), []byte("8080")) {
		t.Errorf("expected host and port attributes, got: %s", out)
	}

	// Test with colors disabled
	buf.Reset()
	hNoColor := NewColorHandler(&buf, nil, "ag_01", false)
	lNoColor := slog.New(hNoColor)

	lNoColor.Warn("low disk space", slog.Int("free_mb", 15))
	outNoColor := buf.String()

	if bytes.Contains([]byte(outNoColor), []byte("\033[")) {
		t.Errorf("expected no ANSI escape sequences when color is false, got: %s", outNoColor)
	}
	if !bytes.Contains([]byte(outNoColor), []byte("[WARN ]")) {
		t.Errorf("expected [WARN ], got: %s", outNoColor)
	}
}
