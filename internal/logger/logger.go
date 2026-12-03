package logger

import (
	"log/slog"
	"os"
	"regexp"
	"strings"

	"github.com/qualvey/xgent/config"
)

var (
	uuidRegex   = regexp.MustCompile(`(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	secretRegex = regexp.MustCompile(`(?i)(token|password|private_key|secret)\s*[:=]\s*[^\s,;]+`)
	bearerRegex = regexp.MustCompile(`(?i)Bearer\s+[A-Za-z0-9\-_\.]+`)
)

// InitLogger initializes and registers the default slog.Logger according to spec §9
func InitLogger(agentID string, cfg config.LogConfig) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(cfg.Level) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			// Auto-redact sensitive keys (§9.2)
			switch strings.ToLower(a.Key) {
			case "password", "uuid", "token", "private_key", "secret":
				return slog.String(a.Key, "******")
			case "email":
				if emailStr, ok := a.Value.Any().(string); ok {
					return slog.String(a.Key, MaskUser(emailStr))
				}
			case "error", "err":
				if errStr, ok := a.Value.Any().(string); ok {
					return slog.String(a.Key, MaskError(errStr))
				} else if errVal, ok := a.Value.Any().(error); ok && errVal != nil {
					return slog.String(a.Key, MaskError(errVal.Error()))
				}
			}
			return a
		},
	}

	enableColor := true
	if cfg.Color != nil {
		enableColor = *cfg.Color
	} else if strings.ToLower(cfg.Format) == "json" {
		enableColor = false
	} else {
		enableColor = IsTerminal(os.Stdout)
	}

	var handler slog.Handler
	if strings.ToLower(cfg.Format) == "json" {
		handler = slog.NewJSONHandler(os.Stdout, opts)
		if agentID != "" {
			handler = handler.WithAttrs([]slog.Attr{slog.String("agent_id", agentID)})
		}
	} else {
		handler = NewColorHandler(os.Stdout, opts, agentID, enableColor)
	}

	l := slog.New(handler)
	slog.SetDefault(l)
	return l
}

// MaskUser masks email address according to spec §9.2:
// Keep first 3 chars and @domain, replace middle with ***.
// If prefix length <= 3, replace entire prefix with ***.
func MaskUser(email string) string {
	parts := strings.Split(email, "@")
	if len(parts) != 2 {
		return "***"
	}
	name := parts[0]
	domain := parts[1]
	if len(name) <= 3 {
		return "***@" + domain
	}
	return name[:3] + "***@" + domain
}

// MaskError redacts potential UUIDs and sensitive secrets in error messages (§9.2)
func MaskError(err string) string {
	if err == "" {
		return ""
	}
	cleaned := strings.ReplaceAll(err, "\n", " ")
	// Redact UUIDs
	cleaned = uuidRegex.ReplaceAllString(cleaned, "********-****-****-****-************")
	// Redact bearer tokens
	cleaned = bearerRegex.ReplaceAllString(cleaned, "Bearer ********")
	// Redact key=value secrets (password, token, private_key, secret)
	cleaned = secretRegex.ReplaceAllStringFunc(cleaned, func(m string) string {
		sepIdx := strings.Index(m, ":")
		if sepIdx == -1 {
			sepIdx = strings.Index(m, "=")
		}
		if sepIdx == -1 {
			return "******"
		}
		return m[:sepIdx+1] + " ********"
	})
	return cleaned
}
