package logger

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"strconv"
	"sync"
)

// ANSI color escape sequences
const (
	colorReset       = "\033[0m"
	colorDim         = "\033[90m"
	colorBold        = "\033[1m"
	colorRed         = "\033[31m"
	colorBoldRed     = "\033[1;31m"
	colorGreen       = "\033[32m"
	colorBoldGreen   = "\033[1;32m"
	colorYellow      = "\033[33m"
	colorBoldYellow  = "\033[1;33m"
	colorBlue        = "\033[34m"
	colorMagenta     = "\033[35m"
	colorBoldMagenta = "\033[1;35m"
	colorCyan        = "\033[36m"
	colorBoldWhite   = "\033[1;37m"
)

// ColorHandler is a slog.Handler that writes human-friendly, colored logs to io.Writer
type ColorHandler struct {
	w           io.Writer
	opts        slog.HandlerOptions
	level       slog.Level
	attrs       []slog.Attr
	groups      []string
	mu          *sync.Mutex
	agentID     string
	enableColor bool
}

// NewColorHandler creates a new ColorHandler
func NewColorHandler(w io.Writer, opts *slog.HandlerOptions, agentID string, enableColor bool) *ColorHandler {
	var handlerOpts slog.HandlerOptions
	if opts != nil {
		handlerOpts = *opts
	}
	level := slog.LevelInfo
	if handlerOpts.Level != nil {
		level = handlerOpts.Level.Level()
	}

	return &ColorHandler{
		w:           w,
		opts:        handlerOpts,
		level:       level,
		mu:          &sync.Mutex{},
		agentID:     agentID,
		enableColor: enableColor,
	}
}

func (h *ColorHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level
}

func (h *ColorHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	newAttrs := make([]slog.Attr, len(h.attrs), len(h.attrs)+len(attrs))
	copy(newAttrs, h.attrs)
	newAgentID := h.agentID

	for _, a := range attrs {
		if a.Key == "agent_id" {
			newAgentID = a.Value.String()
		} else {
			newAttrs = append(newAttrs, a)
		}
	}

	return &ColorHandler{
		w:           h.w,
		opts:        h.opts,
		level:       h.level,
		attrs:       newAttrs,
		groups:      h.groups,
		mu:          h.mu,
		agentID:     newAgentID,
		enableColor: h.enableColor,
	}
}

func (h *ColorHandler) WithGroup(name string) slog.Handler {
	newGroups := make([]string, len(h.groups), len(h.groups)+1)
	copy(newGroups, h.groups)
	newGroups = append(newGroups, name)

	return &ColorHandler{
		w:           h.w,
		opts:        h.opts,
		level:       h.level,
		attrs:       h.attrs,
		groups:      newGroups,
		mu:          h.mu,
		agentID:     h.agentID,
		enableColor: h.enableColor,
	}
}

func (h *ColorHandler) Handle(_ context.Context, r slog.Record) error {
	var buf bytes.Buffer

	// 1. Timestamp (gray / dim)
	timeStr := r.Time.Format("2006-01-02 15:04:05.000")
	if h.enableColor {
		buf.WriteString(colorDim)
		buf.WriteString(timeStr)
		buf.WriteString(colorReset)
	} else {
		buf.WriteString(timeStr)
	}
	buf.WriteByte(' ')

	// 2. Level (colored and fixed width)
	levelStr := formatLevel(r.Level, h.enableColor)
	buf.WriteString(levelStr)
	buf.WriteByte(' ')

	// 3. Agent ID badge (cyan)
	if h.agentID != "" {
		if h.enableColor {
			buf.WriteString(colorCyan)
			buf.WriteString("[" + h.agentID + "]")
			buf.WriteString(colorReset)
		} else {
			buf.WriteString("[" + h.agentID + "]")
		}
		buf.WriteByte(' ')
	}

	// 4. Message (bold white)
	if h.enableColor {
		buf.WriteString(colorBoldWhite)
		buf.WriteString(r.Message)
		buf.WriteString(colorReset)
	} else {
		buf.WriteString(r.Message)
	}

	// 5. Attributes (pre-configured + record attributes)
	allAttrs := make([]slog.Attr, 0, len(h.attrs)+r.NumAttrs())
	allAttrs = append(allAttrs, h.attrs...)
	r.Attrs(func(a slog.Attr) bool {
		allAttrs = append(allAttrs, a)
		return true
	})

	for _, a := range allAttrs {
		// Apply ReplaceAttr if defined
		if h.opts.ReplaceAttr != nil {
			a = h.opts.ReplaceAttr(h.groups, a)
		}
		if a.Equal(slog.Attr{}) || a.Key == "agent_id" {
			continue
		}

		buf.WriteByte(' ')
		h.formatAttr(&buf, a)
	}

	buf.WriteByte('\n')

	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := h.w.Write(buf.Bytes())
	return err
}

func formatLevel(level slog.Level, color bool) string {
	var name, colorCode string
	switch {
	case level < slog.LevelInfo:
		name = "DEBUG"
		colorCode = colorBoldMagenta
	case level < slog.LevelWarn:
		name = "INFO "
		colorCode = colorBoldGreen
	case level < slog.LevelError:
		name = "WARN "
		colorCode = colorBoldYellow
	default:
		name = "ERROR"
		colorCode = colorBoldRed
	}

	if color {
		return colorCode + "[" + name + "]" + colorReset
	}
	return "[" + name + "]"
}

func (h *ColorHandler) formatAttr(buf *bytes.Buffer, a slog.Attr) {
	key := a.Key
	val := a.Value

	// Format key in blue/cyan
	if h.enableColor {
		buf.WriteString(colorBlue)
		buf.WriteString(key)
		buf.WriteString(colorReset)
		buf.WriteByte('=')
	} else {
		buf.WriteString(key)
		buf.WriteByte('=')
	}

	// Format value based on type & key
	valStr := val.String()

	if h.enableColor {
		switch {
		case key == "error" || key == "err":
			buf.WriteString(colorRed)
			buf.WriteString(strconv.Quote(valStr))
			buf.WriteString(colorReset)
		case val.Kind() == slog.KindString:
			buf.WriteString(colorGreen)
			buf.WriteString(strconv.Quote(valStr))
			buf.WriteString(colorReset)
		case val.Kind() == slog.KindInt64 || val.Kind() == slog.KindUint64 || val.Kind() == slog.KindFloat64:
			buf.WriteString(colorYellow)
			buf.WriteString(valStr)
			buf.WriteString(colorReset)
		case val.Kind() == slog.KindBool:
			buf.WriteString(colorYellow)
			buf.WriteString(valStr)
			buf.WriteString(colorReset)
		case val.Kind() == slog.KindDuration:
			buf.WriteString(colorYellow)
			buf.WriteString(valStr)
			buf.WriteString(colorReset)
		default:
			buf.WriteString(valStr)
		}
	} else {
		if val.Kind() == slog.KindString || key == "error" {
			buf.WriteString(strconv.Quote(valStr))
		} else {
			buf.WriteString(valStr)
		}
	}
}

// IsTerminal checks if the given file descriptor is a terminal (character device)
func IsTerminal(f *os.File) bool {
	if f == nil {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}
