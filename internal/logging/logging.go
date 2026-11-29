// Package logging builds the process logger and redacts configured secrets
// (tokens, private Horizon URLs) from every log line as a safety net.
package logging

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
)

// Redactor knows the secret strings that must never reach the logs.
type Redactor struct {
	mu      sync.RWMutex
	secrets []string
}

// NewRedactor creates an empty redactor.
func NewRedactor() *Redactor { return &Redactor{} }

// Add registers secrets. Empty and very short values are ignored.
func (r *Redactor) Add(secrets ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, s := range secrets {
		s = strings.TrimSpace(s)
		if len(s) < 4 || contains(r.secrets, s) {
			continue
		}
		r.secrets = append(r.secrets, s)
	}
}

// Text replaces every occurrence of a secret with "[redacted]".
func (r *Redactor) Text(s string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, sec := range r.secrets {
		if strings.Contains(s, sec) {
			s = strings.ReplaceAll(s, sec, "[redacted]")
		}
	}
	return s
}

// Handler wraps h so that messages and string attribute values are redacted.
func (r *Redactor) Handler(h slog.Handler) slog.Handler { return redactingHandler{h: h, r: r} }

type redactingHandler struct {
	h slog.Handler
	r *Redactor
}

func (x redactingHandler) Enabled(ctx context.Context, l slog.Level) bool { return x.h.Enabled(ctx, l) }

func (x redactingHandler) Handle(ctx context.Context, rec slog.Record) error {
	msg := x.r.Text(rec.Message)
	attrs, changed := x.redactAttrs(rec)
	if msg == rec.Message && !changed {
		return x.h.Handle(ctx, rec)
	}
	clone := slog.NewRecord(rec.Time, rec.Level, msg, rec.PC)
	for _, a := range attrs {
		clone.Add(a)
	}
	return x.h.Handle(ctx, clone)
}

func (x redactingHandler) redactAttrs(rec slog.Record) ([]slog.Attr, bool) {
	var attrs []slog.Attr
	changed := false
	rec.Attrs(func(a slog.Attr) bool {
		if na, ok := x.redactAttr(a); ok {
			attrs = append(attrs, na)
			changed = true
		} else {
			attrs = append(attrs, a)
		}
		return true
	})
	return attrs, changed
}

func (x redactingHandler) redactAttr(a slog.Attr) (slog.Attr, bool) {
	if a.Value.Kind() == slog.KindString {
		if s := x.r.Text(a.Value.String()); s != a.Value.String() {
			return slog.String(a.Key, s), true
		}
		return a, false
	}
	if a.Value.Kind() == slog.KindAny {
		s := fmt.Sprintf("%v", a.Value.Any())
		if r := x.r.Text(s); r != s {
			return slog.String(a.Key, r), true
		}
	}
	return a, false
}

func (x redactingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	rec := slog.NewRecord(slog.Record{}.Time, slog.LevelInfo, "", 0)
	for _, a := range attrs {
		rec.AddAttrs(a)
	}
	na, changed := x.redactAttrs(rec)
	if !changed {
		return redactingHandler{h: x.h.WithAttrs(attrs), r: x.r}
	}
	return redactingHandler{h: x.h.WithAttrs(na), r: x.r}
}

func (x redactingHandler) WithGroup(name string) slog.Handler {
	return redactingHandler{h: x.h.WithGroup(name), r: x.r}
}

// New creates the logger. format is "text" or "json".
func New(level slog.Leveler, format string, w io.Writer, red *Redactor) *slog.Logger {
	opts := &slog.HandlerOptions{Level: level}
	var h slog.Handler
	if format == "json" {
		h = slog.NewJSONHandler(w, opts)
	} else {
		h = slog.NewTextHandler(w, opts)
	}
	if red != nil {
		h = red.Handler(h)
	}
	return slog.New(h)
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
