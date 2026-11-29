package logging

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func TestRedaction(t *testing.T) {
	red := NewRedactor()
	red.Add("ghp_secret123", "http://10.0.0.5:8000", "ab", "")
	var buf bytes.Buffer
	log := New(slog.LevelDebug, "text", &buf, red)
	log.Info("pushing to https://github.com/o/r with token ghp_secret123")
	log.Warn("failed", "url", "http://10.0.0.5:8000/accounts?asset=MTL", "err", errors.New("dial http://10.0.0.5:8000: refused"), "n", 5)
	log.With("token", "ghp_secret123").WithGroup("g").Error("x", "inner", "ghp_secret123")
	log.Info("short secret ab is not redacted", "v", "ab")
	out := buf.String()
	for _, secret := range []string{"ghp_secret123", "10.0.0.5:8000"} {
		if strings.Contains(out, secret) {
			t.Fatalf("%q leaked:\n%s", secret, out)
		}
	}
	if strings.Count(out, "[redacted]") != 5 {
		t.Fatalf("expected five redactions:\n%s", out)
	}
	if !strings.Contains(out, "n=5") || !strings.Contains(out, "ab is not redacted") {
		t.Fatalf("non-secret values must survive:\n%s", out)
	}
	if strings.Contains(out, "level=DEBUG") {
		t.Fatalf("debug must stay below info:\n%s", out)
	}
}

func TestJSONFormat(t *testing.T) {
	var buf bytes.Buffer
	log := New(slog.LevelInfo, "json", &buf, nil)
	log.Info("hello", "a", 1)
	if !strings.HasPrefix(buf.String(), `{"time"`) || !strings.Contains(buf.String(), `"msg":"hello"`) {
		t.Fatalf("json: %s", buf.String())
	}
}
