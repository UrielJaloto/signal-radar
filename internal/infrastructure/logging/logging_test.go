package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func noSpan(context.Context) (string, string, bool) {
	return "", "", false
}

func newTestLogger(buffer *bytes.Buffer, level slog.Level, readSpanIDs func(context.Context) (string, string, bool)) *slog.Logger {
	return NewLogger(LoggerSettings{Writer: buffer, Level: level, Executable: "radar-api", ReadSpanIDs: readSpanIDs})
}

func decodeLine(t *testing.T, buffer *bytes.Buffer) map[string]any {
	t.Helper()
	var line map[string]any
	if err := json.Unmarshal(buffer.Bytes(), &line); err != nil || strings.Count(buffer.String(), "\n") != 1 {
		t.Fatalf("output %q is not one JSON line: %v", buffer.String(), err)
	}
	return line
}

func TestNewLogger_JSONShape(t *testing.T) {
	var buffer bytes.Buffer
	newTestLogger(&buffer, slog.LevelInfo, noSpan).Info("watch created", "watch_id", "w1")
	line := decodeLine(t, &buffer)
	if line["level"] != "INFO" || line["msg"] != "watch created" || line["service"] != "radar-api" || line["watch_id"] != "w1" {
		t.Fatalf("line = %v", line)
	}
}

func TestNewLogger_Level(t *testing.T) {
	var buffer bytes.Buffer
	newTestLogger(&buffer, slog.LevelWarn, noSpan).Info("ignored")
	if buffer.Len() != 0 {
		t.Fatalf("output = %q, want nothing", buffer.String())
	}
}

func TestTraceHandler_AddsTraceIDs(t *testing.T) {
	var buffer bytes.Buffer
	readSpanIDs := func(context.Context) (string, string, bool) { return "t1", "s1", true }
	newTestLogger(&buffer, slog.LevelInfo, readSpanIDs).InfoContext(context.Background(), "traced")
	line := decodeLine(t, &buffer)
	if line["trace_id"] != "t1" || line["span_id"] != "s1" {
		t.Fatalf("line = %v", line)
	}
}

func TestRedactAttribute_Cases(t *testing.T) {
	var buffer bytes.Buffer
	logger := newTestLogger(&buffer, slog.LevelInfo, noSpan)
	logger.Info("request",
		"Authorization", "Bearer abc", "set-cookie", "radar_session=abc", "github_token", "ghp_abc",
		"client_secret", "abc", "password", "abc", "api_key", "abc", "watch_id", "w1",
		slog.Group("request", slog.Group("headers", slog.String("authorization", "Bearer abc"))),
	)
	line := decodeLine(t, &buffer)
	for _, key := range []string{"Authorization", "set-cookie", "github_token", "client_secret", "password", "api_key"} {
		if line[key] != redactedValue {
			t.Fatalf("%s = %v, want %s", key, line[key], redactedValue)
		}
	}
	headers := line["request"].(map[string]any)["headers"].(map[string]any)
	if headers["authorization"] != redactedValue || line["watch_id"] != "w1" {
		t.Fatalf("line = %v", line)
	}
}

func TestNewLogger_WithGroup(t *testing.T) {
	var buffer bytes.Buffer
	newTestLogger(&buffer, slog.LevelInfo, noSpan).WithGroup("delivery").Info("sent", "status", "ok")
	line := decodeLine(t, &buffer)
	if line["delivery"].(map[string]any)["status"] != "ok" {
		t.Fatalf("line = %v", line)
	}
}
