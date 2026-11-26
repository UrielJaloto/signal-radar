package logging

import (
	"context"
	"io"
	"log/slog"
	"strings"
)

const redactedValue = "[redacted]"

var sensitiveWords = []string{"token", "secret", "password", "authorization", "cookie", "key"}

type LoggerSettings struct {
	Writer      io.Writer
	Level       slog.Level
	Executable  string
	ReadSpanIDs func(context.Context) (traceID, spanID string, ok bool)
}

type traceHandler struct {
	inner       slog.Handler
	readSpanIDs func(context.Context) (traceID, spanID string, ok bool)
}

func NewLogger(settings LoggerSettings) *slog.Logger {
	inner := slog.NewJSONHandler(settings.Writer, &slog.HandlerOptions{
		Level:       settings.Level,
		ReplaceAttr: func(_ []string, attribute slog.Attr) slog.Attr { return redactAttribute(attribute) },
	})
	handler := traceHandler{inner: inner, readSpanIDs: settings.ReadSpanIDs}
	return slog.New(handler).With(slog.String("service", settings.Executable))
}

func (h traceHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h traceHandler) Handle(ctx context.Context, record slog.Record) error {
	if traceID, spanID, ok := h.readSpanIDs(ctx); ok {
		record.AddAttrs(slog.String("trace_id", traceID), slog.String("span_id", spanID))
	}
	return h.inner.Handle(ctx, record)
}

func (h traceHandler) WithAttrs(attributes []slog.Attr) slog.Handler {
	return traceHandler{inner: h.inner.WithAttrs(attributes), readSpanIDs: h.readSpanIDs}
}

func (h traceHandler) WithGroup(name string) slog.Handler {
	return traceHandler{inner: h.inner.WithGroup(name), readSpanIDs: h.readSpanIDs}
}

func redactAttribute(attribute slog.Attr) slog.Attr {
	key := strings.ToLower(attribute.Key)
	for _, word := range sensitiveWords {
		if strings.Contains(key, word) {
			return slog.String(attribute.Key, redactedValue)
		}
	}
	return attribute
}
