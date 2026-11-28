package postgres

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
)

const unnamedSpan = "QUERY"

type finishKey struct{}

type queryTracer struct{}

func (queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	spanContext, finish := tracing.StartSpan(ctx, buildSpanName(data.SQL))
	return context.WithValue(spanContext, finishKey{}, finish)
}

func (queryTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	if finish, isTraced := ctx.Value(finishKey{}).(func(error)); isTraced {
		finish(data.Err)
	}
}

func buildSpanName(statement string) string {
	words := strings.Fields(statement)
	if len(words) == 0 {
		return unnamedSpan
	}
	return strings.ToUpper(words[0])
}
