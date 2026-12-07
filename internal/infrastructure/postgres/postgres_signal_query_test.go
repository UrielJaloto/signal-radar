package postgres

import (
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
)

func TestBuildTextQuery_Cases(t *testing.T) {
	cases := map[string]string{
		`go "rate limit"`:        `'go' & ('rate' <-> 'limit')`,
		`rust OR zig`:            `'rust' | 'zig'`,
		`kafka -java`:            `'kafka' & !'java'`,
		`(job OR hiring) golang`: `('job' | 'hiring') & 'golang'`,
		`"open source"`:          `'open' <-> 'source'`,
		`Ação`:                   `'acao'`,
		`c++`:                    `'cplusplus'`,
		`-(java OR scala) go`:    `!('java' | 'scala') & 'go'`,
	}
	for text, want := range cases {
		query, err := watch.ParseQuery(text)
		if err != nil {
			t.Fatalf("parse %q: %v", text, err)
		}
		if got := buildTextQuery(query.Expression()); got != want {
			t.Fatalf("buildTextQuery(%q) = %q, want %q", text, got, want)
		}
	}
}

func TestBuildSearchStatement_Cases(t *testing.T) {
	query, _ := watch.ParseQuery("go")
	cursor, _ := page.NewCursor(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), "f1")
	full := indexing.SearchQuery{
		TenantID: "t1", Query: query, Limit: 25, Cursor: cursor, From: cursor.PublishedAt(), To: cursor.PublishedAt(),
		Filters: indexing.SignalFilters{WatchID: "w1", Source: "github", Topic: "jobs", Sentiment: "positive", IsJobPostingOnly: true},
	}
	statement, arguments := buildSearchStatement(full)
	if len(arguments) != 11 || !strings.Contains(statement, "is_job_posting AND published_at >= $7") || !strings.HasSuffix(statement, "LIMIT $11") {
		t.Fatalf("statement = %s, arguments = %v", statement, arguments)
	}
	statement, arguments = buildSearchStatement(indexing.SearchQuery{TenantID: "t1", Limit: 25})
	if len(arguments) != 2 || strings.Contains(statement, "?") || !strings.Contains(statement, "WHERE tenant_id = $1 ORDER BY") {
		t.Fatalf("statement = %s, arguments = %v", statement, arguments)
	}
	export := indexing.SearchQuery{TenantID: "t1", Limit: 25, Cursor: cursor, IsAscending: true, Filters: indexing.SignalFilters{Status: "new"}}
	statement, arguments = buildSearchStatement(export)
	if len(arguments) != 5 || !strings.Contains(statement, "status = $2 AND (published_at, fingerprint) > ($3, $4)") || !strings.HasSuffix(statement, "ORDER BY published_at, fingerprint LIMIT $5") {
		t.Fatalf("statement = %s, arguments = %v", statement, arguments)
	}
}
