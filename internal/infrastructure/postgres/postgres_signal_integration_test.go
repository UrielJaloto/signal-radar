//go:build integration

package postgres

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
)

var (
	fixtureSources    = []string{"github", "bluesky", "hackernews"}
	fixtureSentiments = []string{"positive", "neutral", "negative"}
)

func buildFixtureSignal(tenantID string, number int) indexing.StoredSignal {
	text := fmt.Sprintf("signal %d about golang", number)
	if number%2 == 0 {
		text = fmt.Sprintf("signal %d about rust", number)
	}
	return indexing.StoredSignal{
		TenantID: tenantID, WatchIDs: []string{buildFixtureID(number % 2)}, Fingerprint: fmt.Sprintf("f%03d", number),
		Source: fixtureSources[number%3], ExternalID: fmt.Sprint(number), URL: "https://example.com/" + fmt.Sprint(number),
		AuthorHandle: "author", Language: "en", Text: text, FoldedText: signal.FoldText(text),
		Topics: []string{"topic-" + fmt.Sprint(number%4), "all"}, Sentiment: fixtureSentiments[number%3],
		IsJobPosting: number%5 == 0, Summary: "summary", PublishedAt: fixtureTime.Add(time.Duration(number) * time.Minute),
		ReceivedAt: fixtureTime, ClassifiedAt: fixtureTime,
	}
}

func prepareSignals(t *testing.T, count int) (testDatabase, *Database) {
	t.Helper()
	migrated := migrateTestDatabase(t)
	database := migrated.connect(t, "radar_index")
	signals := make([]indexing.StoredSignal, 0, count)
	for number := range count {
		signals = append(signals, buildFixtureSignal(tenantA, number))
	}
	if inserted, err := NewSignalRepository(database).InsertSignals(context.Background(), signals); err != nil || inserted != count {
		t.Fatalf("inserted = %d, error = %v", inserted, err)
	}
	return migrated, database
}

func searchFixtureSignals(t *testing.T, database *Database, query indexing.SearchQuery) []string {
	t.Helper()
	var found []indexing.StoredSignal
	err := runInTenant(database, query.TenantID, func(ctx context.Context) error {
		var err error
		found, err = NewSignalRepository(database).SearchSignals(ctx, query)
		return err
	})
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	fingerprints := []string{}
	for _, stored := range found {
		fingerprints = append(fingerprints, stored.Fingerprint)
	}
	return fingerprints
}

func expectFingerprints(count int, keep func(indexing.StoredSignal) bool) []string {
	fingerprints := []string{}
	for number := count - 1; number >= 0; number-- {
		if stored := buildFixtureSignal(tenantA, number); keep(stored) {
			fingerprints = append(fingerprints, stored.Fingerprint)
		}
	}
	return fingerprints
}

func TestSignalRepository_InsertSignals_Dedup(t *testing.T) {
	migrated := migrateTestDatabase(t)
	repository := NewSignalRepository(migrated.connect(t, "radar_index"))
	batch := []indexing.StoredSignal{buildFixtureSignal(tenantA, 1), buildFixtureSignal(tenantA, 2), buildFixtureSignal(tenantA, 3)}
	for _, want := range []int{3, 0} {
		if inserted, err := repository.InsertSignals(context.Background(), batch); err != nil || inserted != want {
			t.Fatalf("inserted = %d, want %d, error = %v", inserted, want, err)
		}
	}
}

func TestSignalRepository_InsertSignals_ManyTenants(t *testing.T) {
	migrated := migrateTestDatabase(t)
	database := migrated.connect(t, "radar_index")
	third := buildFixtureID(3)
	batch := []indexing.StoredSignal{buildFixtureSignal(tenantA, 1), buildFixtureSignal(tenantB, 1), buildFixtureSignal(third, 1)}
	if inserted, err := NewSignalRepository(database).InsertSignals(context.Background(), batch); err != nil || inserted != 3 {
		t.Fatalf("inserted = %d, error = %v", inserted, err)
	}
	for _, tenantID := range []string{tenantA, tenantB, third} {
		if found := searchFixtureSignals(t, database, indexing.SearchQuery{TenantID: tenantID, Limit: 10}); len(found) != 1 {
			t.Fatalf("tenant %s sees %d signals", tenantID, len(found))
		}
	}
}

func TestSignalRepository_Search_Filters(t *testing.T) {
	_, database := prepareSignals(t, 50)
	golang, _ := watch.ParseQuery("golang")
	cursor, _ := page.NewCursor(fixtureTime.Add(30*time.Minute), "f030")
	cases := map[string]struct {
		query indexing.SearchQuery
		keep  func(indexing.StoredSignal) bool
	}{
		"text":      {indexing.SearchQuery{Query: golang}, func(stored indexing.StoredSignal) bool { return stored.Fingerprint[3]%2 == 1 }},
		"watch":     {indexing.SearchQuery{Filters: indexing.SignalFilters{WatchID: buildFixtureID(0)}}, func(stored indexing.StoredSignal) bool { return stored.WatchIDs[0] == buildFixtureID(0) }},
		"source":    {indexing.SearchQuery{Filters: indexing.SignalFilters{Source: "github"}}, func(stored indexing.StoredSignal) bool { return stored.Source == "github" }},
		"topic":     {indexing.SearchQuery{Filters: indexing.SignalFilters{Topic: "topic-1"}}, func(stored indexing.StoredSignal) bool { return slices.Contains(stored.Topics, "topic-1") }},
		"sentiment": {indexing.SearchQuery{Filters: indexing.SignalFilters{Sentiment: "neutral"}}, func(stored indexing.StoredSignal) bool { return stored.Sentiment == "neutral" }},
		"jobs":      {indexing.SearchQuery{Filters: indexing.SignalFilters{IsJobPostingOnly: true}}, func(stored indexing.StoredSignal) bool { return stored.IsJobPosting }},
		"range": {indexing.SearchQuery{From: fixtureTime.Add(10 * time.Minute), To: fixtureTime.Add(20 * time.Minute)}, func(stored indexing.StoredSignal) bool {
			return !stored.PublishedAt.Before(fixtureTime.Add(10*time.Minute)) && stored.PublishedAt.Before(fixtureTime.Add(20*time.Minute))
		}},
		"cursor": {indexing.SearchQuery{Cursor: cursor}, func(stored indexing.StoredSignal) bool { return stored.PublishedAt.Before(cursor.PublishedAt()) }},
		"combined": {indexing.SearchQuery{Query: golang, Filters: indexing.SignalFilters{Source: "github", Sentiment: "positive"}}, func(stored indexing.StoredSignal) bool {
			return stored.Fingerprint[3]%2 == 1 && stored.Source == "github" && stored.Sentiment == "positive"
		}},
	}
	for name, testCase := range cases {
		query := testCase.query
		query.TenantID, query.Limit = tenantA, page.MaximumLimit
		if got, want := searchFixtureSignals(t, database, query), expectFingerprints(50, testCase.keep); !slices.Equal(got, want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
	}
}

func TestSignalRepository_Search_TenantIsolation(t *testing.T) {
	_, database := prepareSignals(t, 5)
	golang, _ := watch.ParseQuery("golang")
	if found := searchFixtureSignals(t, database, indexing.SearchQuery{TenantID: tenantB, Query: golang, Limit: 10}); len(found) != 0 {
		t.Fatalf("tenant B found %v", found)
	}
}

func TestSignalRepository_Search_Order(t *testing.T) {
	migrated := migrateTestDatabase(t)
	database := migrated.connect(t, "radar_index")
	batch := []indexing.StoredSignal{buildFixtureSignal(tenantA, 1), buildFixtureSignal(tenantA, 2), buildFixtureSignal(tenantA, 3)}
	for index := range batch {
		batch[index].PublishedAt = fixtureTime
	}
	if _, err := NewSignalRepository(database).InsertSignals(context.Background(), batch); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if got := searchFixtureSignals(t, database, indexing.SearchQuery{TenantID: tenantA, Limit: 10}); !slices.Equal(got, []string{"f003", "f002", "f001"}) {
		t.Fatalf("order = %v", got)
	}
}

func TestSignalRepository_Search_Injection(t *testing.T) {
	migrated, database := prepareSignals(t, 3)
	query, err := watch.ParseQuery(`"'); DROP TABLE signals.signal; --"`)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if found := searchFixtureSignals(t, database, indexing.SearchQuery{TenantID: tenantA, Query: query, Limit: 10}); len(found) != 0 {
		t.Fatalf("found = %v", found)
	}
	if count := countRows(t, migrated, "SELECT count(*) FROM signals.signal"); count != 3 {
		t.Fatalf("signals = %d", count)
	}
}

func TestSignalRepository_Summarize(t *testing.T) {
	_, database := prepareSignals(t, 20)
	var summary indexing.Summary
	err := runInTenant(database, tenantA, func(ctx context.Context) error {
		var err error
		summary, err = NewSignalRepository(database).SummarizeSignals(ctx, indexing.SummaryQuery{TenantID: tenantA, WatchID: buildFixtureID(0)})
		return err
	})
	if err != nil {
		t.Fatalf("summarize: %v", err)
	}
	assertEqual(t, summary, indexing.Summary{
		BySource:    map[string]int64{"github": 4, "bluesky": 3, "hackernews": 3},
		BySentiment: map[string]int64{"positive": 4, "neutral": 3, "negative": 3},
		TopTopics:   []indexing.TopicCount{{Topic: "all", Count: 10}, {Topic: "topic-0", Count: 5}, {Topic: "topic-2", Count: 5}},
	})
}

func TestSignalRepository_DeleteOlderThan(t *testing.T) {
	migrated, database := prepareSignals(t, 10)
	repository := NewSignalRepository(database)
	for _, want := range []int{5, 2, 0} {
		if deleted, err := repository.DeleteOlderThan(context.Background(), fixtureTime.Add(7*time.Minute), 5); err != nil || deleted != want {
			t.Fatalf("deleted = %d, want %d, error = %v", deleted, want, err)
		}
	}
	if count := countRows(t, migrated, "SELECT count(*) FROM signals.signal"); count != 3 {
		t.Fatalf("signals left = %d", count)
	}
}

func TestSignalRepository_ClosedDatabase(t *testing.T) {
	database := buildClosedDatabase(t)
	repository := NewSignalRepository(database)
	if _, err := repository.SearchSignals(context.Background(), indexing.SearchQuery{TenantID: tenantA, Limit: 1}); err == nil {
		t.Fatal("search on a closed database succeeded")
	}
	if _, err := repository.SummarizeSignals(context.Background(), indexing.SummaryQuery{TenantID: tenantA, WatchID: tenantA}); err == nil {
		t.Fatal("summary on a closed database succeeded")
	}
}

func BenchmarkSignalRepository_Search(b *testing.B) {
	migrated := migrateTestDatabase(b)
	migrated.seed(b, "INSERT INTO signals.signal (tenant_id, watch_ids, fingerprint, source, external_id, url, author_handle, language, text, folded_text, topics, sentiment, is_job_posting, summary, published_at, received_at, classified_at) "+
		"SELECT ('0193a1b2-0000-7000-8000-00000000000' || (n % 10))::uuid, ARRAY['"+buildFixtureID(1)+"'::uuid], 'f' || n, 'github', n::text, 'https://example.com', 'author', 'en', "+
		"'post ' || n, 'post ' || (ARRAY['golang', 'rust', 'kafka', 'postgres'])[n % 4 + 1] || ' word' || (n % 1000), ARRAY['jobs'], 'neutral', n % 5 = 0, 'summary', "+
		"timestamptz '2026-01-01' + n * interval '1 second', now(), now() FROM generate_series(1, 1000000) n", "ANALYZE signals.signal")
	database := migrated.connect(b, "radar_index")
	query, _ := watch.ParseQuery("golang word7")
	search := indexing.SearchQuery{TenantID: "0193a1b2-0000-7000-8000-000000000003", Query: query, Limit: page.DefaultLimit}
	b.ResetTimer()
	for b.Loop() {
		_ = runInTenant(database, search.TenantID, func(ctx context.Context) error {
			_, err := NewSignalRepository(database).SearchSignals(ctx, search)
			return err
		})
	}
}
