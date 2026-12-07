package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
)

const (
	insertSignalsStatement = "SELECT signals.insert_signals($1)"
	purgeSignalsStatement  = "SELECT signals.purge_expired($1, $2)"
	withdrawStatement      = "SELECT signals.withdraw_signals($1)"
	updateStatusStatement  = "UPDATE signals.signal SET status = $3 WHERE tenant_id = $1 AND fingerprint = $2"
	summaryScope           = " FROM signals.signal WHERE tenant_id = $1 AND $2::uuid = ANY (watch_ids) AND ($3::timestamptz IS NULL OR published_at >= $3) AND ($4::timestamptz IS NULL OR published_at < $4)"
	countBySourceStatement = "SELECT source, count(*)" + summaryScope + " GROUP BY source"
	countBySentiment       = "SELECT sentiment, count(*)" + summaryScope + " GROUP BY sentiment"
	countTopTopics         = "SELECT topic, count(*) AS total FROM (SELECT unnest(topics) AS topic" + summaryScope + ") AS listed GROUP BY topic ORDER BY total DESC, topic LIMIT 10"
)

type SignalRepository struct {
	database *Database
}

type namedCount struct {
	name  string
	count int64
}

func NewSignalRepository(database *Database) SignalRepository {
	return SignalRepository{database: database}
}

func (r SignalRepository) InsertSignals(ctx context.Context, signals []indexing.StoredSignal) (int, error) {
	records := make([]map[string]any, 0, len(signals))
	for _, stored := range signals {
		records = append(records, buildSignalRecord(stored))
	}
	return countMatchingRows(ctx, r.database, rowQuery{statement: insertSignalsStatement, arguments: []any{records}})
}

func (r SignalRepository) WithdrawSignals(ctx context.Context, fingerprints []string) (int, error) {
	return countMatchingRows(ctx, r.database, rowQuery{statement: withdrawStatement, arguments: []any{fingerprints}})
}

func (r SignalRepository) UpdateStatus(ctx context.Context, change indexing.StatusChange) (bool, error) {
	result, err := selectQuerier(ctx, r.database).Exec(ctx, updateStatusStatement, change.TenantID, change.Fingerprint, change.Status)
	if err != nil {
		return false, wrapError("updating signal status", err)
	}
	return result.RowsAffected() == 1, nil
}

func (r SignalRepository) DeleteOlderThan(ctx context.Context, before time.Time, batchSize int) (int, error) {
	return countMatchingRows(ctx, r.database, rowQuery{statement: purgeSignalsStatement, arguments: []any{before, batchSize}})
}

func (r SignalRepository) SearchSignals(ctx context.Context, query indexing.SearchQuery) ([]indexing.StoredSignal, error) {
	statement, arguments := buildSearchStatement(query)
	rows, _ := selectQuerier(ctx, r.database).Query(ctx, statement, arguments...)
	found, err := pgx.CollectRows(rows, scanSignal)
	return found, wrapError("searching signals", err)
}

func (r SignalRepository) SummarizeSignals(ctx context.Context, query indexing.SummaryQuery) (indexing.Summary, error) {
	arguments := []any{query.TenantID, query.WatchID, toNullableTime(query.From), toNullableTime(query.To)}
	bySource, sourceError := r.countGroups(ctx, rowQuery{statement: countBySourceStatement, arguments: arguments})
	bySentiment, sentimentError := r.countGroups(ctx, rowQuery{statement: countBySentiment, arguments: arguments})
	topTopics, topicError := r.countGroups(ctx, rowQuery{statement: countTopTopics, arguments: arguments})
	if err := firstError(sourceError, sentimentError, topicError); err != nil {
		return indexing.Summary{}, err
	}
	summary := indexing.Summary{BySource: map[string]int64{}, BySentiment: map[string]int64{}, TopTopics: []indexing.TopicCount{}}
	for _, group := range bySource {
		summary.BySource[group.name] = group.count
	}
	for _, group := range bySentiment {
		summary.BySentiment[group.name] = group.count
	}
	for _, group := range topTopics {
		summary.TopTopics = append(summary.TopTopics, indexing.TopicCount{Topic: group.name, Count: group.count})
	}
	return summary, nil
}

func (r SignalRepository) countGroups(ctx context.Context, query rowQuery) ([]namedCount, error) {
	rows, _ := selectQuerier(ctx, r.database).Query(ctx, query.statement, query.arguments...)
	groups, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (namedCount, error) {
		var group namedCount
		return group, row.Scan(&group.name, &group.count)
	})
	return groups, wrapError("summarizing signals", err)
}

func scanSignal(row pgx.CollectableRow) (indexing.StoredSignal, error) {
	var stored indexing.StoredSignal
	err := row.Scan(&stored.TenantID, &stored.WatchIDs, &stored.Fingerprint, &stored.Source, &stored.ExternalID, &stored.URL,
		&stored.AuthorHandle, &stored.Language, &stored.Text, &stored.FoldedText, &stored.Topics, &stored.Sentiment,
		&stored.IsJobPosting, &stored.Summary, &stored.PublishedAt, &stored.ReceivedAt, &stored.ClassifiedAt,
		&stored.ContentKey, &stored.Attributes, &stored.URLs, &stored.Sources, &stored.Status)
	stored.PublishedAt, stored.ReceivedAt, stored.ClassifiedAt = stored.PublishedAt.UTC(), stored.ReceivedAt.UTC(), stored.ClassifiedAt.UTC()
	return stored, err
}

func buildSignalRecord(stored indexing.StoredSignal) map[string]any {
	return map[string]any{
		"tenant_id": stored.TenantID, "watch_ids": toTextArray(stored.WatchIDs), "fingerprint": stored.Fingerprint,
		"source": stored.Source, "external_id": stored.ExternalID, "url": stored.URL, "author_handle": stored.AuthorHandle,
		"language": stored.Language, "text": stored.Text, "folded_text": stored.FoldedText,
		"topics": toTextArray(stored.Topics), "sentiment": stored.Sentiment, "is_job_posting": stored.IsJobPosting,
		"summary": stored.Summary, "published_at": stored.PublishedAt, "received_at": stored.ReceivedAt,
		"classified_at": stored.ClassifiedAt, "content_key": stored.ContentKey, "attributes": toAttributeObject(stored.Attributes),
		"source_identity": stored.SourceID,
	}
}

func toAttributeObject(attributes map[string]string) map[string]string {
	if attributes == nil {
		return map[string]string{}
	}
	return attributes
}

func firstError(candidates ...error) error {
	for _, err := range candidates {
		if err != nil {
			return err
		}
	}
	return nil
}
