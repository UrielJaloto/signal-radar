package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const seedBatch = 5000

type seedRow struct {
	TenantID    string   `json:"tenant_id"`
	WatchIDs    []string `json:"watch_ids"`
	Fingerprint string   `json:"fingerprint"`
	seedOrigin
	seedContent
	seedClassification
	seedTimes
}

type seedOrigin struct {
	Source       string `json:"source"`
	ExternalID   string `json:"external_id"`
	URL          string `json:"url"`
	AuthorHandle string `json:"author_handle"`
}

type seedContent struct {
	Language   string `json:"language"`
	Text       string `json:"text"`
	FoldedText string `json:"folded_text"`
}

type seedClassification struct {
	Topics       []string `json:"topics"`
	Sentiment    string   `json:"sentiment"`
	IsJobPosting bool     `json:"is_job_posting"`
	Summary      string   `json:"summary"`
}

type seedTimes struct {
	PublishedAt  time.Time `json:"published_at"`
	ReceivedAt   time.Time `json:"received_at"`
	ClassifiedAt time.Time `json:"classified_at"`
}

type SeedSettings struct {
	DatabaseURL string
	TenantID    string
	WatchID     string
	Rows        int
}

const seedWords = 12

func buildSeedRows(settings SeedSettings, offset, count int, random *rand.Rand) []seedRow {
	rows := make([]seedRow, 0, count)
	now := time.Now().UTC()
	for index := offset; index < offset+count; index++ {
		text := buildSeedText(random)
		key := fmt.Sprintf("seed%010d", index)
		rows = append(rows, seedRow{
			TenantID: settings.TenantID, WatchIDs: []string{settings.WatchID}, Fingerprint: key, Source: "bluesky", ExternalID: key,
			URL: "https://bsky.app/profile/seed/post/" + key, AuthorHandle: "seed", Language: "en", Text: text, FoldedText: text,
			Topics: []string{"engineering"}, Sentiment: "neutral", Summary: "seeded signal",
			PublishedAt: now.Add(-time.Duration(index) * time.Second), ReceivedAt: now, ClassifiedAt: now,
		})
	}
	return rows
}

func Seed(ctx context.Context, settings SeedSettings) (int, error) {
	connection, err := pgx.Connect(ctx, settings.DatabaseURL)
	if err != nil {
		return 0, fmt.Errorf("connecting: %w", err)
	}
	defer connection.Close(context.WithoutCancel(ctx))
	random := rand.New(rand.NewPCG(uint64(settings.Rows), 11))
	inserted := 0
	for offset := 0; offset < settings.Rows; offset += seedBatch {
		count, err := insertBatch(ctx, connection, settings.TenantID, buildSeedRows(settings, offset, min(seedBatch, settings.Rows-offset), random))
		if err != nil {
			return inserted, fmt.Errorf("batch at %d: %w", offset, err)
		}
		inserted += count
	}
	return inserted, nil
}

func insertBatch(ctx context.Context, connection *pgx.Conn, tenantID string, rows []seedRow) (int, error) {
	encoded, err := json.Marshal(rows)
	if err != nil {
		return 0, fmt.Errorf("encoding seed rows: %w", err)
	}
	var inserted int
	err = pgx.BeginFunc(ctx, connection, func(transaction pgx.Tx) error {
		if _, err := transaction.Exec(ctx, "SELECT set_config('radar.tenant_id', $1, true)", tenantID); err != nil {
			return err
		}
		return transaction.QueryRow(ctx, "SELECT signals.insert_signals($1::jsonb)", string(encoded)).Scan(&inserted)
	})
	return inserted, err
}

func buildSeedText(random *rand.Rand) string {
	words := make([]string, 0, seedWords)
	for range seedWords {
		words = append(words, vocabulary[random.IntN(len(vocabulary))])
	}
	return strings.Join(words, " ")
}
