package redis

import (
	"context"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	feedSeenPrefix   = "radar:feed-seen:"
	feedSeenLifetime = 7 * 24 * time.Hour
)

type FeedItemStore struct {
	client *goredis.Client
}

func NewFeedItemStore(connection *Connection) FeedItemStore {
	return FeedItemStore{client: connection.client}
}

func (s FeedItemStore) ListSeen(ctx context.Context, fingerprints []string) (map[string]bool, error) {
	pipeline := s.client.Pipeline()
	checks := make([]*goredis.IntCmd, 0, len(fingerprints))
	for _, fingerprint := range fingerprints {
		checks = append(checks, pipeline.Exists(ctx, feedSeenPrefix+fingerprint))
	}
	if _, err := pipeline.Exec(ctx); err != nil {
		return nil, wrapError("listing seen feed items", err)
	}
	seen := make(map[string]bool, len(fingerprints))
	for index, fingerprint := range fingerprints {
		seen[fingerprint] = checks[index].Val() == 1
	}
	return seen, nil
}

func (s FeedItemStore) RecordSeen(ctx context.Context, fingerprints []string) error {
	pipeline := s.client.Pipeline()
	for _, fingerprint := range fingerprints {
		pipeline.Set(ctx, feedSeenPrefix+fingerprint, "1", feedSeenLifetime)
	}
	_, err := pipeline.Exec(ctx)
	return wrapError("recording seen feed items", err)
}
