package redis

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	documentHistoryPrefix   = "radar:document-history:"
	documentHistoryLifetime = 30 * 24 * time.Hour
)

type DocumentHistoryStore struct {
	client *goredis.Client
}

type documentSnapshots struct {
	Older []string `json:"older"`
	Newer []string `json:"newer"`
}

func NewDocumentHistoryStore(connection *Connection) DocumentHistoryStore {
	return DocumentHistoryStore{client: connection.client}
}

func (s DocumentHistoryStore) ReadSnapshots(ctx context.Context, targetKey string) ([]string, []string, error) {
	encoded, err := s.client.Get(ctx, documentHistoryPrefix+targetKey).Bytes()
	if errors.Is(err, goredis.Nil) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, wrapError("reading document history", err)
	}
	var snapshots documentSnapshots
	if err := json.Unmarshal(encoded, &snapshots); err != nil {
		return nil, nil, wrapError("decoding document history", err)
	}
	return snapshots.Older, snapshots.Newer, nil
}

func (s DocumentHistoryStore) WriteSnapshots(ctx context.Context, targetKey string, older, newer []string) error {
	encoded, err := json.Marshal(documentSnapshots{Older: older, Newer: newer})
	if err != nil {
		return wrapError("encoding document history", err)
	}
	return wrapError("writing document history", s.client.Set(ctx, documentHistoryPrefix+targetKey, encoded, documentHistoryLifetime).Err())
}
