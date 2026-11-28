package redis

import (
	"context"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const revokedSessionPrefix = "radar:revoked-session:"

type SessionRevoker struct {
	client *goredis.Client
}

func NewSessionRevoker(connection *Connection) SessionRevoker {
	return SessionRevoker{client: connection.client}
}

func (r SessionRevoker) RevokeSession(ctx context.Context, sessionID string, until time.Time) error {
	err := r.client.Do(ctx, "SET", revokedSessionPrefix+sessionID, "1", "PXAT", until.UnixMilli()).Err()
	return wrapError("revoking session", err)
}

func (r SessionRevoker) IsRevoked(ctx context.Context, sessionID string) (bool, error) {
	count, err := r.client.Exists(ctx, revokedSessionPrefix+sessionID).Result()
	return count == 1, wrapError("checking session revocation", err)
}
