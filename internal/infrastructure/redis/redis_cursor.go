package redis

import (
	"context"

	goredis "github.com/redis/go-redis/v9"
)

const cursorKeyPrefix = "radar:cursor:"

type CursorStore struct {
	client *goredis.Client
}

func NewCursorStore(connection *Connection) CursorStore {
	return CursorStore{client: connection.client}
}

func (s CursorStore) ReadCursor(ctx context.Context, source string) (string, error) {
	cursor, err := s.client.Get(ctx, cursorKeyPrefix+source).Result()
	return cursor, wrapError("reading cursor", ignoreMissingKey(err))
}

func (s CursorStore) WriteCursor(ctx context.Context, source, cursor string) error {
	return wrapError("writing cursor", s.client.Set(ctx, cursorKeyPrefix+source, cursor, 0).Err())
}
