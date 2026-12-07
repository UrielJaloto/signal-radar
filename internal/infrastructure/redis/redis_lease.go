package redis

import (
	"context"
	"crypto/rand"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const leasePrefix = "radar:lease:"

type Lease struct {
	client   *goredis.Client
	script   *goredis.Script
	key      string
	holder   string
	lifetime time.Duration
}

func NewLease(connection *Connection, name string, lifetime time.Duration) Lease {
	return Lease{client: connection.client, script: loadScripts("lease.lua"), key: leasePrefix + name, holder: rand.Text(), lifetime: lifetime}
}

func (l Lease) TryAcquire(ctx context.Context) (bool, error) {
	acquired, err := l.script.Run(ctx, l.client, []string{l.key}, l.holder, l.lifetime.Milliseconds()).Int()
	if err != nil {
		return false, wrapError("acquiring lease", err)
	}
	return acquired == 1, nil
}
