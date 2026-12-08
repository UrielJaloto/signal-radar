package redis

import (
	"context"
	"crypto/rand"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	leasePrefix         = "radar:lease:"
	leaseReleaseTimeout = 5 * time.Second
)

type Lease struct {
	client   *goredis.Client
	script   *goredis.Script
	release  *goredis.Script
	key      string
	holder   string
	lifetime time.Duration
}

func NewLease(connection *Connection, name string, lifetime time.Duration) Lease {
	return Lease{
		client: connection.client, script: connection.scripts["lease.lua"], release: connection.scripts["lease_release.lua"],
		key: leasePrefix + name, holder: rand.Text(), lifetime: lifetime,
	}
}

func (l Lease) TryAcquire(ctx context.Context) (bool, error) {
	acquired, err := l.script.Run(ctx, l.client, []string{l.key}, l.holder, l.lifetime.Milliseconds()).Int()
	if err != nil {
		return false, wrapError("acquiring lease", err)
	}
	return acquired == 1, nil
}

func (l Lease) Release(ctx context.Context) error {
	return wrapError("releasing lease", l.release.Run(ctx, l.client, []string{l.key}, l.holder).Err())
}

func (l Lease) ReleaseOnShutdown(ctx context.Context) error {
	<-ctx.Done()
	released, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaseReleaseTimeout)
	defer cancel()
	return l.Release(released)
}
