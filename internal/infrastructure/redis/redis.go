package redis

import (
	"context"
	"crypto/tls"
	"embed"
	"errors"
	"fmt"
	"io"
	"net"
	"path"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/tracing"
)

const (
	dependencyName = "redis"
	secureScheme   = "rediss://"
	scriptsFolder  = "scripts"
)

var ErrPlainTextConnection = errors.New("redis url must use rediss://")

//go:embed scripts
var scriptFiles embed.FS

type ConnectionSettings struct {
	URL            string
	Username       string
	Password       string
	TLS            *tls.Config
	DialTimeout    time.Duration
	CommandTimeout time.Duration
	PoolSize       int
}

type Connection struct {
	client  *goredis.Client
	scripts map[string]*goredis.Script
}

type nowReader interface {
	Now() time.Time
}

type tracingHook struct{}

func NewConnection(settings ConnectionSettings) (*Connection, error) {
	if !strings.HasPrefix(settings.URL, secureScheme) {
		return nil, ErrPlainTextConnection
	}
	options, err := goredis.ParseURL(settings.URL)
	if err != nil {
		return nil, fmt.Errorf("parsing redis url: %w", err)
	}
	host, _, hostErr := net.SplitHostPort(options.Addr)
	options.TLSConfig = settings.TLS.Clone()
	options.TLSConfig.MinVersion, options.TLSConfig.ServerName = tls.VersionTLS13, host
	options.Username, options.Password = settings.Username, settings.Password
	options.DialTimeout, options.ReadTimeout, options.WriteTimeout = settings.DialTimeout, settings.CommandTimeout, settings.CommandTimeout
	options.PoolSize = settings.PoolSize
	client := goredis.NewClient(options)
	client.AddHook(tracingHook{})
	scripts, scriptsErr := loadScripts()
	return &Connection{client: client, scripts: scripts}, errors.Join(wrapError("reading redis host", hostErr), wrapError("loading redis scripts", scriptsErr))
}

func (c *Connection) Name() string {
	return dependencyName
}

func (c *Connection) Open(ctx context.Context) error {
	return wrapError("pinging redis", c.client.Ping(ctx).Err())
}

func (c *Connection) Close(context.Context) error {
	return wrapError("closing redis", c.client.Close())
}

func (tracingHook) DialHook(next goredis.DialHook) goredis.DialHook {
	return next
}

func (tracingHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, command goredis.Cmder) error {
		ctx, end := tracing.StartSpan(ctx, "redis "+command.Name())
		err := next(ctx, command)
		end(ignoreMissingKey(err))
		return err
	}
}

func (tracingHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, commands []goredis.Cmder) error {
		ctx, end := tracing.StartSpan(ctx, "redis pipeline")
		err := next(ctx, commands)
		end(ignoreMissingKey(err))
		return err
	}
}

func loadScripts() (map[string]*goredis.Script, error) {
	scripts := map[string]*goredis.Script{}
	entries, errs := scriptFiles.ReadDir(scriptsFolder)
	for _, entry := range entries {
		source, err := scriptFiles.ReadFile(path.Join(scriptsFolder, entry.Name()))
		scripts[entry.Name()], errs = goredis.NewScript(string(source)), errors.Join(errs, err)
	}
	return scripts, errs
}

func ignoreMissingKey(err error) error {
	if errors.Is(err, goredis.Nil) {
		return nil
	}
	return err
}

func wrapError(operation string, err error) error {
	if err == nil {
		return nil
	}
	wrapped := fmt.Errorf("%s: %w", operation, err)
	if isUnavailable(err) {
		return &resilience.UnavailableError{Dependency: dependencyName, Cause: wrapped}
	}
	return wrapped
}

func isUnavailable(err error) bool {
	var networkError net.Error
	return errors.As(err, &networkError) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, goredis.ErrClosed) || errors.Is(err, io.EOF)
}
