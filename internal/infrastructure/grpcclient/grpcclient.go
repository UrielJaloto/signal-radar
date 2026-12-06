package grpcclient

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
)

const roundRobinConfig = `{"loadBalancingConfig":[{"round_robin":{}}]}`

type ClientSettings struct {
	CallTimeout time.Duration
	Keepalive   time.Duration
}

type nowReader interface {
	Now() time.Time
}

type MutualDialSettings struct {
	Target   string
	TLSFiles mtls.TLSFiles
	Client   ClientSettings
	Clock    nowReader
}

func DialMutual(settings MutualDialSettings, options ...grpc.DialOption) (*grpc.ClientConn, error) {
	serverName, _, err := net.SplitHostPort(settings.Target)
	if err != nil {
		return nil, fmt.Errorf("reading server name of %s: %w", settings.Target, err)
	}
	clientTLS, err := mtls.BuildMutualClientConfig(settings.TLSFiles, serverName, settings.Clock)
	if err != nil {
		return nil, err
	}
	return Dial(settings.Target, clientTLS, settings.Client, options...)
}

func Dial(target string, tlsConfig *tls.Config, settings ClientSettings, options ...grpc.DialOption) (*grpc.ClientConn, error) {
	defaults := []grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: settings.Keepalive, Timeout: settings.Keepalive, PermitWithoutStream: true}),
		grpc.WithDefaultServiceConfig(roundRobinConfig),
	}
	connection, err := grpc.NewClient(target, append(defaults, options...)...)
	if err != nil {
		return nil, fmt.Errorf("creating grpc client for %s: %w", target, err)
	}
	return connection, nil
}

type caller struct {
	service string
	timeout time.Duration
}

func (c caller) applyDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, c.timeout)
}

func (c caller) translateError(err error, notFound error) error {
	switch status.Code(err) {
	case codes.NotFound:
		return fmt.Errorf("%w: %s", notFound, status.Convert(err).Message())
	case codes.Unavailable, codes.DeadlineExceeded:
		return &resilience.UnavailableError{Dependency: c.service, Cause: err}
	}
	return fmt.Errorf("calling %s: %w", c.service, err)
}

func encodeTimestamp(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value)
}

func decodeTimestamp(value *timestamppb.Timestamp) time.Time {
	if value == nil {
		return time.Time{}
	}
	return value.AsTime()
}

func invertMapping[K comparable, V comparable](mapping map[K]V) map[V]K {
	inverted := make(map[V]K, len(mapping))
	for key, value := range mapping {
		inverted[value] = key
	}
	return inverted
}
