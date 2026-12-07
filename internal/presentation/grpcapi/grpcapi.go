package grpcapi

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/deliverylog"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

const (
	maximumReceiveSize = 4 << 20
	minimumPingPeriod  = 10 * time.Second
	internalMessage    = "internal error"
	unavailableMessage = "dependency unavailable"
)

var validationErrors = []error{
	indexing.ErrMissingTenant, indexing.ErrMissingWatch, trending.ErrMissingTenant, trending.ErrMissingWatch,
	deliverylog.ErrMissingTenant, deliverylog.ErrMissingRule, page.ErrInvalidLimit, page.ErrInvalidCursor,
	watch.ErrInvalidQuery, trend.ErrInvalidWindow, indexing.ErrInvalidStatus,
}

func NewServer(tlsConfig *tls.Config, logger *slog.Logger, options ...grpc.ServerOption) *grpc.Server {
	baseOptions := []grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(tlsConfig)),
		grpc.ChainUnaryInterceptor(logCall(logger), recoverPanic(logger)),
		grpc.MaxRecvMsgSize(maximumReceiveSize),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: minimumPingPeriod, PermitWithoutStream: true}),
	}
	server := grpc.NewServer(append(baseOptions, options...)...)
	healthv1.RegisterHealthServer(server, health.NewServer())
	return server
}

func logCall(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, request any, information *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		response, err := handler(ctx, request)
		logger.InfoContext(ctx, "grpc call served", "method", information.FullMethod, "code", status.Code(err).String())
		return response, err
	}
}

func recoverPanic(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, request any, information *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (response any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(ctx, "grpc handler panicked", "method", information.FullMethod, "panic", recovered)
				response, err = nil, status.Error(codes.Internal, internalMessage)
			}
		}()
		return handler(ctx, request)
	}
}

func toStatus(err error) error {
	var outage interface{ Unavailable() bool }
	switch {
	case errors.As(err, &outage) && outage.Unavailable():
		return status.Error(codes.Unavailable, unavailableMessage)
	case slices.ContainsFunc(validationErrors, func(sentinel error) bool { return errors.Is(err, sentinel) }):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, indexing.ErrSignalNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	return status.Error(codes.Internal, internalMessage)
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
