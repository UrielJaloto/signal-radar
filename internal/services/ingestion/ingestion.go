package ingestion

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

const finalCursorWriteTimeout = 5 * time.Second

var dropReasons = map[error]string{
	signal.ErrEmptyText:          "empty",
	signal.ErrInvalidURL:         "invalid_url",
	signal.ErrInvalidExternalID:  "invalid_external_id",
	signal.ErrMissingPublishedAt: "missing_published_at",
}

type Connector interface {
	Name() string
	Stream(ctx context.Context, startCursor string, emit func(context.Context, SourceItem) error) error
}

type RawPublisher interface {
	PublishRaw(ctx context.Context, raw RawSignal) error
	AwaitPublished(ctx context.Context, source string) error
}

type CursorStore interface {
	ReadCursor(ctx context.Context, source string) (string, error)
	WriteCursor(ctx context.Context, source, cursor string) error
}

type Clock interface {
	Now() time.Time
}

type DroppedItemError struct {
	Reason string
}

func (e *DroppedItemError) Error() string {
	return "dropped source item: " + e.Reason
}

type Service struct {
	connector      Connector
	publisher      RawPublisher
	cursors        CursorStore
	clock          Clock
	cursorInterval int
}

type connectorRun struct {
	service       *Service
	published     int
	lastCursor    string
	writtenCursor string
}

func NewService(connector Connector, publisher RawPublisher, cursors CursorStore, clock Clock, cursorInterval int) *Service {
	return &Service{connector: connector, publisher: publisher, cursors: cursors, clock: clock, cursorInterval: cursorInterval}
}

func (s *Service) RunConnector(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	startCursor, err := s.cursors.ReadCursor(ctx, s.connector.Name())
	if err != nil {
		return fmt.Errorf("reading cursor of %s: %w", s.connector.Name(), err)
	}
	run := &connectorRun{service: s, lastCursor: startCursor, writtenCursor: startCursor}
	streamError := s.connector.Stream(ctx, startCursor, run.emitItem)
	if err := run.writeFinalCursor(ctx); err != nil {
		return errors.Join(streamError, err)
	}
	if streamError != nil {
		return fmt.Errorf("streaming %s: %w", s.connector.Name(), streamError)
	}
	return nil
}

func (r *connectorRun) emitItem(ctx context.Context, item SourceItem) error {
	built, err := signal.NewSignal(signal.SignalInput{
		Source: r.service.connector.Name(), ExternalID: item.ExternalID, URL: item.URL, AuthorHandle: item.AuthorHandle,
		Language: item.Language, Text: item.Text, PublishedAt: item.PublishedAt, ReceivedAt: r.service.clock.Now(),
	})
	if err != nil {
		return toDropError(err)
	}
	if err := r.service.publisher.PublishRaw(ctx, toRawSignal(built)); err != nil {
		return fmt.Errorf("publishing raw signal: %w", err)
	}
	r.published++
	r.lastCursor = item.Cursor
	if r.published%r.service.cursorInterval == 0 {
		return r.writeCursor(ctx)
	}
	return nil
}

func toDropError(err error) error {
	for cause, reason := range dropReasons {
		if errors.Is(err, cause) {
			return &DroppedItemError{Reason: reason}
		}
	}
	return err
}

func (r *connectorRun) writeFinalCursor(ctx context.Context) error {
	if r.lastCursor == r.writtenCursor {
		return nil
	}
	finalContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalCursorWriteTimeout)
	defer cancel()
	return r.writeCursor(finalContext)
}

func (r *connectorRun) writeCursor(ctx context.Context) error {
	if err := r.service.publisher.AwaitPublished(ctx, r.service.connector.Name()); err != nil {
		return fmt.Errorf("awaiting published signals: %w", err)
	}
	if err := r.service.cursors.WriteCursor(ctx, r.service.connector.Name(), r.lastCursor); err != nil {
		return fmt.Errorf("writing cursor: %w", err)
	}
	r.writtenCursor = r.lastCursor
	return nil
}
