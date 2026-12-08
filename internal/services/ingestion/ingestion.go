package ingestion

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

const finalCursorWriteTimeout = 5 * time.Second

var dropReasons = map[error]string{
	signal.ErrEmptyText:             "empty",
	signal.ErrInvalidURL:            "invalid_url",
	signal.ErrInvalidExternalID:     "invalid_external_id",
	signal.ErrMissingPublishedAt:    "missing_published_at",
	signal.ErrMissingWithdrawnAt:    "missing_published_at",
	signal.ErrTooManyAttributes:     "invalid_attributes",
	signal.ErrInvalidAttributeKey:   "invalid_attributes",
	signal.ErrAttributeValueTooLong: "invalid_attributes",
}

type Connector interface {
	Name() string
	Source() string
	Stream(ctx context.Context, startCursor string, emit func(context.Context, []SourceItem) error) error
}

type RawPublisher interface {
	PublishRaw(ctx context.Context, raw RawSignal) error
	Checkpoint(source string) <-chan error
}

type CursorStore interface {
	ReadCursor(ctx context.Context, source string) (string, error)
	WriteCursor(ctx context.Context, source, cursor string) error
}

type Clock interface {
	Now() time.Time
}

type DroppedItemsError struct {
	Reasons []string
}

func (e *DroppedItemsError) Error() string {
	return "dropped source items: " + strings.Join(e.Reasons, ", ")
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
	unwritten     int
	lastCursor    string
	sealedCursor  string
	writtenCursor string
	pending       []pendingCheckpoint
}

type ServiceDependencies struct {
	Publisher      RawPublisher
	Cursors        CursorStore
	Clock          Clock
	CursorInterval int
}

func NewServices(available []Connector, enabledSources []string, dependencies ServiceDependencies) []*Service {
	services := make([]*Service, 0, len(available))
	var enabled []Connector
	for _, source := range enabledSources {
		enabled = append(enabled, filterBySource(available, source)...)
	}
	for _, connector := range enabled {
		services = append(services, NewService(connector, dependencies.Publisher, dependencies.Cursors, dependencies.Clock, dependencies.CursorInterval))
	}
	return services
}

func filterBySource(available []Connector, source string) []Connector {
	return slices.DeleteFunc(slices.Clone(available), func(connector Connector) bool { return connector.Source() != source })
}

func NewService(connector Connector, publisher RawPublisher, cursors CursorStore, clock Clock, cursorInterval int) *Service {
	return &Service{connector: connector, publisher: publisher, cursors: cursors, clock: clock, cursorInterval: cursorInterval}
}

func (s *Service) Name() string {
	return s.connector.Name()
}

func (s *Service) Run(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	startCursor, err := s.cursors.ReadCursor(ctx, s.connector.Name())
	if err != nil {
		return fmt.Errorf("reading cursor of %s: %w", s.connector.Name(), err)
	}
	run := &connectorRun{service: s, lastCursor: startCursor, sealedCursor: startCursor, writtenCursor: startCursor}
	streamError := s.connector.Stream(ctx, startCursor, run.emitBatch)
	if err := run.writeFinalCursor(ctx); err != nil {
		return errors.Join(streamError, err)
	}
	if streamError != nil {
		return fmt.Errorf("streaming %s: %w", s.connector.Name(), streamError)
	}
	return nil
}

func (r *connectorRun) emitBatch(ctx context.Context, items []SourceItem) error {
	if len(items) == 0 {
		return nil
	}
	outcome := r.service.publishChunks(ctx, items)
	if outcome.err != nil {
		return outcome.err
	}
	if outcome.published > 0 {
		r.unwritten += outcome.published
		r.lastCursor = items[len(items)-1].Cursor
	}
	if r.unwritten >= r.service.cursorInterval {
		r.checkpoint()
	}
	if err := r.writeAcknowledged(ctx, maximumPendingCheckpoints); err != nil {
		return err
	}
	if len(outcome.dropReasons) > 0 {
		return &DroppedItemsError{Reasons: outcome.dropReasons}
	}
	return nil
}

func findDropReason(err error) (string, bool) {
	if err == nil {
		return "", false
	}
	for cause, reason := range dropReasons {
		if errors.Is(err, cause) {
			return reason, true
		}
	}
	return "", false
}

func (r *connectorRun) writeFinalCursor(ctx context.Context) error {
	if r.lastCursor != r.sealedCursor {
		r.checkpoint()
	}
	if len(r.pending) == 0 {
		return nil
	}
	finalContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalCursorWriteTimeout)
	defer cancel()
	return r.writeAcknowledged(finalContext, 0)
}
