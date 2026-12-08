package source

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	blueskyProfileURL    = "https://bsky.app/profile/"
	blueskyPostPath      = "/post/"
	blueskySource        = "bluesky"
	jetstreamReadLimit   = 1 << 20
	cursorRewind         = 5_000_000
	failuresBeforeSwitch = 3
	postCollection       = "app.bsky.feed.post"
)

type websocketConnection interface {
	Reader(ctx context.Context) (websocket.MessageType, io.Reader, error)
	CloseNow() error
}

type websocketDialer func(ctx context.Context, url string) (websocketConnection, error)

type JetstreamSettings struct {
	URLs        []string
	IdleTimeout time.Duration
}

type JetstreamConnector struct {
	settings    JetstreamSettings
	dialer      websocketDialer
	clock       afterClock
	reconnector Reconnector
	emitter     itemEmitter
	logger      *slog.Logger
}

type jetstreamEvent struct {
	DecentralizedID string `json:"did"`
	TimeUS          int64  `json:"time_us"`
	Kind            string `json:"kind"`
	Commit          struct {
		Operation  string `json:"operation"`
		Collection string `json:"collection"`
		RecordKey  string `json:"rkey"`
		Record     struct {
			Text      string   `json:"text"`
			Languages []string `json:"langs"`
			CreatedAt string   `json:"createdAt"`
		} `json:"record"`
	} `json:"commit"`
}

type streamState struct {
	cursor      string
	urlIndex    int
	failures    int
	urlFailures int
	emitError   error
}

func NewJetstreamConnector(settings JetstreamSettings, clock afterClock, backoff resilience.BackoffSettings, drops DropRecorder, logger *slog.Logger) *JetstreamConnector {
	return &JetstreamConnector{
		settings: settings, dialer: openWebsocket, clock: clock, reconnector: NewReconnector(backoff, clock),
		emitter: itemEmitter{source: blueskySource, drops: drops}, logger: logger,
	}
}

func openWebsocket(ctx context.Context, url string) (websocketConnection, error) {
	connection, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		return nil, err
	}
	connection.SetReadLimit(jetstreamReadLimit)
	return connection, nil
}

func (c *JetstreamConnector) Name() string {
	return blueskySource
}

func (c *JetstreamConnector) Source() string {
	return blueskySource
}

func (c *JetstreamConnector) Stream(ctx context.Context, startCursor string, emit func(context.Context, []ingestion.SourceItem) error) error {
	state := &streamState{cursor: startCursor}
	for {
		lost := c.readConnectionEvents(ctx, state, emit)
		if state.emitError != nil {
			return state.emitError
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.logger.WarnContext(ctx, "jetstream connection lost", slog.Int("url_index", state.urlIndex), slog.String("cursor", state.cursor), slog.Any("error", lost))
		state.recordFailure(len(c.settings.URLs))
		if err := c.reconnector.Wait(ctx, state.failures); err != nil {
			return err
		}
	}
}

func (c *JetstreamConnector) readConnectionEvents(ctx context.Context, state *streamState, emit func(context.Context, []ingestion.SourceItem) error) error {
	connection, err := c.dialer(ctx, buildJetstreamURL(c.settings.URLs[state.urlIndex], state.cursor))
	if err != nil {
		return fmt.Errorf("dialing jetstream: %w", err)
	}
	defer connection.CloseNow()
	readContext, stopWatching := c.watchIdleConnection(ctx)
	defer stopWatching()
	frames := startFrameReader(readContext, connection)
	defer frames.stop()
	for {
		batch, isOpen := frames.collectBatch()
		if err := c.emitPosts(ctx, state, batch, emit); err != nil {
			return err
		}
		if !isOpen {
			return frames.failure
		}
	}
}

func (c *JetstreamConnector) emitPosts(ctx context.Context, state *streamState, batch []*bytes.Buffer, emit func(context.Context, []ingestion.SourceItem) error) error {
	if len(batch) == 0 {
		return nil
	}
	state.failures, state.urlFailures = 0, 0
	posts := decodePosts(batch)
	if len(posts) == 0 {
		return nil
	}
	if err := c.emitter.EmitItems(ctx, emit, posts); err != nil {
		state.emitError = err
		return err
	}
	state.cursor = posts[len(posts)-1].Cursor
	return nil
}

type idleWatch struct {
	ctx      context.Context
	activity *atomic.Uint64
}

func (w idleWatch) recordActivity() {
	w.activity.Add(1)
}

func (c *JetstreamConnector) watchIdleConnection(ctx context.Context) (idleWatch, func()) {
	watchContext, cancel := context.WithCancel(ctx)
	watch := idleWatch{ctx: watchContext, activity: &atomic.Uint64{}}
	var group sync.WaitGroup
	group.Go(func() { c.cancelWhenIdle(watch, cancel) })
	return watch, func() {
		cancel()
		group.Wait()
	}
}

func (c *JetstreamConnector) cancelWhenIdle(watch idleWatch, cancel context.CancelFunc) {
	for {
		seen := watch.activity.Load()
		select {
		case <-watch.ctx.Done():
			return
		case <-c.clock.After(c.settings.IdleTimeout):
		}
		if watch.activity.Load() == seen {
			cancel()
			return
		}
	}
}

func (s *streamState) recordFailure(urlCount int) {
	s.failures++
	s.urlFailures++
	if s.urlFailures >= failuresBeforeSwitch {
		s.urlIndex = (s.urlIndex + 1) % urlCount
		s.urlFailures = 0
	}
}

func buildJetstreamURL(base, cursor string) string {
	address := base + "?wantedCollections=" + postCollection
	position, err := strconv.ParseInt(cursor, 10, 64)
	if err != nil {
		return address
	}
	return address + "&cursor=" + strconv.FormatInt(max(0, position-cursorRewind), 10)
}

func decodePost(message []byte) (ingestion.SourceItem, bool) {
	var event jetstreamEvent
	if err := json.Unmarshal(message, &event); err != nil {
		return ingestion.SourceItem{}, false
	}
	commit := event.Commit
	if event.Kind != "commit" || commit.Operation != "create" || commit.Collection != postCollection {
		return ingestion.SourceItem{}, false
	}
	item := ingestion.SourceItem{
		ExternalID: event.DecentralizedID + "/" + commit.RecordKey, URL: blueskyProfileURL + event.DecentralizedID + blueskyPostPath + commit.RecordKey,
		AuthorHandle: event.DecentralizedID, Text: commit.Record.Text, Cursor: strconv.FormatInt(event.TimeUS, 10),
		PublishedAt: time.UnixMicro(event.TimeUS).UTC(),
	}
	if len(commit.Record.Languages) > 0 {
		item.Language = commit.Record.Languages[0]
	}
	if created, err := time.Parse(time.RFC3339, commit.Record.CreatedAt); err == nil {
		item.PublishedAt = created.UTC()
	}
	return item, true
}
