package source

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/coder/websocket"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	blueskySource        = "bluesky"
	jetstreamReadLimit   = 1 << 20
	cursorRewind         = 5_000_000
	failuresBeforeSwitch = 3
	postCollection       = "app.bsky.feed.post"
)

type websocketConnection interface {
	Read(ctx context.Context) (websocket.MessageType, []byte, error)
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

func (c *JetstreamConnector) Stream(ctx context.Context, startCursor string, emit func(context.Context, ingestion.SourceItem) error) error {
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

func (c *JetstreamConnector) readConnectionEvents(ctx context.Context, state *streamState, emit func(context.Context, ingestion.SourceItem) error) error {
	connection, err := c.dialer(ctx, buildJetstreamURL(c.settings.URLs[state.urlIndex], state.cursor))
	if err != nil {
		return fmt.Errorf("dialing jetstream: %w", err)
	}
	defer connection.CloseNow()
	for {
		message, err := c.readMessage(ctx, connection)
		if err != nil {
			return fmt.Errorf("reading jetstream: %w", err)
		}
		state.failures, state.urlFailures = 0, 0
		item, isPost := decodePost(message)
		if !isPost {
			continue
		}
		if err := c.emitter.EmitItem(ctx, emit, item); err != nil {
			state.emitError = err
			return err
		}
		state.cursor = item.Cursor
	}
}

func (c *JetstreamConnector) readMessage(ctx context.Context, connection websocketConnection) ([]byte, error) {
	readContext, cancel := context.WithCancel(ctx)
	defer cancel()
	idle := c.clock.After(c.settings.IdleTimeout)
	go func() {
		select {
		case <-idle:
			cancel()
		case <-readContext.Done():
		}
	}()
	_, message, err := connection.Read(readContext)
	return message, err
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
		ExternalID: event.DecentralizedID + "/" + commit.RecordKey, URL: "https://bsky.app/profile/" + event.DecentralizedID + "/post/" + commit.RecordKey,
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
