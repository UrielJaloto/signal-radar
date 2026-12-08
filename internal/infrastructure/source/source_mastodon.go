package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	mastodonConnectorName = "mastodon"
	mastodonBodyLimit     = 2 << 20
	mastodonTimelinePath  = "https://%s/api/v1/timelines/tag/%s?limit=40"
	mastodonSinceQuery    = "&since_id="
)

type MastodonTag struct {
	Instance string
	Tag      string
}

type MastodonSettings struct {
	PollInterval time.Duration
	Tags         []MastodonTag
}

type MastodonConnector struct {
	client  *http.Client
	tags    []MastodonTag
	poller  poller
	emitter itemEmitter
}

type mastodonStatus struct {
	ID        string    `json:"id"`
	CreatedAt time.Time `json:"created_at"`
	URL       string    `json:"url"`
	Content   string    `json:"content"`
	Language  string    `json:"language"`
	Account   struct {
		Handle string `json:"acct"`
	} `json:"account"`
}

type mastodonCursors map[string]int64

func NewMastodonConnector(settings MastodonSettings, dependencies PollingDependencies) *MastodonConnector {
	return &MastodonConnector{
		client: dependencies.Client, tags: settings.Tags,
		poller:  newPoller(mastodonConnectorName, settings.PollInterval, dependencies),
		emitter: itemEmitter{source: mastodonConnectorName, drops: dependencies.Drops},
	}
}

func (c *MastodonConnector) Name() string {
	return mastodonConnectorName
}

func (c *MastodonConnector) Source() string {
	return signal.SourceMastodon
}

func (c *MastodonConnector) Stream(ctx context.Context, startCursor string, emit func(context.Context, []ingestion.SourceItem) error) error {
	cursors := parseMastodonCursors(startCursor)
	return c.poller.PollEvery(ctx, func(ctx context.Context) error { return c.poll(ctx, cursors, emit) })
}

func parseMastodonCursors(text string) mastodonCursors {
	cursors := mastodonCursors{}
	if json.Unmarshal([]byte(text), &cursors) != nil {
		return mastodonCursors{}
	}
	return cursors
}

func (c *MastodonConnector) poll(ctx context.Context, cursors mastodonCursors, emit func(context.Context, []ingestion.SourceItem) error) error {
	for _, tag := range c.tags {
		statuses, err := c.fetchTimeline(ctx, tag, cursors[tag.key()])
		if err != nil {
			return &PollError{Source: mastodonConnectorName, Cause: err}
		}
		if err := c.emitStatuses(ctx, tag, statuses, cursors, emit); err != nil {
			return err
		}
	}
	return nil
}

func (c *MastodonConnector) fetchTimeline(ctx context.Context, tag MastodonTag, sinceID int64) ([]mastodonStatus, error) {
	address := fmt.Sprintf(mastodonTimelinePath, tag.Instance, url.PathEscape(tag.Tag))
	if sinceID > 0 {
		address += mastodonSinceQuery + strconv.FormatInt(sinceID, 10)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, fmt.Errorf("building timeline request of %s: %w", tag.key(), err)
	}
	_, body, err := fetchBody(ctx, c.client, request, mastodonBodyLimit)
	if err != nil {
		return nil, fmt.Errorf("fetching timeline of %s: %w", tag.key(), err)
	}
	var statuses []mastodonStatus
	if err := json.Unmarshal(body, &statuses); err != nil {
		return nil, fmt.Errorf("decoding timeline of %s: %w", tag.key(), err)
	}
	return statuses, nil
}

func (c *MastodonConnector) emitStatuses(ctx context.Context, tag MastodonTag, statuses []mastodonStatus, cursors mastodonCursors, emit func(context.Context, []ingestion.SourceItem) error) error {
	key := tag.key()
	for index := len(statuses) - 1; index >= 0; index-- {
		status := statuses[index]
		id, err := strconv.ParseInt(status.ID, 10, 64)
		if err != nil || id <= cursors[key] {
			continue
		}
		cursors[key] = id
		cursor, encodeErr := cursors.encode()
		if err := errors.Join(encodeErr, c.emitter.EmitItem(ctx, emit, status.toSourceItem(tag, cursor))); err != nil {
			return err
		}
	}
	return nil
}

func (status mastodonStatus) toSourceItem(tag MastodonTag, cursor string) ingestion.SourceItem {
	return ingestion.SourceItem{
		ExternalID: tag.Instance + "/" + status.ID, URL: status.URL, AuthorHandle: status.Account.Handle,
		Text: stripHTML(status.Content), PublishedAt: status.CreatedAt, Cursor: cursor,
	}
}

func (cursors mastodonCursors) encode() (string, error) {
	encoded, err := json.Marshal(cursors)
	return string(encoded), err
}

func (tag MastodonTag) key() string {
	return tag.Instance + "#" + tag.Tag
}
