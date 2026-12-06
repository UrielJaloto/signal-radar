package source

import (
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	feedSource      = "feed"
	feedBodyLimit   = 5 << 20
	feedConcurrency = 4
)

var feedBreakerSettings = resilience.BreakerSettings{FailureThreshold: 5, OpenDuration: time.Hour, HalfOpenProbes: 1}

type SeenStore interface {
	ListSeen(ctx context.Context, fingerprints []string) (map[string]bool, error)
	RecordSeen(ctx context.Context, fingerprints []string) error
}

type FeedSettings struct {
	URLs         []string
	PollInterval time.Duration
}

type feedValidators struct {
	etag         string
	lastModified string
}

type FeedConnector struct {
	settings   FeedSettings
	client     *http.Client
	clock      afterClock
	poller     poller
	emitter    itemEmitter
	seen       SeenStore
	breakers   map[string]*resilience.Breaker
	mutex      sync.Mutex
	validators map[string]feedValidators
}

type feedDocument struct {
	XMLName xml.Name
	Channel struct {
		Items []rssItem `xml:"item"`
	} `xml:"channel"`
	Entries []atomEntry `xml:"entry"`
}

type rssItem struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	Description string `xml:"description"`
	GUID        string `xml:"guid"`
	Author      string `xml:"author"`
	PublishedAt string `xml:"pubDate"`
}

type atomEntry struct {
	Title string `xml:"title"`
	ID    string `xml:"id"`
	Links []struct {
		Href string `xml:"href,attr"`
	} `xml:"link"`
	Summary     string `xml:"summary"`
	Content     string `xml:"content"`
	Author      string `xml:"author>name"`
	PublishedAt string `xml:"published"`
	UpdatedAt   string `xml:"updated"`
}

type feedResult struct {
	items []ingestion.SourceItem
	err   error
}

func NewFeedConnector(settings FeedSettings, dependencies PollingDependencies, seen SeenStore) *FeedConnector {
	breakers := make(map[string]*resilience.Breaker, len(settings.URLs))
	for _, address := range settings.URLs {
		breakers[address] = resilience.NewBreaker(feedBreakerSettings, dependencies.Clock)
	}
	return &FeedConnector{
		settings: settings, client: dependencies.Client, clock: dependencies.Clock, seen: seen, breakers: breakers,
		poller:     newPoller(feedSource, settings.PollInterval, dependencies),
		emitter:    itemEmitter{source: feedSource, drops: dependencies.Drops},
		validators: map[string]feedValidators{},
	}
}

func (c *FeedConnector) Name() string {
	return feedSource
}

func (c *FeedConnector) Stream(ctx context.Context, _ string, emit func(context.Context, []ingestion.SourceItem) error) error {
	return c.poller.PollEvery(ctx, func(ctx context.Context) error { return c.poll(ctx, emit) })
}

func (c *FeedConnector) poll(ctx context.Context, emit func(context.Context, []ingestion.SourceItem) error) error {
	var failures []error
	for _, result := range c.fetchFeeds(ctx) {
		if result.err != nil {
			failures = append(failures, result.err)
			continue
		}
		if err := c.emitUnseen(ctx, result.items, emit); err != nil {
			return err
		}
	}
	if len(failures) > 0 {
		return &PollError{Source: feedSource, Cause: errors.Join(failures...)}
	}
	return nil
}

func (c *FeedConnector) fetchFeeds(ctx context.Context) []feedResult {
	results := make([]feedResult, len(c.settings.URLs))
	slots := make(chan struct{}, feedConcurrency)
	var group sync.WaitGroup
	for index, address := range c.settings.URLs {
		group.Add(1)
		slots <- struct{}{}
		go func() {
			defer func() { <-slots; group.Done() }()
			var items []ingestion.SourceItem
			err := c.breakers[address].Run(ctx, func(ctx context.Context) error {
				var fetchError error
				items, fetchError = c.fetchFeed(ctx, address)
				return fetchError
			})
			if errors.Is(err, resilience.ErrBreakerOpen) {
				err = nil
			}
			results[index] = feedResult{items: items, err: err}
		}()
	}
	group.Wait()
	return results
}

func (c *FeedConnector) fetchFeed(ctx context.Context, address string) ([]ingestion.SourceItem, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, err
	}
	c.mutex.Lock()
	validators := c.validators[address]
	c.mutex.Unlock()
	setHeaderIfPresent(request.Header, "If-None-Match", validators.etag)
	setHeaderIfPresent(request.Header, "If-Modified-Since", validators.lastModified)
	response, body, err := fetchBody(ctx, c.client, request, feedBodyLimit)
	if err != nil || response.StatusCode == http.StatusNotModified {
		return nil, wrapFeedError(address, err)
	}
	items, err := c.decodeFeed(body)
	if err != nil {
		return nil, wrapFeedError(address, err)
	}
	c.mutex.Lock()
	c.validators[address] = feedValidators{etag: response.Header.Get("ETag"), lastModified: response.Header.Get("Last-Modified")}
	c.mutex.Unlock()
	return items, nil
}

func (c *FeedConnector) emitUnseen(ctx context.Context, items []ingestion.SourceItem, emit func(context.Context, []ingestion.SourceItem) error) error {
	fingerprints := make([]string, len(items))
	for index, item := range items {
		fingerprints[index] = signal.CalculateFingerprint(feedSource, item.ExternalID)
	}
	seen, err := c.seen.ListSeen(ctx, fingerprints)
	if err != nil {
		return &PollError{Source: feedSource, Cause: fmt.Errorf("listing seen items: %w", err)}
	}
	for index, item := range items {
		if seen[fingerprints[index]] {
			continue
		}
		if err := c.emitter.EmitItem(ctx, emit, item); err != nil {
			return err
		}
		if err := c.seen.RecordSeen(ctx, fingerprints[index:index+1]); err != nil {
			return &PollError{Source: feedSource, Cause: fmt.Errorf("recording seen item: %w", err)}
		}
	}
	return nil
}

func (c *FeedConnector) decodeFeed(body []byte) ([]ingestion.SourceItem, error) {
	var document feedDocument
	if err := xml.Unmarshal(body, &document); err != nil {
		return nil, fmt.Errorf("decoding feed: %w", err)
	}
	if name := document.XMLName.Local; name != "rss" && name != "feed" {
		return nil, fmt.Errorf("unexpected feed root %q", name)
	}
	items := make([]ingestion.SourceItem, 0, len(document.Channel.Items)+len(document.Entries))
	for _, item := range document.Channel.Items {
		items = append(items, c.buildItem(feedEntry{identifier: item.GUID, link: item.Link, author: item.Author, title: item.Title, body: item.Description, publishedAt: parseFeedTime(item.PublishedAt)}))
	}
	for _, entry := range document.Entries {
		link := ""
		if len(entry.Links) > 0 {
			link = entry.Links[0].Href
		}
		published := parseFeedTime(cmp.Or(entry.PublishedAt, entry.UpdatedAt))
		items = append(items, c.buildItem(feedEntry{identifier: entry.ID, link: link, author: entry.Author, title: entry.Title, body: cmp.Or(entry.Summary, entry.Content), publishedAt: published}))
	}
	return items, nil
}

type feedEntry struct {
	identifier  string
	link        string
	author      string
	title       string
	body        string
	publishedAt time.Time
}

func (c *FeedConnector) buildItem(entry feedEntry) ingestion.SourceItem {
	publishedAt := entry.publishedAt
	if publishedAt.IsZero() {
		publishedAt = c.clock.Now().UTC()
	}
	return ingestion.SourceItem{
		ExternalID: cmp.Or(entry.identifier, entry.link), URL: entry.link, AuthorHandle: entry.author,
		Text: strings.TrimSpace(stripHTML(entry.title) + "\n\n" + stripHTML(entry.body)), PublishedAt: publishedAt,
	}
}

func parseFeedTime(text string) time.Time {
	for _, layout := range []string{time.RFC1123Z, time.RFC1123, time.RFC3339} {
		if parsed, err := time.Parse(layout, strings.TrimSpace(text)); err == nil {
			return parsed.UTC()
		}
	}
	return time.Time{}
}

func wrapFeedError(address string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("fetching %s: %w", address, err)
}

func setHeaderIfPresent(header http.Header, name, value string) {
	if value != "" {
		header.Set(name, value)
	}
}
