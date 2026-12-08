package source

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	hackerNewsItemURL    = "https://news.ycombinator.com/item?id="
	hackerNewsSource     = "hackernews"
	hackerNewsBodyLimit  = 1 << 20
	hackerNewsTickLimit  = 500
	hackerNewsWorkers    = 8
	hackerNewsFirstRun   = 100
	nullTicksBeforeSkip  = 10
	unavailableDropCause = "unavailable"
)

var hackerNewsTypes = []string{"story", "comment", "job"}

type HackerNewsSettings struct {
	BaseURL      string
	PollInterval time.Duration
}

type HackerNewsConnector struct {
	fetcher hackerNewsFetcher
	poller  poller
	emitter itemEmitter
}

type hackerNewsFetcher struct {
	baseURL string
	client  *http.Client
	source  string
}

type hackerNewsItem struct {
	ID        int64   `json:"id"`
	Type      string  `json:"type"`
	Author    string  `json:"by"`
	Time      int64   `json:"time"`
	Title     string  `json:"title"`
	Text      string  `json:"text"`
	ChildIDs  []int64 `json:"kids"`
	IsDeleted bool    `json:"deleted"`
	IsDead    bool    `json:"dead"`
}

type fetchedItem struct {
	item *hackerNewsItem
	err  error
}

type hackerNewsRun struct {
	position  int64
	nullTicks map[int64]int
	emit      func(context.Context, []ingestion.SourceItem) error
}

func NewHackerNewsConnector(settings HackerNewsSettings, dependencies PollingDependencies) *HackerNewsConnector {
	return &HackerNewsConnector{
		fetcher: hackerNewsFetcher{baseURL: settings.BaseURL, client: dependencies.Client, source: hackerNewsSource},
		poller:  newPoller(hackerNewsSource, settings.PollInterval, dependencies),
		emitter: itemEmitter{source: hackerNewsSource, drops: dependencies.Drops},
	}
}

func (c *HackerNewsConnector) Name() string {
	return hackerNewsSource
}

func (c *HackerNewsConnector) Source() string {
	return hackerNewsSource
}

func (c *HackerNewsConnector) Stream(ctx context.Context, startCursor string, emit func(context.Context, []ingestion.SourceItem) error) error {
	position, err := strconv.ParseInt(startCursor, 10, 64)
	if err != nil {
		position = -1
	}
	run := &hackerNewsRun{position: position, nullTicks: map[int64]int{}, emit: emit}
	return c.poller.PollEvery(ctx, func(ctx context.Context) error { return c.poll(ctx, run) })
}

func (c *HackerNewsConnector) poll(ctx context.Context, run *hackerNewsRun) error {
	var newestItemID int64
	if err := c.fetcher.fetchJSON(ctx, "/maxitem.json", &newestItemID); err != nil {
		return err
	}
	if run.position < 0 {
		run.position = newestItemID - hackerNewsFirstRun
	}
	ids := make([]int64, 0, hackerNewsTickLimit)
	for id := run.position + 1; id <= newestItemID && len(ids) < hackerNewsTickLimit; id++ {
		ids = append(ids, id)
	}
	for index, fetched := range c.fetcher.fetchItems(ctx, ids) {
		if isDone, err := c.handleItem(ctx, run, ids[index], fetched); isDone || err != nil {
			return err
		}
	}
	return nil
}

func (c *HackerNewsConnector) handleItem(ctx context.Context, run *hackerNewsRun, id int64, fetched fetchedItem) (bool, error) {
	if fetched.err != nil {
		return true, fetched.err
	}
	if fetched.item == nil {
		run.nullTicks[id]++
		if run.nullTicks[id] < nullTicksBeforeSkip {
			return true, nil
		}
		c.emitter.drops.CountDropped(hackerNewsSource, unavailableDropCause)
	}
	delete(run.nullTicks, id)
	run.position = id
	item := fetched.item
	if item == nil || item.IsDeleted || item.IsDead || !slices.Contains(hackerNewsTypes, item.Type) {
		return false, nil
	}
	return false, c.emitter.EmitItem(ctx, run.emit, item.toSourceItem())
}

func (f hackerNewsFetcher) fetchItems(ctx context.Context, ids []int64) []fetchedItem {
	results := make([]fetchedItem, len(ids))
	slots := make(chan struct{}, hackerNewsWorkers)
	var group sync.WaitGroup
	for index, id := range ids {
		group.Add(1)
		slots <- struct{}{}
		go func() {
			defer func() { <-slots; group.Done() }()
			var item *hackerNewsItem
			err := f.fetchJSON(ctx, "/item/"+strconv.FormatInt(id, 10)+".json", &item)
			results[index] = fetchedItem{item: item, err: err}
		}()
	}
	group.Wait()
	return results
}

func (f hackerNewsFetcher) fetchJSON(ctx context.Context, path string, target any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, f.baseURL+path, nil)
	if err == nil {
		_, body, fetchError := fetchBody(ctx, f.client, request, hackerNewsBodyLimit)
		err = fetchError
		if err == nil {
			err = json.Unmarshal(body, target)
		}
	}
	if err != nil {
		return &PollError{Source: f.source, Cause: fmt.Errorf("fetching %s: %w", path, err)}
	}
	return nil
}

func (item *hackerNewsItem) toSourceItem() ingestion.SourceItem {
	id := strconv.FormatInt(item.ID, 10)
	return ingestion.SourceItem{
		ExternalID: id, URL: hackerNewsItemURL + id, AuthorHandle: item.Author,
		Text: strings.TrimSpace(item.Title + "\n\n" + stripHTML(item.Text)), PublishedAt: time.Unix(item.Time, 0).UTC(), Cursor: id,
	}
}
