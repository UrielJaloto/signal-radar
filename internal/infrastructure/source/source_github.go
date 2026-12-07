package source

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	gitHubSource    = "github"
	gitHubBodyLimit = 5 << 20
)

type GitHubSettings struct {
	BaseURL      string
	PollInterval time.Duration
	Token        string
}

type GitHubConnector struct {
	settings GitHubSettings
	client   *http.Client
	clock    afterClock
	poller   poller
	emitter  itemEmitter
	etag     string
}

type gitHubLinked struct {
	Title   string `json:"title"`
	Name    string `json:"name"`
	HTMLURL string `json:"html_url"`
}

type gitHubEvent struct {
	ID        string    `json:"id"`
	Type      string    `json:"type"`
	CreatedAt time.Time `json:"created_at"`
	Actor     struct {
		Login string `json:"login"`
	} `json:"actor"`
	Repository struct {
		Name string `json:"name"`
	} `json:"repo"`
	Payload struct {
		Action      string        `json:"action"`
		Description string        `json:"description"`
		Release     *gitHubLinked `json:"release"`
		Issue       *gitHubLinked `json:"issue"`
		PullRequest *gitHubLinked `json:"pull_request"`
	} `json:"payload"`
}

var gitHubEventLinks = map[string]func(event gitHubEvent) (*gitHubLinked, bool){
	"ReleaseEvent": func(event gitHubEvent) (*gitHubLinked, bool) { return event.Payload.Release, true },
	"IssuesEvent": func(event gitHubEvent) (*gitHubLinked, bool) {
		return event.Payload.Issue, event.Payload.Action == "opened"
	},
	"PullRequestEvent": func(event gitHubEvent) (*gitHubLinked, bool) {
		return event.Payload.PullRequest, event.Payload.Action == "opened"
	},
	"PublicEvent": func(event gitHubEvent) (*gitHubLinked, bool) { return nil, true },
	"WatchEvent":  func(event gitHubEvent) (*gitHubLinked, bool) { return nil, true },
}

func NewGitHubConnector(settings GitHubSettings, dependencies PollingDependencies) *GitHubConnector {
	return &GitHubConnector{
		settings: settings, client: dependencies.Client, clock: dependencies.Clock,
		poller:  newPoller(gitHubSource, settings.PollInterval, dependencies),
		emitter: itemEmitter{source: gitHubSource, drops: dependencies.Drops},
	}
}

func (c *GitHubConnector) Name() string {
	return gitHubSource
}

func (c *GitHubConnector) Source() string {
	return gitHubSource
}

func (c *GitHubConnector) Stream(ctx context.Context, _ string, emit func(context.Context, []ingestion.SourceItem) error) error {
	return c.poller.PollEvery(ctx, func(ctx context.Context) error { return c.poll(ctx, emit) })
}

func (c *GitHubConnector) poll(ctx context.Context, emit func(context.Context, []ingestion.SourceItem) error) error {
	events, err := c.fetchEvents(ctx)
	if err != nil {
		return &PollError{Source: gitHubSource, Cause: err}
	}
	for _, event := range slices.Backward(events) {
		item, isWanted := event.toSourceItem()
		if !isWanted {
			continue
		}
		if err := c.emitter.EmitItem(ctx, emit, item); err != nil {
			return err
		}
	}
	return nil
}

func (c *GitHubConnector) fetchEvents(ctx context.Context) ([]gitHubEvent, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.settings.BaseURL+"/events?per_page=100", nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Accept", "application/vnd.github+json")
	setHeaderIfPresent(request.Header, "If-None-Match", c.etag)
	if c.settings.Token != "" {
		request.Header.Set("Authorization", "Bearer "+c.settings.Token)
	}
	response, body, err := fetchBody(ctx, c.client, request, gitHubBodyLimit)
	if err != nil {
		return nil, err
	}
	defer c.awaitRateLimitReset(ctx, response.Header)
	if response.StatusCode == http.StatusNotModified {
		return nil, nil
	}
	var events []gitHubEvent
	if err := json.Unmarshal(body, &events); err != nil {
		return nil, fmt.Errorf("decoding events: %w", err)
	}
	c.etag = response.Header.Get("ETag")
	return events, nil
}

func (c *GitHubConnector) awaitRateLimitReset(ctx context.Context, header http.Header) {
	if header.Get("X-RateLimit-Remaining") != "0" {
		return
	}
	reset, err := strconv.ParseInt(header.Get("X-RateLimit-Reset"), 10, 64)
	if err != nil {
		return
	}
	select {
	case <-ctx.Done():
	case <-c.clock.After(time.Unix(reset, 0).Sub(c.clock.Now())):
	}
}

func (event gitHubEvent) toSourceItem() (ingestion.SourceItem, bool) {
	findLink, isKnown := gitHubEventLinks[event.Type]
	if !isKnown {
		return ingestion.SourceItem{}, false
	}
	linked, isWanted := findLink(event)
	if !isWanted {
		return ingestion.SourceItem{}, false
	}
	title, address := event.Payload.Description, "https://github.com/"+event.Repository.Name
	if linked != nil {
		title, address = cmp.Or(linked.Title, linked.Name), cmp.Or(linked.HTMLURL, address)
	}
	text := strings.TrimSuffix(event.Type+" "+event.Repository.Name+": "+title, ": ")
	return ingestion.SourceItem{
		ExternalID: event.ID, URL: address, AuthorHandle: event.Actor.Login, Text: text, PublishedAt: event.CreatedAt.UTC(),
	}, true
}
