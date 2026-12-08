package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	issueConnectorName = "issue"
	issueStateClosed   = "closed"
	issueListPath      = "/repos/%s/%s/issues?labels=%s&state=all&sort=updated&direction=asc&per_page=100"
	issueSinceQuery    = "&since="
)

type IssueRepository struct {
	Owner string
	Name  string
	Label string
}

type IssueSettings struct {
	BaseURL      string
	PollInterval time.Duration
	Token        string
	Repositories []IssueRepository
}

type IssueConnector struct {
	requester    gitHubRequester
	repositories []IssueRepository
	poller       poller
	emitter      itemEmitter
}

type gitHubIssue struct {
	Number      int64     `json:"number"`
	Title       string    `json:"title"`
	Body        string    `json:"body"`
	HTMLURL     string    `json:"html_url"`
	State       string    `json:"state"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
	ClosedAt    time.Time `json:"closed_at"`
	PullRequest *struct{} `json:"pull_request"`
	User        struct {
		Login string `json:"login"`
	} `json:"user"`
}

type issueCursors map[string]time.Time

func NewIssueConnector(settings IssueSettings, dependencies PollingDependencies) *IssueConnector {
	return &IssueConnector{
		requester:    gitHubRequester{baseURL: settings.BaseURL, token: settings.Token, client: dependencies.Client, clock: dependencies.Clock},
		repositories: settings.Repositories,
		poller:       newPoller(issueConnectorName, settings.PollInterval, dependencies),
		emitter:      itemEmitter{source: issueConnectorName, drops: dependencies.Drops},
	}
}

func (c *IssueConnector) Name() string {
	return issueConnectorName
}

func (c *IssueConnector) Source() string {
	return signal.SourceIssue
}

func (c *IssueConnector) Stream(ctx context.Context, startCursor string, emit func(context.Context, []ingestion.SourceItem) error) error {
	cursors := parseIssueCursors(startCursor)
	return c.poller.PollEvery(ctx, func(ctx context.Context) error { return c.poll(ctx, cursors, emit) })
}

func parseIssueCursors(text string) issueCursors {
	cursors := issueCursors{}
	if json.Unmarshal([]byte(text), &cursors) != nil {
		return issueCursors{}
	}
	return cursors
}

func (c *IssueConnector) poll(ctx context.Context, cursors issueCursors, emit func(context.Context, []ingestion.SourceItem) error) error {
	for _, repository := range c.repositories {
		issues, err := c.fetchIssues(ctx, repository, cursors[repository.key()])
		if err != nil {
			return &PollError{Source: issueConnectorName, Cause: err}
		}
		if err := c.emitIssues(ctx, repository, issues, cursors, emit); err != nil {
			return err
		}
	}
	return nil
}

func (c *IssueConnector) fetchIssues(ctx context.Context, repository IssueRepository, since time.Time) ([]gitHubIssue, error) {
	path := fmt.Sprintf(issueListPath, url.PathEscape(repository.Owner), url.PathEscape(repository.Name), url.QueryEscape(repository.Label))
	if !since.IsZero() {
		path += issueSinceQuery + url.QueryEscape(since.UTC().Format(time.RFC3339))
	}
	var issues []gitHubIssue
	if _, err := c.requester.fetchJSON(ctx, path, "", &issues); err != nil {
		return nil, fmt.Errorf("listing issues of %s: %w", repository.key(), err)
	}
	return issues, nil
}

func (c *IssueConnector) emitIssues(ctx context.Context, repository IssueRepository, issues []gitHubIssue, cursors issueCursors, emit func(context.Context, []ingestion.SourceItem) error) error {
	key := repository.key()
	for _, issue := range issues {
		if issue.PullRequest != nil || !issue.UpdatedAt.After(cursors[key]) {
			continue
		}
		cursors[key] = issue.UpdatedAt
		item := issue.toSourceItem(repository)
		cursor, encodeErr := cursors.encode()
		item.Cursor = cursor
		if err := errors.Join(encodeErr, c.emitter.EmitItem(ctx, emit, item)); err != nil {
			return err
		}
	}
	return nil
}

func (r IssueRepository) key() string {
	return r.Owner + "/" + r.Name + "#" + r.Label
}

func (cursors issueCursors) encode() (string, error) {
	encoded, err := json.Marshal(cursors)
	return string(encoded), err
}

func (issue gitHubIssue) toSourceItem(repository IssueRepository) ingestion.SourceItem {
	externalID := repository.Owner + "/" + repository.Name + "#" + strconv.FormatInt(issue.Number, 10)
	if issue.State == issueStateClosed {
		return ingestion.SourceItem{ExternalID: externalID, PublishedAt: issue.ClosedAt.UTC(), IsWithdrawal: true}
	}
	item := posting{
		identifier: externalID, link: issue.HTMLURL, organization: repository.Owner, title: issue.Title,
		description: issue.Body, publishedAt: issue.CreatedAt.UTC(),
	}.toSourceItem()
	item.AuthorHandle = issue.User.Login
	return item
}
