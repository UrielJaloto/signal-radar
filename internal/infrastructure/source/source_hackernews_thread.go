package source

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	threadConnectorName      = "thread"
	threadSubmissionsScanned = 30
	threadStoryType          = "story"
	organizationSeparator    = "|"
	paragraphTag             = "<p>"
)

type ThreadSelector struct {
	Author       string
	TitlePattern *regexp.Regexp
}

type ThreadSettings struct {
	BaseURL      string
	PollInterval time.Duration
	Selectors    []ThreadSelector
}

type HackerNewsThreadConnector struct {
	fetcher   hackerNewsFetcher
	selectors []ThreadSelector
	poller    poller
	emitter   itemEmitter
	seen      SeenStore
}

type hackerNewsUser struct {
	Submitted []int64 `json:"submitted"`
}

type followedThreads map[string]int64

func NewHackerNewsThreadConnector(settings ThreadSettings, dependencies PollingDependencies, seen SeenStore) *HackerNewsThreadConnector {
	return &HackerNewsThreadConnector{
		fetcher:   hackerNewsFetcher{baseURL: settings.BaseURL, client: dependencies.Client, source: threadConnectorName},
		selectors: settings.Selectors,
		poller:    newPoller(threadConnectorName, settings.PollInterval, dependencies),
		emitter:   itemEmitter{source: threadConnectorName, drops: dependencies.Drops},
		seen:      seen,
	}
}

func (c *HackerNewsThreadConnector) Name() string {
	return threadConnectorName
}

func (c *HackerNewsThreadConnector) Source() string {
	return signal.SourceThread
}

func (c *HackerNewsThreadConnector) Stream(ctx context.Context, _ string, emit func(context.Context, []ingestion.SourceItem) error) error {
	followed := followedThreads{}
	return c.poller.PollEvery(ctx, func(ctx context.Context) error { return c.poll(ctx, followed, emit) })
}

func (c *HackerNewsThreadConnector) poll(ctx context.Context, followed followedThreads, emit func(context.Context, []ingestion.SourceItem) error) error {
	for _, selector := range c.selectors {
		story, err := c.findLatestStory(ctx, selector, followed[selector.Author])
		if err != nil {
			return err
		}
		if story == nil {
			continue
		}
		followed[selector.Author] = story.ID
		if err := c.emitNewComments(ctx, story, emit); err != nil {
			return err
		}
	}
	return nil
}

func (c *HackerNewsThreadConnector) findLatestStory(ctx context.Context, selector ThreadSelector, followedID int64) (*hackerNewsItem, error) {
	var user hackerNewsUser
	if err := c.fetcher.fetchJSON(ctx, "/user/"+url.PathEscape(selector.Author)+".json", &user); err != nil {
		return nil, err
	}
	candidates := collectNewerSubmissions(user.Submitted, followedID)
	for index, fetched := range c.fetcher.fetchItems(ctx, candidates) {
		if fetched.err != nil {
			return nil, fetched.err
		}
		if fetched.item.isStoryMatching(selector.TitlePattern) {
			return fetched.item, nil
		}
		if candidates[index] == followedID {
			return fetched.item, nil
		}
	}
	return nil, nil
}

func collectNewerSubmissions(submitted []int64, followedID int64) []int64 {
	candidates := make([]int64, 0, threadSubmissionsScanned)
	for _, id := range submitted[:min(len(submitted), threadSubmissionsScanned)] {
		if id < followedID {
			break
		}
		candidates = append(candidates, id)
	}
	return candidates
}

func (item *hackerNewsItem) isStoryMatching(pattern *regexp.Regexp) bool {
	return item != nil && item.Type == threadStoryType && !item.IsDeleted && !item.IsDead && pattern.MatchString(item.Title)
}

func (c *HackerNewsThreadConnector) emitNewComments(ctx context.Context, story *hackerNewsItem, emit func(context.Context, []ingestion.SourceItem) error) error {
	unseen, err := c.listUnseen(ctx, story.ChildIDs)
	if err != nil {
		return err
	}
	for index, fetched := range c.fetcher.fetchItems(ctx, unseen) {
		if fetched.err != nil {
			return fetched.err
		}
		if err := c.emitComment(ctx, unseen[index], fetched.item, emit); err != nil {
			return err
		}
	}
	return nil
}

func (c *HackerNewsThreadConnector) listUnseen(ctx context.Context, ids []int64) ([]int64, error) {
	fingerprints := make([]string, len(ids))
	for index, id := range ids {
		fingerprints[index] = buildThreadFingerprint(id)
	}
	seen, err := c.seen.ListSeen(ctx, fingerprints)
	if err != nil {
		return nil, &PollError{Source: threadConnectorName, Cause: fmt.Errorf("listing seen comments: %w", err)}
	}
	unseen := []int64{}
	for index, id := range ids {
		if !seen[fingerprints[index]] {
			unseen = append(unseen, id)
		}
	}
	return unseen, nil
}

func (c *HackerNewsThreadConnector) emitComment(ctx context.Context, id int64, comment *hackerNewsItem, emit func(context.Context, []ingestion.SourceItem) error) error {
	if comment != nil && !comment.IsDeleted && !comment.IsDead {
		if err := c.emitter.EmitItem(ctx, emit, comment.toThreadItem()); err != nil {
			return err
		}
	}
	if err := c.seen.RecordSeen(ctx, []string{buildThreadFingerprint(id)}); err != nil {
		return &PollError{Source: threadConnectorName, Cause: fmt.Errorf("recording seen comment: %w", err)}
	}
	return nil
}

func buildThreadFingerprint(id int64) string {
	return signal.CalculateFingerprint(signal.SourceThread, strconv.FormatInt(id, 10))
}

func (item *hackerNewsItem) toThreadItem() ingestion.SourceItem {
	sourceItem := item.toSourceItem()
	sourceItem.Cursor = ""
	if organization, hasOrganization := extractThreadOrganization(item.Text); hasOrganization {
		sourceItem.Attributes = map[string]string{signal.AttributeOrganization: truncateRunes(organization, maximumAttributeRunes)}
	}
	return sourceItem
}

func extractThreadOrganization(commentHTML string) (string, bool) {
	firstLine, _, _ := strings.Cut(commentHTML, paragraphTag)
	organization, _, hasSeparator := strings.Cut(stripHTML(firstLine), organizationSeparator)
	organization = strings.TrimSpace(organization)
	if !hasSeparator || organization == "" {
		return "", false
	}
	return organization, true
}
