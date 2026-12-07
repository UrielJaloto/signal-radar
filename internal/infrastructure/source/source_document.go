package source

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/target"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

const (
	feedBodyLimit         = 5 << 20
	documentBodyLimit     = 10 << 20
	slugPlaceholder       = "{slug}"
	externalIDSeparator   = ":"
	maximumAttributeRunes = 512
)

var documentBreakerSettings = resilience.BreakerSettings{FailureThreshold: 5, OpenDuration: time.Hour, HalfOpenProbes: 1}

var errUnexpectedDocumentShape = errors.New("unexpected document shape")

type SeenStore interface {
	ListSeen(ctx context.Context, fingerprints []string) (map[string]bool, error)
	RecordSeen(ctx context.Context, fingerprints []string) error
}

type DocumentHistory interface {
	ReadSnapshots(ctx context.Context, targetKey string) (older, newer []string, err error)
	WriteSnapshots(ctx context.Context, targetKey string, older, newer []string) error
}

type DocumentSettings struct {
	PollInterval        time.Duration
	Concurrency         int
	URLTemplates        map[string]string
	Seeds               map[string][]string
	StructuredDataTypes []string
}

type documentFormat struct {
	name        string
	source      string
	urlTemplate string
	bodyLimit   int64
	parse       func(body []byte, reference string) ([]ingestion.SourceItem, error)
	identify    func(format, reference, itemID string) string
}

type DocumentConnector struct {
	format      documentFormat
	concurrency int
	client      *http.Client
	clock       afterClock
	poller      poller
	emitter     itemEmitter
	seen        SeenStore
	history     DocumentHistory
	targets     atomic.Pointer[[]string]
	states      *targetStates
}

type targetStates struct {
	mutex      sync.Mutex
	clock      afterClock
	breakers   map[string]*resilience.Breaker
	validators map[string]documentValidators
}

type documentValidators struct {
	etag         string
	lastModified string
}

type documentResult struct {
	reference string
	items     []ingestion.SourceItem
	isFresh   bool
	err       error
}

func NewDocumentConnectors(settings DocumentSettings, dependencies PollingDependencies, seen SeenStore, history DocumentHistory) []*DocumentConnector {
	formats := buildDocumentFormats(settings, dependencies)
	connectors := make([]*DocumentConnector, 0, len(formats))
	for _, format := range formats {
		connectors = append(connectors, NewDocumentConnector(format, settings, dependencies, seen, history))
	}
	return connectors
}

func NewDocumentConnector(format documentFormat, settings DocumentSettings, dependencies PollingDependencies, seen SeenStore, history DocumentHistory) *DocumentConnector {
	connector := &DocumentConnector{
		format: format, concurrency: settings.Concurrency, client: dependencies.Client, clock: dependencies.Clock, seen: seen, history: history,
		poller:  newPoller(format.name, settings.PollInterval, dependencies),
		emitter: itemEmitter{source: format.name, drops: dependencies.Drops},
		states: &targetStates{
			clock: dependencies.Clock, breakers: map[string]*resilience.Breaker{}, validators: map[string]documentValidators{},
		},
	}
	connector.ReplaceTargets(settings.Seeds[format.name])
	return connector
}

func buildDocumentFormats(settings DocumentSettings, dependencies PollingDependencies) []documentFormat {
	templates := settings.URLTemplates
	structuredData := structuredDataParser{types: settings.StructuredDataTypes, clock: dependencies.Clock, drops: dependencies.Drops}
	return []documentFormat{
		{name: target.FormatRSS, source: signal.SourceFeed, bodyLimit: feedBodyLimit, parse: parseFeedItems, identify: keepItemID},
		{name: target.FormatAtom, source: signal.SourceFeed, bodyLimit: feedBodyLimit, parse: parseFeedItems, identify: keepItemID},
		buildSlugFormat(target.FormatGreenhouse, templates, parseGreenhouseItems),
		buildSlugFormat(target.FormatLever, templates, parseLeverItems),
		buildSlugFormat(target.FormatAshby, templates, parseAshbyItems),
		buildSlugFormat(target.FormatWorkable, templates, parseWorkableItems),
		buildSlugFormat(target.FormatSmartRecruiters, templates, parseSmartRecruitersItems),
		buildSlugFormat(target.FormatRecruitee, templates, parseRecruiteeItems),
		buildSlugFormat(target.FormatTeamtailor, templates, parseTeamtailorItems),
		buildSlugFormat(target.FormatPersonio, templates, parsePersonioItems),
		buildSlugFormat(target.FormatGupy, templates, parseGupyItems),
		buildSlugFormat(target.FormatRemotive, templates, parseRemotiveItems),
		{
			name: target.FormatStructuredData, source: signal.SourceDocument, bodyLimit: documentBodyLimit,
			parse: structuredData.parse, identify: prefixTargetKey,
		},
	}
}

func buildSlugFormat(name string, templates map[string]string, parse func([]byte, string) ([]ingestion.SourceItem, error)) documentFormat {
	return documentFormat{
		name: name, source: signal.SourceDocument, urlTemplate: templates[name], bodyLimit: documentBodyLimit,
		parse: parse, identify: prefixTargetKey,
	}
}

func keepItemID(_, _, itemID string) string {
	return itemID
}

func prefixTargetKey(format, reference, itemID string) string {
	if itemID == "" {
		return ""
	}
	return strings.Join([]string{format, reference, itemID}, externalIDSeparator)
}

func (f documentFormat) buildTargetURL(reference string) (string, error) {
	if err := target.ValidateReference(f.name, reference); err != nil {
		return "", err
	}
	if f.urlTemplate == "" {
		return reference, nil
	}
	return strings.ReplaceAll(f.urlTemplate, slugPlaceholder, reference), nil
}

func (f documentFormat) parseItems(body []byte, reference string) ([]ingestion.SourceItem, error) {
	items, err := f.parse(body, reference)
	if err != nil {
		return nil, err
	}
	for index := range items {
		items[index].ExternalID = f.identify(f.name, reference, items[index].ExternalID)
	}
	return items, nil
}

func (c *DocumentConnector) Name() string {
	return c.format.name
}

func (c *DocumentConnector) Source() string {
	return c.format.source
}

func (c *DocumentConnector) ReplaceTargets(references []string) {
	replaced := slices.Clone(references)
	c.targets.Store(&replaced)
}

func (c *DocumentConnector) Stream(ctx context.Context, _ string, emit func(context.Context, []ingestion.SourceItem) error) error {
	return c.poller.PollEvery(ctx, func(ctx context.Context) error { return c.poll(ctx, emit) })
}

func (c *DocumentConnector) poll(ctx context.Context, emit func(context.Context, []ingestion.SourceItem) error) error {
	var failures []error
	for _, result := range c.fetchDocuments(ctx, *c.targets.Load()) {
		if result.err != nil {
			failures = append(failures, result.err)
			continue
		}
		if err := c.emitUnseen(ctx, result.items, emit); err != nil {
			return err
		}
		if err := c.emitWithdrawals(ctx, result, emit); err != nil {
			return err
		}
	}
	if len(failures) > 0 {
		return &PollError{Source: c.format.name, Cause: errors.Join(failures...)}
	}
	return nil
}

func (c *DocumentConnector) fetchDocuments(ctx context.Context, references []string) []documentResult {
	results := make([]documentResult, len(references))
	slots := make(chan struct{}, c.concurrency)
	var group sync.WaitGroup
	for index, reference := range references {
		slots <- struct{}{}
		group.Go(func() {
			defer func() { <-slots }()
			results[index] = c.fetchThroughBreaker(ctx, reference)
		})
	}
	group.Wait()
	return results
}

func (c *DocumentConnector) fetchThroughBreaker(ctx context.Context, reference string) documentResult {
	result := documentResult{reference: reference}
	err := c.states.findBreaker(reference).Run(ctx, func(ctx context.Context) error {
		var fetchError error
		result.items, result.isFresh, fetchError = c.fetchDocument(ctx, reference)
		return fetchError
	})
	if !errors.Is(err, resilience.ErrBreakerOpen) {
		result.err = err
	}
	return result
}

func (s *targetStates) findBreaker(reference string) *resilience.Breaker {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	breaker, isKnown := s.breakers[reference]
	if !isKnown {
		breaker = resilience.NewBreaker(documentBreakerSettings, s.clock)
		s.breakers[reference] = breaker
	}
	return breaker
}

func (s *targetStates) readValidators(reference string) documentValidators {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.validators[reference]
}

func (s *targetStates) writeValidators(reference string, response *http.Response) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.validators[reference] = documentValidators{etag: response.Header.Get("ETag"), lastModified: response.Header.Get("Last-Modified")}
}

func (c *DocumentConnector) fetchDocument(ctx context.Context, reference string) ([]ingestion.SourceItem, bool, error) {
	address, err := c.format.buildTargetURL(reference)
	if err != nil {
		return nil, false, wrapDocumentError(reference, err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, false, wrapDocumentError(reference, err)
	}
	validators := c.states.readValidators(reference)
	setHeaderIfPresent(request.Header, "If-None-Match", validators.etag)
	setHeaderIfPresent(request.Header, "If-Modified-Since", validators.lastModified)
	response, body, err := fetchBody(ctx, c.client, request, c.format.bodyLimit)
	if err != nil || response.StatusCode == http.StatusNotModified {
		return nil, false, wrapDocumentError(reference, err)
	}
	items, err := c.format.parseItems(body, reference)
	if err != nil {
		return nil, false, wrapDocumentError(reference, err)
	}
	c.states.writeValidators(reference, response)
	return c.stampPublishedAt(items), true, nil
}

func (c *DocumentConnector) stampPublishedAt(items []ingestion.SourceItem) []ingestion.SourceItem {
	now := c.clock.Now().UTC()
	for index := range items {
		if items[index].PublishedAt.IsZero() {
			items[index].PublishedAt = now
		}
	}
	return items
}

func (c *DocumentConnector) emitUnseen(ctx context.Context, items []ingestion.SourceItem, emit func(context.Context, []ingestion.SourceItem) error) error {
	fingerprints := make([]string, len(items))
	for index, item := range items {
		fingerprints[index] = signal.CalculateFingerprint(c.format.source, item.ExternalID)
	}
	seen, err := c.seen.ListSeen(ctx, fingerprints)
	if err != nil {
		return &PollError{Source: c.format.name, Cause: fmt.Errorf("listing seen items: %w", err)}
	}
	for index, item := range items {
		if seen[fingerprints[index]] {
			continue
		}
		if err := c.emitter.EmitItem(ctx, emit, item); err != nil {
			return err
		}
		if err := c.seen.RecordSeen(ctx, fingerprints[index:index+1]); err != nil {
			return &PollError{Source: c.format.name, Cause: fmt.Errorf("recording seen item: %w", err)}
		}
	}
	return nil
}

type posting struct {
	identifier   string
	link         string
	organization string
	title        string
	location     string
	description  string
	publishedAt  time.Time
}

func (p posting) toSourceItem() ingestion.SourceItem {
	return ingestion.SourceItem{
		ExternalID: p.identifier, URL: p.link, Text: p.buildText(), PublishedAt: p.publishedAt,
		Attributes: p.buildAttributes(),
	}
}

func (p posting) buildText() string {
	heading := slices.DeleteFunc([]string{p.organization, p.title, p.location}, isBlank)
	return strings.TrimSpace(strings.Join(heading, "\n") + "\n\n" + p.description)
}

func (p posting) buildAttributes() map[string]string {
	attributes := map[string]string{}
	for key, value := range map[string]string{
		signal.AttributeOrganization: p.organization, signal.AttributeTitle: p.title, signal.AttributeLocation: p.location,
	} {
		if !isBlank(value) {
			attributes[key] = truncateRunes(strings.TrimSpace(value), maximumAttributeRunes)
		}
	}
	return attributes
}

func isBlank(text string) bool {
	return strings.TrimSpace(text) == ""
}

func truncateRunes(text string, maximumRunes int) string {
	if utf8.RuneCountInString(text) <= maximumRunes {
		return text
	}
	return string([]rune(text)[:maximumRunes])
}

func parseDocumentTime(text string, layouts ...string) time.Time {
	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, strings.TrimSpace(text)); err == nil {
			return parsed.UTC()
		}
	}
	return time.Time{}
}

func wrapDocumentError(reference string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("fetching %s: %w", reference, err)
}

func setHeaderIfPresent(header http.Header, name, value string) {
	if value != "" {
		header.Set(name, value)
	}
}
