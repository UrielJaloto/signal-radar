package source

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"golang.org/x/net/html"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/httpclient"
	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

type DropRecorder interface {
	CountDropped(source, reason string)
}

type afterClock interface {
	Now() time.Time
	After(duration time.Duration) <-chan time.Time
}

type tickerFactory interface {
	NewTicker(duration time.Duration) (<-chan time.Time, func())
}

type pollClock interface {
	afterClock
	tickerFactory
}

type PollFailureRecorder interface {
	RecordPollFailure(source string)
}

type PollingDependencies struct {
	Client   *http.Client
	Clock    pollClock
	Drops    DropRecorder
	Failures PollFailureRecorder
	Logger   *slog.Logger
}

type PollError struct {
	Source string
	Cause  error
}

func (e *PollError) Error() string {
	return e.Source + " poll failed: " + e.Cause.Error()
}

func (e *PollError) Unwrap() error {
	return e.Cause
}

type poller struct {
	source   string
	clock    tickerFactory
	interval time.Duration
	failures PollFailureRecorder
	logger   *slog.Logger
}

type itemEmitter struct {
	source string
	drops  DropRecorder
}

func (e itemEmitter) EmitItem(ctx context.Context, emit func(context.Context, []ingestion.SourceItem) error, item ingestion.SourceItem) error {
	return e.EmitItems(ctx, emit, []ingestion.SourceItem{item})
}

func (e itemEmitter) EmitItems(ctx context.Context, emit func(context.Context, []ingestion.SourceItem) error, items []ingestion.SourceItem) error {
	err := emit(ctx, items)
	var dropped *ingestion.DroppedItemsError
	if errors.As(err, &dropped) {
		for _, reason := range dropped.Reasons {
			e.drops.CountDropped(e.source, reason)
		}
		return nil
	}
	return err
}

func newPoller(source string, interval time.Duration, dependencies PollingDependencies) poller {
	return poller{source: source, clock: dependencies.Clock, interval: interval, failures: dependencies.Failures, logger: dependencies.Logger}
}

func (p poller) PollEvery(ctx context.Context, poll func(context.Context) error) error {
	ticks, stop := p.clock.NewTicker(p.interval)
	defer stop()
	for {
		if err := p.runPoll(ctx, poll); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticks:
		}
	}
}

func (p poller) runPoll(ctx context.Context, poll func(context.Context) error) error {
	err := poll(ctx)
	var failed *PollError
	if errors.As(err, &failed) {
		p.failures.RecordPollFailure(p.source)
		p.logger.WarnContext(ctx, "source poll failed", slog.String("source", p.source), slog.Any("error", failed.Cause))
		return nil
	}
	return err
}

func fetchBody(ctx context.Context, client *http.Client, request *http.Request, limit int64) (*http.Response, []byte, error) {
	response, err := client.Do(request.WithContext(ctx))
	if err != nil {
		return nil, nil, err
	}
	if response.StatusCode == http.StatusNotModified {
		response.Body.Close()
		return response, nil, nil
	}
	body, err := httpclient.ReadBody(response, limit)
	if err == nil && response.StatusCode != http.StatusOK {
		err = fmt.Errorf("unexpected status %d", response.StatusCode)
	}
	return response, body, err
}

func stripHTML(text string) string {
	tokenizer := html.NewTokenizer(strings.NewReader(text))
	var visible visibleText
	for kind := tokenizer.Next(); kind != html.ErrorToken; kind = tokenizer.Next() {
		visible.consumeToken(kind, tokenizer)
	}
	return strings.Join(visible.words, " ")
}

type visibleText struct {
	words       []string
	hiddenDepth int
}

func (v *visibleText) consumeToken(kind html.TokenType, tokenizer *html.Tokenizer) {
	switch kind {
	case html.StartTagToken:
		v.hiddenDepth += countHiddenTag(tokenizer)
	case html.EndTagToken:
		v.hiddenDepth = max(0, v.hiddenDepth-countHiddenTag(tokenizer))
	case html.TextToken:
		if v.hiddenDepth == 0 {
			v.words = append(v.words, strings.Fields(string(tokenizer.Text()))...)
		}
	}
}

func countHiddenTag(tokenizer *html.Tokenizer) int {
	name, _ := tokenizer.TagName()
	if tag := string(name); tag == "script" || tag == "style" {
		return 1
	}
	return 0
}

func extractTagTexts(body []byte, isWanted func(html.Token) bool) [][]byte {
	tokenizer := html.NewTokenizer(bytes.NewReader(body))
	texts := [][]byte{}
	isInsideWanted := false
	for kind := tokenizer.Next(); kind != html.ErrorToken; kind = tokenizer.Next() {
		switch {
		case kind == html.StartTagToken:
			isInsideWanted = isWanted(tokenizer.Token())
		case kind == html.TextToken && isInsideWanted:
			texts = append(texts, bytes.Clone(tokenizer.Text()))
		case kind == html.EndTagToken:
			isInsideWanted = false
		}
	}
	return texts
}
