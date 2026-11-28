package source

import (
	"context"
	"errors"
	"fmt"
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
}

type itemEmitter struct {
	source string
	drops  DropRecorder
}

func (e itemEmitter) EmitItem(ctx context.Context, emit func(context.Context, ingestion.SourceItem) error, item ingestion.SourceItem) error {
	err := emit(ctx, item)
	var dropped *ingestion.DroppedItemError
	if errors.As(err, &dropped) {
		e.drops.CountDropped(e.source, dropped.Reason)
		return nil
	}
	return err
}

func newPoller(source string, interval time.Duration, dependencies PollingDependencies) poller {
	return poller{source: source, clock: dependencies.Clock, interval: interval, failures: dependencies.Failures}
}

func (p poller) PollEvery(ctx context.Context, poll func(context.Context) error) error {
	ticks, stop := p.clock.NewTicker(p.interval)
	defer stop()
	for {
		err := poll(ctx)
		var failed *PollError
		if errors.As(err, &failed) {
			p.failures.RecordPollFailure(p.source)
		} else if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticks:
		}
	}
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
	var words []string
	hiddenDepth := 0
	for {
		switch tokenizer.Next() {
		case html.ErrorToken:
			return strings.Join(words, " ")
		case html.StartTagToken:
			hiddenDepth += countHiddenTag(tokenizer)
		case html.EndTagToken:
			hiddenDepth = max(0, hiddenDepth-countHiddenTag(tokenizer))
		case html.TextToken:
			if hiddenDepth == 0 {
				words = append(words, strings.Fields(string(tokenizer.Text()))...)
			}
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
