package source

import (
	"context"
	"errors"
	"strings"
	"time"

	"golang.org/x/net/html"

	"github.com/UrielJaloto/signal-radar/internal/services/ingestion"
)

type DropRecorder interface {
	CountDropped(source, reason string)
}

type afterClock interface {
	Now() time.Time
	After(duration time.Duration) <-chan time.Time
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
