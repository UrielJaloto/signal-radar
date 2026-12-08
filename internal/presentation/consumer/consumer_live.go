package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/live"
)

const recentKeyCapacity = 10_000

type LiveBroadcaster interface {
	Broadcast(event live.Event)
}

type TailSettings struct {
	Client ClientSettings
	Topic  string
}

type TailReader struct {
	settings    TailSettings
	broadcaster LiveBroadcaster
	skips       SkipRecorder
	recent      *recentKeys
}

type recentKeys struct {
	order    []string
	present  map[string]struct{}
	next     int
	capacity int
}

type publicSignal struct {
	ID       string   `json:"id"`
	WatchIDs []string `json:"watch_ids"`
	Source   string   `json:"source"`
	URL      string   `json:"url"`
	Text     string   `json:"text"`
	Language string   `json:"language"`
	publicClassification
	PublishedAt time.Time `json:"published_at"`
}

type publicClassification struct {
	Sentiment    string   `json:"sentiment"`
	Topics       []string `json:"topics"`
	IsJobPosting bool     `json:"is_job_posting"`
	Summary      string   `json:"summary"`
}

func NewTailReader(settings TailSettings, broadcaster LiveBroadcaster, skips SkipRecorder) *TailReader {
	return &TailReader{settings: settings, broadcaster: broadcaster, skips: skips, recent: newRecentKeys(recentKeyCapacity)}
}

func (r *TailReader) Run(ctx context.Context) error {
	options, err := buildClientOptions(r.settings.Client)
	if err != nil {
		return err
	}
	options = append(options, kgo.ConsumeTopics(r.settings.Topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	client, err := kgo.NewClient(options...)
	if err != nil {
		return fmt.Errorf("creating kafka tail client for %s: %w", r.settings.Topic, err)
	}
	defer client.Close()
	for ctx.Err() == nil {
		pollContext, cancel := context.WithTimeout(ctx, idlePollWait)
		r.deliver(collectRecords(client.PollRecords(pollContext, maximumPollRecords)))
		cancel()
	}
	return nil
}

func (r *TailReader) deliver(records []Record) {
	for _, record := range records {
		if !r.recent.rememberKey(string(record.Key)) {
			continue
		}
		event, err := buildLiveEvent(record)
		if errors.Is(err, errNotBroadcast) {
			continue
		}
		if err != nil {
			r.skips.RecordSkipped(record.Topic, undecodableReason)
			continue
		}
		r.broadcaster.Broadcast(event)
	}
}

func buildLiveEvent(record Record) (live.Event, error) {
	enriched, err := decodeEnrichedSignal(record)
	if err != nil {
		return live.Event{}, err
	}
	if enriched.Signal.Kind == signal.KindWithdrawn {
		return live.Event{}, errNotBroadcast
	}
	classification := enriched.Classification
	payload, err := json.Marshal(publicSignal{
		ID: enriched.Signal.Fingerprint, WatchIDs: enriched.WatchIDs, Source: enriched.Signal.Source, URL: enriched.Signal.URL,
		Text: enriched.Signal.Text, Language: enriched.Signal.Language, Sentiment: classification.Sentiment, Topics: classification.Topics,
		IsJobPosting: classification.IsJobPosting, Summary: classification.Summary, PublishedAt: enriched.Signal.Times.PublishedAt,
	})
	return live.Event{TenantID: enriched.TenantID, WatchIDs: enriched.WatchIDs, Payload: payload}, err
}

var errNotBroadcast = errors.New("record is not broadcast")

func newRecentKeys(capacity int) *recentKeys {
	return &recentKeys{order: make([]string, 0, capacity), present: make(map[string]struct{}, capacity), capacity: capacity}
}

func (k *recentKeys) rememberKey(key string) bool {
	if _, isPresent := k.present[key]; isPresent {
		return false
	}
	if len(k.order) < k.capacity {
		k.order = append(k.order, key)
	} else {
		delete(k.present, k.order[k.next])
		k.order[k.next] = key
		k.next = (k.next + 1) % k.capacity
	}
	k.present[key] = struct{}{}
	return true
}
