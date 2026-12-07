package grpcclient

import (
	"context"
	"fmt"

	"google.golang.org/grpc"

	queryv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/query/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
)

var (
	sentimentsToWire = map[string]queryv1.Sentiment{
		signal.SentimentPositive: queryv1.Sentiment_SENTIMENT_POSITIVE,
		signal.SentimentNeutral:  queryv1.Sentiment_SENTIMENT_NEUTRAL,
		signal.SentimentNegative: queryv1.Sentiment_SENTIMENT_NEGATIVE,
	}
	sentimentsFromWire = invertMapping(sentimentsToWire)
)

type QueryClient struct {
	client queryv1.SignalQueryServiceClient
	caller caller
}

func NewQueryClient(connection grpc.ClientConnInterface, settings ClientSettings) QueryClient {
	return QueryClient{client: queryv1.NewSignalQueryServiceClient(connection), caller: caller{service: "query service", timeout: settings.CallTimeout}}
}

func (c QueryClient) SearchSignals(ctx context.Context, request insight.SearchRequest) (insight.SearchResult, error) {
	ctx, cancel := c.caller.applyDeadline(ctx)
	defer cancel()
	response, err := c.client.Search(ctx, toSearchRequest(request))
	if err != nil {
		return insight.SearchResult{}, c.caller.translateError(err, insight.ErrWatchNotFound)
	}
	nextCursor, err := page.ParseCursor(response.GetNextCursor())
	if err != nil {
		return insight.SearchResult{}, fmt.Errorf("reading search cursor: %w", err)
	}
	signals := make([]insight.SignalView, 0, len(response.GetSignals()))
	for _, wire := range response.GetSignals() {
		signals = append(signals, toSignalView(wire))
	}
	return insight.SearchResult{Signals: signals, NextCursor: nextCursor}, nil
}

func (c QueryClient) SummarizeSignals(ctx context.Context, request insight.SummaryRequest) (insight.SummaryResult, error) {
	ctx, cancel := c.caller.applyDeadline(ctx)
	defer cancel()
	response, err := c.client.Summarize(ctx, &queryv1.SummarizeRequest{
		TenantId: request.TenantID, WatchId: request.WatchID, From: encodeTimestamp(request.From), To: encodeTimestamp(request.To),
	})
	if err != nil {
		return insight.SummaryResult{}, c.caller.translateError(err, insight.ErrWatchNotFound)
	}
	topics := make([]insight.TopicCount, 0, len(response.GetTopTopics()))
	for _, wire := range response.GetTopTopics() {
		topics = append(topics, insight.TopicCount{Topic: wire.GetTopic(), Count: wire.GetCount()})
	}
	return insight.SummaryResult{BySource: response.GetBySource(), BySentiment: response.GetBySentiment(), TopTopics: topics}, nil
}

func (c QueryClient) ChangeSignalStatus(ctx context.Context, request insight.StatusRequest) error {
	ctx, cancel := c.caller.applyDeadline(ctx)
	defer cancel()
	_, err := c.client.ChangeStatus(ctx, &queryv1.ChangeStatusRequest{TenantId: request.TenantID, SignalId: request.Fingerprint, Status: request.Status})
	if err != nil {
		return c.caller.translateError(err, insight.ErrSignalNotFound)
	}
	return nil
}

func toSearchRequest(request insight.SearchRequest) *queryv1.SearchRequest {
	filters := request.Filters
	return &queryv1.SearchRequest{
		TenantId: request.TenantID, Query: request.Query.Text(),
		Filters: &queryv1.SignalFilters{
			WatchId: filters.WatchID, Source: filters.Source, Topic: filters.Topic,
			Sentiment: sentimentsToWire[filters.Sentiment], IsJobPostingOnly: filters.IsJobPostingOnly, Status: filters.Status,
		},
		From: encodeTimestamp(request.From), To: encodeTimestamp(request.To), Cursor: request.Cursor.EncodeNext(), Limit: int32(request.Limit),
		IsAscending: request.IsAscending,
	}
}

func toSignalView(wire *queryv1.Signal) insight.SignalView {
	return insight.SignalView{
		ID: wire.GetId(), Source: wire.GetSource(), URL: wire.GetUrl(), Text: wire.GetText(), Language: wire.GetLanguage(),
		Sentiment: sentimentsFromWire[wire.GetSentiment()], Topics: wire.GetTopics(), IsJobPosting: wire.GetIsJobPosting(),
		PublishedAt: decodeTimestamp(wire.GetPublishedAt()), Status: wire.GetStatus(), URLs: wire.GetUrls(), Sources: wire.GetSources(),
		Attributes: wire.GetAttributes(),
	}
}
