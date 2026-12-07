package grpcapi

import (
	"context"

	queryv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/query/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
)

var (
	sentimentsFromWire = map[queryv1.Sentiment]string{
		queryv1.Sentiment_SENTIMENT_POSITIVE: signal.SentimentPositive,
		queryv1.Sentiment_SENTIMENT_NEUTRAL:  signal.SentimentNeutral,
		queryv1.Sentiment_SENTIMENT_NEGATIVE: signal.SentimentNegative,
	}
	sentimentsToWire = map[string]queryv1.Sentiment{
		signal.SentimentPositive: queryv1.Sentiment_SENTIMENT_POSITIVE,
		signal.SentimentNeutral:  queryv1.Sentiment_SENTIMENT_NEUTRAL,
		signal.SentimentNegative: queryv1.Sentiment_SENTIMENT_NEGATIVE,
	}
)

type SignalQuerier interface {
	Search(ctx context.Context, input indexing.SearchInput) (indexing.SearchOutput, error)
	Summarize(ctx context.Context, input indexing.SummaryInput) (indexing.Summary, error)
	ChangeStatus(ctx context.Context, change indexing.StatusChange) error
}

type QueryServer struct {
	queryv1.UnimplementedSignalQueryServiceServer
	signals SignalQuerier
}

func NewQueryServer(signals SignalQuerier) *QueryServer {
	return &QueryServer{signals: signals}
}

func (s *QueryServer) Search(ctx context.Context, request *queryv1.SearchRequest) (*queryv1.SearchResponse, error) {
	output, err := s.signals.Search(ctx, toSearchInput(request))
	if err != nil {
		return nil, toStatus(err)
	}
	return toSearchResponse(output), nil
}

func (s *QueryServer) Summarize(ctx context.Context, request *queryv1.SummarizeRequest) (*queryv1.SummarizeResponse, error) {
	summary, err := s.signals.Summarize(ctx, indexing.SummaryInput{
		TenantID: request.GetTenantId(), WatchID: request.GetWatchId(), From: decodeTimestamp(request.GetFrom()), To: decodeTimestamp(request.GetTo()),
	})
	if err != nil {
		return nil, toStatus(err)
	}
	return toSummarizeResponse(summary), nil
}

func (s *QueryServer) ChangeStatus(ctx context.Context, request *queryv1.ChangeStatusRequest) (*queryv1.ChangeStatusResponse, error) {
	change := indexing.StatusChange{TenantID: request.GetTenantId(), Fingerprint: request.GetSignalId(), Status: request.GetStatus()}
	if err := s.signals.ChangeStatus(ctx, change); err != nil {
		return nil, toStatus(err)
	}
	return &queryv1.ChangeStatusResponse{}, nil
}

func toSearchInput(request *queryv1.SearchRequest) indexing.SearchInput {
	filters := request.GetFilters()
	return indexing.SearchInput{
		TenantID: request.GetTenantId(), Query: request.GetQuery(),
		Filters: indexing.SignalFilters{
			WatchID: filters.GetWatchId(), Source: filters.GetSource(), Topic: filters.GetTopic(),
			Sentiment: sentimentsFromWire[filters.GetSentiment()], IsJobPostingOnly: filters.GetIsJobPostingOnly(), Status: filters.GetStatus(),
		},
		From: decodeTimestamp(request.GetFrom()), To: decodeTimestamp(request.GetTo()), Cursor: request.GetCursor(), Limit: int(request.GetLimit()),
		IsAscending: request.GetIsAscending(),
	}
}

func toSearchResponse(output indexing.SearchOutput) *queryv1.SearchResponse {
	signals := make([]*queryv1.Signal, 0, len(output.Signals))
	for _, stored := range output.Signals {
		signals = append(signals, toWireSignal(stored))
	}
	return &queryv1.SearchResponse{Signals: signals, NextCursor: output.NextCursor}
}

func toWireSignal(stored indexing.StoredSignal) *queryv1.Signal {
	return &queryv1.Signal{
		Id: stored.Fingerprint, Source: stored.Source, Url: stored.URL, Text: stored.Text, Language: stored.Language,
		Sentiment: sentimentsToWire[stored.Sentiment], Topics: stored.Topics, IsJobPosting: stored.IsJobPosting,
		PublishedAt: encodeTimestamp(stored.PublishedAt), Status: stored.Status, Urls: stored.URLs, Sources: stored.Sources,
		Attributes: stored.Attributes,
	}
}

func toSummarizeResponse(summary indexing.Summary) *queryv1.SummarizeResponse {
	topics := make([]*queryv1.TopicCount, 0, len(summary.TopTopics))
	for _, counted := range summary.TopTopics {
		topics = append(topics, &queryv1.TopicCount{Topic: counted.Topic, Count: counted.Count})
	}
	return &queryv1.SummarizeResponse{BySource: summary.BySource, BySentiment: summary.BySentiment, TopTopics: topics}
}
