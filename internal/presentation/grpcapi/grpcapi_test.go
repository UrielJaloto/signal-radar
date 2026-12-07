package grpcapi

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	deliveryv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/delivery/v1"
	queryv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/query/v1"
	trendv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/trend/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/services/deliverylog"
	"github.com/UrielJaloto/signal-radar/internal/services/indexing"
	"github.com/UrielJaloto/signal-radar/internal/services/trending"
)

var testInstant = time.Date(2026, 3, 14, 12, 0, 0, 0, time.UTC)

type outageError struct{}

func (outageError) Error() string     { return "store down" }
func (outageError) Unavailable() bool { return true }

type fakeBackends struct {
	searched   indexing.SearchInput
	summarized indexing.SummaryInput
	changed    indexing.StatusChange
	series     trending.SeriesInput
	listed     deliverylog.ListInput
	failure    error
	isPanicky  bool
}

func (f *fakeBackends) Search(_ context.Context, input indexing.SearchInput) (indexing.SearchOutput, error) {
	if f.isPanicky {
		panic("index exploded")
	}
	f.searched = input
	stored := indexing.StoredSignal{Fingerprint: "fp-1", Source: "bluesky", URL: "https://bsky.app/x", Text: "hello", Language: "en", Sentiment: "negative", Topics: []string{"go"}, IsJobPosting: true, PublishedAt: testInstant, Status: "new", URLs: []string{"https://bsky.app/x"}}
	return indexing.SearchOutput{Signals: []indexing.StoredSignal{stored}, NextCursor: "next"}, f.failure
}

func (f *fakeBackends) Summarize(_ context.Context, input indexing.SummaryInput) (indexing.Summary, error) {
	f.summarized = input
	return indexing.Summary{BySource: map[string]int64{"bluesky": 2}, BySentiment: map[string]int64{"neutral": 1}, TopTopics: []indexing.TopicCount{{Topic: "go", Count: 2}}}, f.failure
}

func (f *fakeBackends) ChangeStatus(_ context.Context, change indexing.StatusChange) error {
	f.changed = change
	return f.failure
}

func (f *fakeBackends) ReadSeries(_ context.Context, input trending.SeriesInput) ([]trending.SeriesPoint, error) {
	f.series = input
	return []trending.SeriesPoint{{Start: testInstant, Count: 4}}, f.failure
}

func (f *fakeBackends) ListDeliveries(_ context.Context, input deliverylog.ListInput) (deliverylog.DeliveryPage, error) {
	f.listed = input
	view := deliverylog.DeliveryView{ID: "d-1", Status: "dead", Attempts: 8, LastError: "timeout", CreatedAt: testInstant, LastAttemptAt: testInstant}
	return deliverylog.DeliveryPage{Deliveries: []deliverylog.DeliveryView{view}, NextCursor: "n2"}, f.failure
}

type grpcRig struct {
	backends   *fakeBackends
	logs       *bytes.Buffer
	connection *grpc.ClientConn
}

func newGRPCRig(t *testing.T) *grpcRig {
	t.Helper()
	rig := &grpcRig{backends: &fakeBackends{}, logs: &bytes.Buffer{}}
	server := NewServer(&tls.Config{MinVersion: tls.VersionTLS13}, slog.New(slog.NewTextHandler(rig.logs, nil)), grpc.Creds(insecure.NewCredentials()))
	queryv1.RegisterSignalQueryServiceServer(server, NewQueryServer(rig.backends))
	trendv1.RegisterTrendServiceServer(server, NewTrendServer(rig.backends))
	deliveryv1.RegisterDeliveryServiceServer(server, NewDeliveryServer(rig.backends))
	listener := bufconn.Listen(1 << 20)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	connection, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	rig.connection = connection
	return rig
}

func callContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestQueryServer_Search_Cases(t *testing.T) {
	rig := newGRPCRig(t)
	client := queryv1.NewSignalQueryServiceClient(rig.connection)
	request := &queryv1.SearchRequest{
		TenantId: "t-1", Query: "golang", Cursor: "c1", Limit: 5, From: encodeTimestamp(testInstant),
		Filters: &queryv1.SignalFilters{WatchId: "w-1", Source: "bluesky", Topic: "go", Sentiment: queryv1.Sentiment_SENTIMENT_POSITIVE, IsJobPostingOnly: true},
	}
	response, err := client.Search(callContext(t), request)
	want := indexing.SearchInput{
		TenantID: "t-1", Query: "golang", Cursor: "c1", Limit: 5, From: testInstant,
		Filters: indexing.SignalFilters{WatchID: "w-1", Source: "bluesky", Topic: "go", Sentiment: "positive", IsJobPostingOnly: true},
	}
	if err != nil || !reflect.DeepEqual(rig.backends.searched, want) {
		t.Fatalf("err %v, input %+v", err, rig.backends.searched)
	}
	signal := response.GetSignals()[0]
	if signal.GetStatus() != "new" || len(signal.GetUrls()) != 1 {
		t.Fatalf("triage fields = %v", signal)
	}
	if signal.GetId() != "fp-1" || signal.GetSentiment() != queryv1.Sentiment_SENTIMENT_NEGATIVE || !signal.GetPublishedAt().AsTime().Equal(testInstant) || response.GetNextCursor() != "next" {
		t.Fatalf("response = %v", response)
	}
	rig.backends.failure = fmt.Errorf("parsing: %w", watch.ErrInvalidQuery)
	if _, err := client.Search(callContext(t), &queryv1.SearchRequest{TenantId: "t-1", Query: "(("}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid query = %v", err)
	}
}

func TestQueryServer_Search_DependencyUnavailable(t *testing.T) {
	rig := newGRPCRig(t)
	rig.backends.failure = fmt.Errorf("searching: %w", outageError{})
	_, err := queryv1.NewSignalQueryServiceClient(rig.connection).Search(callContext(t), &queryv1.SearchRequest{TenantId: "t-1"})
	if status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), "store down") {
		t.Fatalf("outage = %v", err)
	}
}

func TestQueryServer_Summarize(t *testing.T) {
	rig := newGRPCRig(t)
	client := queryv1.NewSignalQueryServiceClient(rig.connection)
	response, err := client.Summarize(callContext(t), &queryv1.SummarizeRequest{TenantId: "t-1", WatchId: "w-1", To: encodeTimestamp(testInstant)})
	if err != nil || rig.backends.summarized != (indexing.SummaryInput{TenantID: "t-1", WatchID: "w-1", To: testInstant}) {
		t.Fatalf("err %v, input %+v", err, rig.backends.summarized)
	}
	if response.GetBySource()["bluesky"] != 2 || response.GetBySentiment()["neutral"] != 1 || response.GetTopTopics()[0].GetTopic() != "go" {
		t.Fatalf("response = %v", response)
	}
	rig.backends.failure = errors.New("disk full")
	if _, err := client.Summarize(callContext(t), &queryv1.SummarizeRequest{TenantId: "t-1"}); status.Code(err) != codes.Internal || strings.Contains(err.Error(), "disk full") {
		t.Fatalf("internal = %v", err)
	}
}

func TestQueryServer_ChangeStatus_Cases(t *testing.T) {
	rig := newGRPCRig(t)
	client := queryv1.NewSignalQueryServiceClient(rig.connection)
	request := &queryv1.ChangeStatusRequest{TenantId: "t-1", SignalId: "fp-1", Status: "done"}
	if _, err := client.ChangeStatus(callContext(t), request); err != nil || rig.backends.changed != (indexing.StatusChange{TenantID: "t-1", Fingerprint: "fp-1", Status: "done"}) {
		t.Fatalf("err %v, change %+v", err, rig.backends.changed)
	}
	cases := map[error]codes.Code{indexing.ErrInvalidStatus: codes.InvalidArgument, indexing.ErrSignalNotFound: codes.NotFound}
	for failure, want := range cases {
		rig.backends.failure = fmt.Errorf("changing: %w", failure)
		if _, err := client.ChangeStatus(callContext(t), request); status.Code(err) != want {
			t.Fatalf("%v: code = %v", failure, status.Code(err))
		}
	}
}

func TestTrendServer_ReadSeries_InvalidWindow(t *testing.T) {
	rig := newGRPCRig(t)
	client := trendv1.NewTrendServiceClient(rig.connection)
	response, err := client.ReadSeries(callContext(t), &trendv1.ReadSeriesRequest{TenantId: "t-1", WatchId: "w-1", Window: trendv1.Window_WINDOW_SIX_HOURS})
	if err != nil || rig.backends.series.Window != trend.WindowSixHours || response.GetPoints()[0].GetCount() != 4 {
		t.Fatalf("err %v, input %+v, response %v", err, rig.backends.series, response)
	}
	rig.backends.failure = trend.ErrInvalidWindow
	if _, err := client.ReadSeries(callContext(t), &trendv1.ReadSeriesRequest{TenantId: "t-1", WatchId: "w-1"}); status.Code(err) != codes.InvalidArgument || rig.backends.series.Window != "" {
		t.Fatalf("invalid window = %v", err)
	}
}

func TestDeliveryServer_ListDeliveries(t *testing.T) {
	rig := newGRPCRig(t)
	client := deliveryv1.NewDeliveryServiceClient(rig.connection)
	response, err := client.ListDeliveries(callContext(t), &deliveryv1.ListDeliveriesRequest{TenantId: "t-1", RuleId: "r-1", Cursor: "c", Limit: 3})
	if err != nil || rig.backends.listed != (deliverylog.ListInput{TenantID: "t-1", RuleID: "r-1", Cursor: "c", Limit: 3}) {
		t.Fatalf("err %v, input %+v", err, rig.backends.listed)
	}
	delivery := response.GetDeliveries()[0]
	if delivery.GetStatus() != deliveryv1.DeliveryStatus_DELIVERY_STATUS_DEAD || delivery.GetAttempts() != 8 || delivery.GetNextAttemptAt() != nil || response.GetNextCursor() != "n2" {
		t.Fatalf("response = %v", response)
	}
	rig.backends.failure = deliverylog.ErrMissingRule
	if _, err := client.ListDeliveries(callContext(t), &deliveryv1.ListDeliveriesRequest{TenantId: "t-1"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing rule = %v", err)
	}
}

func TestNewServer_RecoversPanic(t *testing.T) {
	rig := newGRPCRig(t)
	client := queryv1.NewSignalQueryServiceClient(rig.connection)
	rig.backends.isPanicky = true
	if _, err := client.Search(callContext(t), &queryv1.SearchRequest{TenantId: "t-1"}); status.Code(err) != codes.Internal {
		t.Fatalf("panic = %v", err)
	}
	rig.backends.isPanicky = false
	if _, err := client.Search(callContext(t), &queryv1.SearchRequest{TenantId: "t-1"}); err != nil {
		t.Fatalf("server not alive: %v", err)
	}
	health, err := healthv1.NewHealthClient(rig.connection).Check(callContext(t), &healthv1.HealthCheckRequest{})
	if err != nil || health.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("health = %v %v", health, err)
	}
	if logs := rig.logs.String(); !strings.Contains(logs, "grpc handler panicked") || !strings.Contains(logs, "code=Internal") {
		t.Fatalf("logs = %s", logs)
	}
}

func TestToStatus_ContextErrors(t *testing.T) {
	if code := status.Code(toStatus(context.Canceled)); code != codes.Canceled {
		t.Fatalf("canceled = %s", code)
	}
	if code := status.Code(toStatus(fmt.Errorf("query: %w", context.DeadlineExceeded))); code != codes.DeadlineExceeded {
		t.Fatalf("deadline = %s", code)
	}
	if !decodeTimestamp(nil).IsZero() || encodeTimestamp(time.Time{}) != nil {
		t.Fatal("zero timestamps not preserved")
	}
}
