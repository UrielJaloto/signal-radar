package grpcclient

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io/fs"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	deliveryv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/delivery/v1"
	queryv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/query/v1"
	trendv1 "github.com/UrielJaloto/signal-radar/internal/contract/radar/trend/v1"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/mtls"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/resilience"
	"github.com/UrielJaloto/signal-radar/internal/services/insight"
)

var (
	validFrom  = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	validUntil = time.Date(2036, 1, 1, 0, 0, 0, 0, time.UTC)
	firstHour  = time.Date(2026, 3, 14, 0, 0, 0, 0, time.UTC)
)

type fixedClock struct{}

func (fixedClock) Now() time.Time {
	return validFrom
}

func writePEM(t *testing.T, path, kind string, content []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: content}), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func createCertificate(t *testing.T, template, parent *x509.Certificate, key, signer *ecdsa.PrivateKey) *x509.Certificate {
	t.Helper()
	raw, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, signer)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	certificate, _ := x509.ParseCertificate(raw)
	return certificate
}

func writeTLSFiles(t *testing.T) mtls.TLSFiles {
	t.Helper()
	directory := t.TempDir()
	authorityKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	authorityTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "radar-ca"}, IsCA: true, BasicConstraintsValid: true,
		NotBefore: validFrom, NotAfter: validUntil, KeyUsage: x509.KeyUsageCertSign,
	}
	authority := createCertificate(t, authorityTemplate, authorityTemplate, authorityKey, authorityKey)
	leafKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leaf := createCertificate(t, &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"},
		NotBefore: validFrom, NotAfter: validUntil, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}, authority, leafKey, authorityKey)
	encodedKey, _ := x509.MarshalECPrivateKey(leafKey)
	files := mtls.TLSFiles{CAFile: filepath.Join(directory, "ca.crt"), CertificateFile: filepath.Join(directory, "tls.crt"), KeyFile: filepath.Join(directory, "tls.key")}
	writePEM(t, files.CAFile, "CERTIFICATE", authority.Raw)
	writePEM(t, files.CertificateFile, "CERTIFICATE", leaf.Raw)
	writePEM(t, files.KeyFile, "EC PRIVATE KEY", encodedKey)
	return files
}

type queryServer struct {
	queryv1.UnimplementedSignalQueryServiceServer
	mutex        sync.Mutex
	searchError  error
	searchAnswer *queryv1.SearchResponse
	received     chan *queryv1.SearchRequest
	statusError  error
	lastStatus   *queryv1.ChangeStatusRequest
}

func (s *queryServer) ChangeStatus(_ context.Context, request *queryv1.ChangeStatusRequest) (*queryv1.ChangeStatusResponse, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.lastStatus = request
	return &queryv1.ChangeStatusResponse{}, s.statusError
}

func (s *queryServer) Search(ctx context.Context, request *queryv1.SearchRequest) (*queryv1.SearchResponse, error) {
	s.mutex.Lock()
	answer, failure := s.searchAnswer, s.searchError
	s.mutex.Unlock()
	s.received <- request
	if failure == errHang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return answer, failure
}

func (s *queryServer) answer(response *queryv1.SearchResponse, failure error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.searchAnswer, s.searchError = response, failure
}

func (s *queryServer) Summarize(_ context.Context, request *queryv1.SummarizeRequest) (*queryv1.SummarizeResponse, error) {
	if request.GetWatchId() == "missing" {
		return nil, status.Error(codes.NotFound, "watch")
	}
	return &queryv1.SummarizeResponse{
		BySource: map[string]int64{"bluesky": 4}, BySentiment: map[string]int64{"positive": 4},
		TopTopics: []*queryv1.TopicCount{{Topic: "go", Count: 3}},
	}, nil
}

type trendServer struct {
	trendv1.UnimplementedTrendServiceServer
	window chan trendv1.Window
}

func (s *trendServer) ReadSeries(_ context.Context, request *trendv1.ReadSeriesRequest) (*trendv1.ReadSeriesResponse, error) {
	s.window <- request.GetWindow()
	if request.GetWatchId() == "missing" {
		return nil, status.Error(codes.NotFound, "watch")
	}
	points := make([]*trendv1.Point, 0, 60)
	for index := range 60 {
		points = append(points, &trendv1.Point{Start: timestamppb.New(firstHour.Add(time.Duration(index) * time.Hour)), Count: int64(index)})
	}
	return &trendv1.ReadSeriesResponse{Points: points}, nil
}

type deliveryServer struct {
	deliveryv1.UnimplementedDeliveryServiceServer
	nextCursor atomic.Value
}

func (s *deliveryServer) ListDeliveries(_ context.Context, request *deliveryv1.ListDeliveriesRequest) (*deliveryv1.ListDeliveriesResponse, error) {
	if request.GetRuleId() == "missing" {
		return nil, status.Error(codes.NotFound, "rule")
	}
	nextCursor, _ := s.nextCursor.Load().(string)
	return &deliveryv1.ListDeliveriesResponse{NextCursor: nextCursor, Deliveries: []*deliveryv1.Delivery{
		{Id: "d-1", Status: deliveryv1.DeliveryStatus_DELIVERY_STATUS_SUCCEEDED, Attempts: 2, CreatedAt: timestamppb.New(firstHour), LastAttemptAt: timestamppb.New(firstHour.Add(time.Minute))},
		{Id: "d-2", Status: deliveryv1.DeliveryStatus_DELIVERY_STATUS_DEAD, Attempts: 5, LastError: "500", CreatedAt: timestamppb.New(firstHour), LastAttemptAt: timestamppb.New(firstHour.Add(time.Hour))},
	}}, nil
}

var errHang = errors.New("hang")

type testServers struct {
	query    *queryServer
	trend    *trendServer
	delivery *deliveryServer
}

func startServers(t *testing.T, callTimeout time.Duration) (testServers, *grpc.ClientConn) {
	t.Helper()
	files := writeTLSFiles(t)
	serverConfig, err := mtls.BuildServerConfig(files, fixedClock{})
	if err != nil {
		t.Fatalf("server config: %v", err)
	}
	servers := testServers{query: &queryServer{received: make(chan *queryv1.SearchRequest, 8)}, trend: &trendServer{window: make(chan trendv1.Window, 8)}, delivery: &deliveryServer{}}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverConfig)))
	queryv1.RegisterSignalQueryServiceServer(server, servers.query)
	trendv1.RegisterTrendServiceServer(server, servers.trend)
	deliveryv1.RegisterDeliveryServiceServer(server, servers.delivery)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	clientConfig, _ := mtls.BuildMutualClientConfig(files, "localhost", fixedClock{})
	connection, err := Dial("dns:///"+listener.Addr().String(), clientConfig, ClientSettings{CallTimeout: callTimeout, Keepalive: time.Minute})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return servers, connection
}

func settingsOf(timeout time.Duration) ClientSettings {
	return ClientSettings{CallTimeout: timeout, Keepalive: time.Minute}
}

func TestQueryClient_Search_Converts(t *testing.T) {
	servers, connection := startServers(t, 5*time.Second)
	nextCursor, _ := page.NewCursor(firstHour, "s-9")
	servers.query.answer(&queryv1.SearchResponse{NextCursor: nextCursor.Encode(), Signals: []*queryv1.Signal{
		{Id: "s-1", Source: "bluesky", Sentiment: queryv1.Sentiment_SENTIMENT_NEGATIVE, Topics: []string{"go"}, IsJobPosting: true, PublishedAt: timestamppb.New(firstHour)},
		{Id: "s-2"},
	}}, nil)
	query, _ := watch.ParseQuery("golang")
	cursor, _ := page.NewCursor(firstHour, "s-0")
	request := insight.SearchRequest{TenantID: "t-1", Query: query, Filters: insight.SignalFilters{WatchID: "w-1", Sentiment: "positive"}, From: firstHour, Cursor: cursor, Limit: 25}
	result, err := NewQueryClient(connection, settingsOf(5*time.Second)).SearchSignals(t.Context(), request)
	if err != nil || len(result.Signals) != 2 || result.NextCursor != nextCursor {
		t.Fatalf("result = %+v, error = %v", result, err)
	}
	if first := result.Signals[0]; first.Sentiment != "negative" || !first.PublishedAt.Equal(firstHour) || !first.IsJobPosting || !result.Signals[1].PublishedAt.IsZero() {
		t.Fatalf("signals = %+v", result.Signals)
	}
	sent := <-servers.query.received
	if sent.GetTenantId() != "t-1" || sent.GetQuery() != "golang" || sent.GetFilters().GetSentiment() != queryv1.Sentiment_SENTIMENT_POSITIVE || sent.GetCursor() != cursor.Encode() || sent.GetLimit() != 25 || sent.GetTo() != nil {
		t.Fatalf("sent = %v", sent)
	}
}

func TestQueryClient_Search_MapsErrors(t *testing.T) {
	servers, connection := startServers(t, 5*time.Second)
	client := NewQueryClient(connection, settingsOf(5*time.Second))
	query, _ := watch.ParseQuery("golang")
	search := func(failure error) error {
		servers.query.answer(&queryv1.SearchResponse{}, failure)
		_, err := client.SearchSignals(t.Context(), insight.SearchRequest{Query: query})
		<-servers.query.received
		return err
	}
	if err := search(status.Error(codes.NotFound, "watch")); !errors.Is(err, insight.ErrWatchNotFound) {
		t.Fatalf("not found error = %v", err)
	}
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
		var unavailable *resilience.UnavailableError
		if err := search(status.Error(code, "down")); !errors.As(err, &unavailable) || unavailable.Dependency != "query service" {
			t.Fatalf("%s error = %v", code, err)
		}
	}
	if err := search(status.Error(codes.Internal, "boom")); status.Code(err) != codes.Internal {
		t.Fatalf("internal error = %v", err)
	}
	servers.query.answer(&queryv1.SearchResponse{NextCursor: "!!"}, nil)
	if _, err := client.SearchSignals(t.Context(), insight.SearchRequest{Query: query}); !errors.Is(err, page.ErrInvalidCursor) {
		t.Fatalf("cursor error = %v", err)
	}
}

func TestDial_AppliesCallTimeout(t *testing.T) {
	servers, connection := startServers(t, 50*time.Millisecond)
	servers.query.answer(nil, errHang)
	query, _ := watch.ParseQuery("golang")
	deadline, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err := NewQueryClient(connection, settingsOf(50*time.Millisecond)).SearchSignals(deadline, insight.SearchRequest{Query: query})
	var unavailable *resilience.UnavailableError
	if !errors.As(err, &unavailable) || deadline.Err() != nil {
		t.Fatalf("error = %v, outer deadline = %v", err, deadline.Err())
	}
}

func TestDial_InvalidOption(t *testing.T) {
	if _, err := Dial("dns:///localhost:1", &tls.Config{}, settingsOf(time.Second), grpc.WithDefaultServiceConfig("not json")); err == nil {
		t.Fatal("invalid service config accepted")
	}
}

func TestQueryClient_Summarize(t *testing.T) {
	_, connection := startServers(t, 5*time.Second)
	client := NewQueryClient(connection, settingsOf(5*time.Second))
	result, err := client.SummarizeSignals(t.Context(), insight.SummaryRequest{TenantID: "t-1", WatchID: "w-1", From: firstHour, To: firstHour.Add(time.Hour)})
	want := insight.SummaryResult{BySource: map[string]int64{"bluesky": 4}, BySentiment: map[string]int64{"positive": 4}, TopTopics: []insight.TopicCount{{Topic: "go", Count: 3}}}
	if err != nil || !reflect.DeepEqual(result, want) {
		t.Fatalf("result = %+v, error = %v", result, err)
	}
	if _, err := client.SummarizeSignals(t.Context(), insight.SummaryRequest{WatchID: "missing"}); !errors.Is(err, insight.ErrWatchNotFound) {
		t.Fatalf("error = %v", err)
	}
}

func TestTrendClient_ReadSeries_Converts(t *testing.T) {
	servers, connection := startServers(t, 5*time.Second)
	client := NewTrendClient(connection, settingsOf(5*time.Second))
	points, err := client.ReadTrend(t.Context(), insight.TrendRequest{TenantID: "t-1", WatchID: "w-1", Window: trend.WindowSixHours})
	if err != nil || len(points) != 60 || <-servers.trend.window != trendv1.Window_WINDOW_SIX_HOURS {
		t.Fatalf("points = %d, error = %v", len(points), err)
	}
	for index, point := range points {
		if !point.Start.Equal(firstHour.Add(time.Duration(index)*time.Hour)) || point.Count != int64(index) {
			t.Fatalf("point %d = %+v", index, point)
		}
	}
	if _, err := client.ReadTrend(t.Context(), insight.TrendRequest{WatchID: "missing"}); !errors.Is(err, insight.ErrWatchNotFound) {
		t.Fatalf("error = %v", err)
	}
}

func TestDeliveryClient_ListDeliveries_Converts(t *testing.T) {
	servers, connection := startServers(t, 5*time.Second)
	nextCursor, _ := page.NewCursor(firstHour, "d-2")
	servers.delivery.nextCursor.Store(nextCursor.Encode())
	client := NewDeliveryClient(connection, settingsOf(5*time.Second))
	result, err := client.ListDeliveries(t.Context(), insight.DeliveryRequest{TenantID: "t-1", RuleID: "r-1", Limit: 10})
	want := insight.DeliveryPage{NextCursor: nextCursor, Deliveries: []insight.DeliveryView{
		{ID: "d-1", Status: "succeeded", Attempts: 2, CreatedAt: firstHour, DeliveredAt: firstHour.Add(time.Minute)},
		{ID: "d-2", Status: "dead", Attempts: 5, LastError: "500", CreatedAt: firstHour},
	}}
	if err != nil || !reflect.DeepEqual(result, want) {
		t.Fatalf("result = %+v, error = %v", result, err)
	}
	if _, err := client.ListDeliveries(t.Context(), insight.DeliveryRequest{RuleID: "missing"}); !errors.Is(err, insight.ErrRuleNotFound) {
		t.Fatalf("not found error = %v", err)
	}
	servers.delivery.nextCursor.Store("!!")
	if _, err := client.ListDeliveries(t.Context(), insight.DeliveryRequest{RuleID: "r-1"}); !errors.Is(err, page.ErrInvalidCursor) {
		t.Fatalf("cursor error = %v", err)
	}
}

func TestDialMutual_TargetWithoutPort(t *testing.T) {
	if _, err := DialMutual(MutualDialSettings{Target: "radar-index", Client: settingsOf(time.Second)}); err == nil {
		t.Fatal("target without port accepted")
	}
}

func TestDialMutual_MissingCertificates(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.pem")
	settings := MutualDialSettings{
		Target: "radar-index:9090", Client: settingsOf(time.Second),
		TLSFiles: mtls.TLSFiles{CAFile: missing, CertificateFile: missing, KeyFile: missing},
	}
	if _, err := DialMutual(settings); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("error = %v, want a missing file", err)
	}
}

func TestDialMutual_BuildsAClientForTheTargetHost(t *testing.T) {
	settings := MutualDialSettings{Target: "radar-index:9090", TLSFiles: writeTLSFiles(t), Client: settingsOf(time.Second), Clock: fixedClock{}}
	connection, err := DialMutual(settings)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if target := connection.Target(); target != settings.Target {
		t.Fatalf("target = %q, want %q", target, settings.Target)
	}
}

func TestQueryClient_ChangeSignalStatus(t *testing.T) {
	servers, connection := startServers(t, 5*time.Second)
	client := NewQueryClient(connection, settingsOf(5*time.Second))
	if err := client.ChangeSignalStatus(t.Context(), insight.StatusRequest{TenantID: "t-1", Fingerprint: "fp-1", Status: "done"}); err != nil {
		t.Fatal(err)
	}
	if received := servers.query.lastStatus; received.GetTenantId() != "t-1" || received.GetSignalId() != "fp-1" || received.GetStatus() != "done" {
		t.Fatalf("received = %v", received)
	}
	servers.query.statusError = status.Error(codes.NotFound, "signal not found")
	if err := client.ChangeSignalStatus(t.Context(), insight.StatusRequest{TenantID: "t-1", Fingerprint: "ghost", Status: "done"}); !errors.Is(err, insight.ErrSignalNotFound) {
		t.Fatalf("error = %v", err)
	}
}
