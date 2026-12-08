package insight

import (
	"context"
	"errors"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/domain/trend"
	"github.com/UrielJaloto/signal-radar/internal/domain/watch"
)

var (
	from          = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to            = from.Add(7 * 24 * time.Hour)
	clientAddress = netip.MustParseAddr("203.0.113.7")
	errStore      = errors.New("store failed")
)

type unavailableError struct{}

func (unavailableError) Error() string     { return "service unavailable" }
func (unavailableError) Unavailable() bool { return true }

type insightReaders struct {
	watches      map[string]string
	rules        map[string]string
	tenantIDs    []string
	readerError  error
	finderError  error
	lastSearch   SearchRequest
	lastDelivery DeliveryRequest
	lastStatus   StatusRequest
	pages        [][]SignalView
	searches     []SearchRequest
}

func (r *insightReaders) ChangeSignalStatus(_ context.Context, request StatusRequest) error {
	r.lastStatus = request
	return r.readerError
}

func newInsightReaders() *insightReaders {
	return &insightReaders{watches: map[string]string{"w1": "t1"}, rules: map[string]string{"r1": "t1"}}
}

func (i *insightReaders) SearchSignals(_ context.Context, request SearchRequest) (SearchResult, error) {
	i.tenantIDs = append(i.tenantIDs, request.TenantID)
	i.lastSearch = request
	i.searches = append(i.searches, request)
	if len(i.pages) > 0 {
		next := i.pages[0]
		i.pages = i.pages[1:]
		return SearchResult{Signals: next}, i.readerError
	}
	return SearchResult{Signals: []SignalView{{ID: "s1"}}}, i.readerError
}

func (i *insightReaders) SummarizeSignals(_ context.Context, request SummaryRequest) (SummaryResult, error) {
	i.tenantIDs = append(i.tenantIDs, request.TenantID)
	return SummaryResult{BySource: map[string]int64{"bluesky": 3}}, i.readerError
}

func (i *insightReaders) ReadTrend(_ context.Context, request TrendRequest) ([]trend.Point, error) {
	i.tenantIDs = append(i.tenantIDs, request.TenantID)
	return []trend.Point{{Start: from, Count: 4}}, i.readerError
}

func (i *insightReaders) ListDeliveries(_ context.Context, request DeliveryRequest) (DeliveryPage, error) {
	i.tenantIDs = append(i.tenantIDs, request.TenantID)
	i.lastDelivery = request
	return DeliveryPage{Deliveries: []DeliveryView{{ID: "d1"}}}, i.readerError
}

func (i *insightReaders) FindWatch(_ context.Context, tenantID, id string) (watch.Watch, bool, error) {
	if i.finderError != nil {
		return watch.Watch{}, false, i.finderError
	}
	return watch.Watch{}, i.watches[id] == tenantID, nil
}

func (i *insightReaders) FindRule(_ context.Context, tenantID, id string) (alert.Rule, bool, error) {
	if i.finderError != nil {
		return alert.Rule{}, false, i.finderError
	}
	return alert.Rule{}, i.rules[id] == tenantID, nil
}

func newService(readers *insightReaders) *Service {
	return NewService(readers, readers, readers, readers, readers)
}

func userActor(t *testing.T, tenantID, role string) actor.Actor {
	t.Helper()
	requester, err := actor.NewUserActor(actor.UserInput{TenantID: tenantID, UserID: "u1", Role: role, RequestID: "r1", ClientAddress: clientAddress})
	if err != nil {
		t.Fatal(err)
	}
	return requester
}

func keyActor(t *testing.T, scope string) actor.Actor {
	t.Helper()
	requester, err := actor.NewKeyActor(actor.KeyInput{TenantID: "t1", APIKeyID: "k1", RequestID: "r1", Scopes: []string{scope}})
	if err != nil {
		t.Fatal(err)
	}
	return requester
}

func assertTenantIDs(t *testing.T, readers *insightReaders, tenantID string) {
	t.Helper()
	for _, sent := range readers.tenantIDs {
		if sent != tenantID {
			t.Fatalf("tenant ids = %v, want only %s", readers.tenantIDs, tenantID)
		}
	}
}

func TestService_Search_Cases(t *testing.T) {
	cases := []struct {
		name        string
		requester   func(t *testing.T) actor.Actor
		input       SearchInput
		readerError error
		err         error
	}{
		{name: "valid", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SearchInput{Query: "golang job", From: from, To: to}},
		{name: "empty query", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SearchInput{From: from, To: to}},
		{name: "invalid query", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SearchInput{Query: "a", From: from, To: to}, err: watch.ErrInvalidQuery},
		{name: "limit 101", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SearchInput{From: from, To: to, Limit: 101}, err: page.ErrInvalidLimit},
		{name: "open period", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SearchInput{}},
		{name: "only from", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SearchInput{From: from}},
		{name: "from after to", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SearchInput{From: to, To: from}, err: ErrInvalidPeriod},
		{name: "91 days", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SearchInput{From: from, To: from.Add(91 * 24 * time.Hour)}, err: ErrInvalidPeriod},
		{name: "reader down", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SearchInput{From: from, To: to}, readerError: unavailableError{}, err: unavailableError{}},
		{name: "key without scope", requester: func(t *testing.T) actor.Actor { return keyActor(t, apikey.ScopeReadAlerts) }, input: SearchInput{From: from, To: to}, err: ErrForbidden},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			readers := newInsightReaders()
			readers.readerError = testCase.readerError
			result, err := newService(readers).Search(context.Background(), testCase.requester(t), testCase.input)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			var unavailable interface{ Unavailable() bool }
			if testCase.readerError != nil && !errors.As(err, &unavailable) {
				t.Fatalf("error = %v, want an unavailable error", err)
			}
			if err == nil && (len(result.Signals) != 1 || readers.lastSearch.Limit != page.DefaultLimit) {
				t.Fatalf("result = %+v, request = %+v", result, readers.lastSearch)
			}
			assertTenantIDs(t, readers, "t1")
		})
	}
}

func TestService_Summarize_Cases(t *testing.T) {
	cases := []struct {
		name      string
		requester func(t *testing.T) actor.Actor
		input     SummaryInput
		err       error
	}{
		{name: "own watch", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SummaryInput{WatchID: "w1", From: from, To: to}},
		{name: "other tenant", requester: func(t *testing.T) actor.Actor { return userActor(t, "t2", tenant.RoleViewer) }, input: SummaryInput{WatchID: "w1", From: from, To: to}, err: ErrWatchNotFound},
		{name: "key with only alerts read", requester: func(t *testing.T) actor.Actor { return keyActor(t, apikey.ScopeReadAlerts) }, input: SummaryInput{WatchID: "w1", From: from, To: to}, err: ErrForbidden},
		{name: "from after to", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SummaryInput{WatchID: "w1", From: to, To: from}, err: ErrInvalidPeriod},
		{name: "missing watch", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: SummaryInput{From: from, To: to}, err: ErrMissingWatch},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			readers := newInsightReaders()
			requester := testCase.requester(t)
			result, err := newService(readers).Summarize(context.Background(), requester, testCase.input)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && result.BySource["bluesky"] != 3 {
				t.Fatalf("result = %+v", result)
			}
			assertTenantIDs(t, readers, requester.TenantID())
		})
	}
}

func TestService_ReadTrend_Cases(t *testing.T) {
	cases := []struct {
		name      string
		requester func(t *testing.T) actor.Actor
		window    string
		err       error
	}{
		{name: "1h", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, window: "1h"},
		{name: "2h", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, window: "2h", err: trend.ErrInvalidWindow},
		{name: "other tenant", requester: func(t *testing.T) actor.Actor { return userActor(t, "t2", tenant.RoleViewer) }, window: "1h", err: ErrWatchNotFound},
		{name: "key with only alerts read", requester: func(t *testing.T) actor.Actor { return keyActor(t, apikey.ScopeReadAlerts) }, window: "1h", err: ErrForbidden},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			readers := newInsightReaders()
			requester := testCase.requester(t)
			points, err := newService(readers).ReadTrend(context.Background(), requester, TrendInput{WatchID: "w1", Window: testCase.window})
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (len(points) != 1 || points[0].Count != 4 || !points[0].Start.Equal(from)) {
				t.Fatalf("points = %+v", points)
			}
			assertTenantIDs(t, readers, requester.TenantID())
		})
	}
}

func TestService_ListDeliveries_Cases(t *testing.T) {
	cases := []struct {
		name      string
		requester func(t *testing.T) actor.Actor
		input     DeliveryListInput
		err       error
	}{
		{name: "own rule", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleEditor) }, input: DeliveryListInput{RuleID: "r1"}},
		{name: "other tenant", requester: func(t *testing.T) actor.Actor { return userActor(t, "t2", tenant.RoleEditor) }, input: DeliveryListInput{RuleID: "r1"}, err: ErrRuleNotFound},
		{name: "viewer allowed", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: DeliveryListInput{RuleID: "r1"}},
		{name: "invalid limit", requester: func(t *testing.T) actor.Actor { return userActor(t, "t1", tenant.RoleViewer) }, input: DeliveryListInput{RuleID: "r1", Limit: -1}, err: page.ErrInvalidLimit},
		{name: "key without scope", requester: func(t *testing.T) actor.Actor { return keyActor(t, apikey.ScopeReadSignals) }, input: DeliveryListInput{RuleID: "r1"}, err: ErrForbidden},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			readers := newInsightReaders()
			requester := testCase.requester(t)
			listed, err := newService(readers).ListDeliveries(context.Background(), requester, testCase.input)
			if !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
			if err == nil && (len(listed.Deliveries) != 1 || readers.lastDelivery.RuleID != "r1") {
				t.Fatalf("page = %+v", listed)
			}
			assertTenantIDs(t, readers, requester.TenantID())
		})
	}
}

func TestService_Readers_WrapFailures(t *testing.T) {
	readers := newInsightReaders()
	service := newService(readers)
	viewer := userActor(t, "t1", tenant.RoleViewer)
	readers.readerError = errStore
	calls := []func() error{
		func() error {
			_, err := service.Summarize(context.Background(), viewer, SummaryInput{WatchID: "w1", From: from, To: to})
			return err
		},
		func() error {
			_, err := service.ReadTrend(context.Background(), viewer, TrendInput{WatchID: "w1", Window: "1h"})
			return err
		},
		func() error {
			_, err := service.ListDeliveries(context.Background(), viewer, DeliveryListInput{RuleID: "r1"})
			return err
		},
	}
	for index, call := range calls {
		if err := call(); !errors.Is(err, errStore) {
			t.Errorf("call %d error = %v, want %v", index, err, errStore)
		}
	}
	readers.readerError, readers.finderError = nil, errStore
	calls = calls[1:]
	for index, call := range calls {
		if err := call(); !errors.Is(err, errStore) {
			t.Errorf("finder call %d error = %v, want %v", index, err, errStore)
		}
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	readers := newInsightReaders()
	service := newService(readers)
	viewer := userActor(t, "t1", tenant.RoleViewer)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := []func() error{
		func() error { _, err := service.Search(ctx, viewer, SearchInput{}); return err },
		func() error { _, err := service.Summarize(ctx, viewer, SummaryInput{}); return err },
		func() error { _, err := service.ReadTrend(ctx, viewer, TrendInput{}); return err },
		func() error { _, err := service.ListDeliveries(ctx, viewer, DeliveryListInput{}); return err },
	}
	for index, call := range calls {
		if err := call(); !errors.Is(err, context.Canceled) {
			t.Errorf("call %d error = %v, want %v", index, err, context.Canceled)
		}
	}
	if len(readers.tenantIDs) != 0 {
		t.Fatalf("readers called %d times", len(readers.tenantIDs))
	}
}

func TestService_ChangeStatus_Cases(t *testing.T) {
	cases := []struct {
		name      string
		role      string
		input     StatusInput
		readerErr error
		want      error
	}{
		{name: "editor marks done", role: tenant.RoleEditor, input: StatusInput{Fingerprint: "fp", Status: signal.StatusDone}},
		{name: "viewer forbidden", role: tenant.RoleViewer, input: StatusInput{Fingerprint: "fp", Status: signal.StatusDone}, want: ErrForbidden},
		{name: "withdrawn not settable", role: tenant.RoleOwner, input: StatusInput{Fingerprint: "fp", Status: signal.StatusWithdrawn}, want: ErrInvalidStatus},
		{name: "unknown signal", role: tenant.RoleOwner, input: StatusInput{Fingerprint: "ghost", Status: signal.StatusNew}, readerErr: ErrSignalNotFound, want: ErrSignalNotFound},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			readers := newInsightReaders()
			readers.readerError = testCase.readerErr
			err := newService(readers).ChangeStatus(context.Background(), userActor(t, "t1", testCase.role), testCase.input)
			if !errors.Is(err, testCase.want) || (testCase.want == nil && err != nil) {
				t.Fatalf("error = %v, want %v", err, testCase.want)
			}
			if testCase.want == nil && readers.lastStatus != (StatusRequest{TenantID: "t1", Fingerprint: "fp", Status: signal.StatusDone}) {
				t.Fatalf("request = %+v", readers.lastStatus)
			}
		})
	}
}

var errReader = errors.New("query service failed")

func buildExportPage(count int, start time.Time) []SignalView {
	views := make([]SignalView, count)
	for index := range views {
		views[index] = SignalView{ID: "s" + strconv.Itoa(index), PublishedAt: start.Add(time.Duration(index) * time.Second)}
	}
	return views
}

func TestService_Export_PagesOldestFirst(t *testing.T) {
	readers := newInsightReaders()
	start := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	readers.pages = [][]SignalView{buildExportPage(page.MaximumLimit, start), buildExportPage(2, start.Add(time.Hour))}
	result, err := newService(readers).Export(context.Background(), userActor(t, "t1", tenant.RoleViewer), ExportInput{WatchID: "w1"})
	if err != nil || len(result.Signals) != page.MaximumLimit+2 || len(readers.searches) != 2 {
		t.Fatalf("signals = %d, searches = %d, error = %v", len(result.Signals), len(readers.searches), err)
	}
	first, second := readers.searches[0], readers.searches[1]
	if !first.IsAscending || first.Filters.Status != signal.StatusNew || first.Filters.WatchID != "w1" || !first.Cursor.IsZero() {
		t.Fatalf("first = %+v", first)
	}
	if second.Cursor.ID() != "s99" {
		t.Fatalf("second cursor = %v", second.Cursor.ID())
	}
	next, err := page.ParseCursor(result.NextCursor)
	if err != nil || next.ID() != "s1" || !next.PublishedAt().Equal(start.Add(time.Hour+time.Second)) {
		t.Fatalf("next = %+v, error = %v", next, err)
	}
}

func TestService_Export_StopsAtTheCap(t *testing.T) {
	readers := newInsightReaders()
	start := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for range MaximumExportSignals/page.MaximumLimit + 1 {
		readers.pages = append(readers.pages, buildExportPage(page.MaximumLimit, start))
	}
	result, err := newService(readers).Export(context.Background(), userActor(t, "t1", tenant.RoleViewer), ExportInput{WatchID: "w1"})
	if err != nil || len(result.Signals) != MaximumExportSignals {
		t.Fatalf("signals = %d, error = %v", len(result.Signals), err)
	}
}

func TestService_Export_Cases(t *testing.T) {
	since, _ := page.NewCursor(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), "s0")
	readers := newInsightReaders()
	readers.pages = [][]SignalView{{}}
	result, err := newService(readers).Export(context.Background(), userActor(t, "t1", tenant.RoleViewer), ExportInput{WatchID: "w1", Since: since.Encode()})
	if err != nil || result.NextCursor != since.Encode() || len(result.Signals) != 0 {
		t.Fatalf("result = %+v, error = %v", result, err)
	}
	readers.pages = [][]SignalView{{{ID: "s1"}}}
	if result, err := newService(readers).Export(context.Background(), userActor(t, "t1", tenant.RoleViewer), ExportInput{WatchID: "w1", Since: since.Encode()}); err != nil || result.NextCursor != since.Encode() {
		t.Fatalf("timeless last = %+v, error = %v", result, err)
	}
	cases := []struct {
		name  string
		input ExportInput
		setup func(*insightReaders)
		want  error
	}{
		{name: "missing watch id", input: ExportInput{}, want: ErrMissingWatch},
		{name: "bad cursor", input: ExportInput{WatchID: "w1", Since: "%%%"}, want: page.ErrInvalidCursor},
		{name: "unknown watch", input: ExportInput{WatchID: "w9"}, want: ErrWatchNotFound},
		{name: "search failure", input: ExportInput{WatchID: "w1"}, setup: func(readers *insightReaders) { readers.readerError = errReader }, want: errReader},
		{name: "unusable cursor", input: ExportInput{WatchID: "w1"}, setup: func(readers *insightReaders) {
			readers.pages = [][]SignalView{append(buildExportPage(page.MaximumLimit-1, since.PublishedAt()), SignalView{})}
		}, want: page.ErrInvalidCursor},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			readers := newInsightReaders()
			if testCase.setup != nil {
				testCase.setup(readers)
			}
			if _, err := newService(readers).Export(context.Background(), userActor(t, "t1", tenant.RoleViewer), testCase.input); !errors.Is(err, testCase.want) {
				t.Fatalf("error = %v, want %v", err, testCase.want)
			}
		})
	}
	if _, err := newService(newInsightReaders()).Export(context.Background(), keyActor(t, "alerts:read"), ExportInput{WatchID: "w1"}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("forbidden = %v", err)
	}
}
