package deliverylog

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
)

var (
	now      = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	errStore = errors.New("store failed")
)

type deliveryFakes struct {
	listed    []DeliveryView
	listError error
	lastQuery DeliveryQuery
	runTenant string
	isInRun   bool
	listInRun bool
}

func (d *deliveryFakes) ListDeliveries(_ context.Context, query DeliveryQuery) ([]DeliveryView, error) {
	d.lastQuery, d.listInRun = query, d.isInRun
	return d.listed, d.listError
}

func (d *deliveryFakes) Run(ctx context.Context, tenantID string, work func(context.Context) error) error {
	d.runTenant, d.isInRun = tenantID, true
	defer func() { d.isInRun = false }()
	return work(ctx)
}

func TestService_ListDeliveries_Cases(t *testing.T) {
	views := []DeliveryView{{ID: "d1", CreatedAt: now}, {ID: "d2", CreatedAt: now.Add(-time.Minute)}}
	expected, _ := page.NewCursor(views[1].CreatedAt, views[1].ID)
	cases := []struct {
		name      string
		input     ListInput
		listed    []DeliveryView
		listError error
		cursor    string
		err       error
	}{
		{name: "full page", input: ListInput{TenantID: "t1", RuleID: "r1", Limit: 2}, listed: views, cursor: expected.Encode()},
		{name: "partial", input: ListInput{TenantID: "t1", RuleID: "r1", Limit: 3}, listed: views},
		{name: "missing tenant", input: ListInput{RuleID: "r1"}, err: ErrMissingTenant},
		{name: "missing rule", input: ListInput{TenantID: "t1"}, err: ErrMissingRule},
		{name: "bad cursor", input: ListInput{TenantID: "t1", RuleID: "r1", Cursor: "%%%"}, err: page.ErrInvalidCursor},
		{name: "lister error", input: ListInput{TenantID: "t1", RuleID: "r1"}, listError: errStore, err: errStore},
		{name: "last item without id", input: ListInput{TenantID: "t1", RuleID: "r1", Limit: 1}, listed: []DeliveryView{{CreatedAt: now}}, err: page.ErrInvalidCursor},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := &deliveryFakes{listed: testCase.listed, listError: testCase.listError}
			listed, err := NewService(fakes, fakes).ListDeliveries(context.Background(), testCase.input)
			if !errors.Is(err, testCase.err) || listed.NextCursor != testCase.cursor {
				t.Fatalf("page = %+v, error = %v", listed, err)
			}
			if err == nil && (!fakes.listInRun || fakes.runTenant != "t1" || fakes.lastQuery.TenantID != "t1" || fakes.lastQuery.RuleID != "r1") {
				t.Fatalf("in run = %v, tenant = %s, query = %+v", fakes.listInRun, fakes.runTenant, fakes.lastQuery)
			}
		})
	}
}

func TestService_ListDeliveries_Canceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fakes := &deliveryFakes{}
	if _, err := NewService(fakes, fakes).ListDeliveries(ctx, ListInput{TenantID: "t1", RuleID: "r1"}); !errors.Is(err, context.Canceled) || fakes.runTenant != "" {
		t.Fatalf("error = %v", err)
	}
}
