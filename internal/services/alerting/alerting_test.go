package alerting

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/signal"
)

var (
	now           = time.Date(2026, 1, 2, 14, 30, 0, 0, time.UTC)
	errStore      = errors.New("store failed")
	signingSecret = strings.Repeat("aZ0-_", 8) + "abc"
)

type unavailableError struct{}

func (unavailableError) Error() string     { return "database unavailable" }
func (unavailableError) Unavailable() bool { return true }

type alertingFakes struct {
	rules         map[RuleKey]alert.Rule
	created       []alert.Delivery
	createError   error
	claimed       []DueDelivery
	claimRequest  ClaimRequest
	claimError    error
	saved         []alert.Delivery
	saveErrors    map[string]error
	sendError     error
	sendDeadlines []time.Time
	saveDeadlines []time.Time
	sent          []WebhookRequest
	statuses      map[string][]string
	statusError   error
	failures      []RuleFailure
	publishError  error
	idSequence    int
	blankIDs      bool
}

func newAlertingFakes() *alertingFakes {
	return &alertingFakes{rules: map[RuleKey]alert.Rule{}, saveErrors: map[string]error{}, statuses: map[string][]string{}}
}

func (a *alertingFakes) CreateDeliveries(_ context.Context, deliveries []alert.Delivery) (int, error) {
	if a.createError != nil {
		return 0, a.createError
	}
	a.created = append(a.created, deliveries...)
	return len(deliveries), nil
}

func (a *alertingFakes) ClaimDueDeliveries(_ context.Context, request ClaimRequest) ([]DueDelivery, error) {
	a.claimRequest = request
	return a.claimed, a.claimError
}

func (a *alertingFakes) SaveDelivery(ctx context.Context, delivery alert.Delivery) error {
	deadline, _ := ctx.Deadline()
	a.saveDeadlines = append(a.saveDeadlines, deadline)
	if err := a.saveErrors[delivery.ID()]; err != nil {
		return err
	}
	a.saved = append(a.saved, delivery)
	return nil
}

func (a *alertingFakes) ListRecentStatuses(_ context.Context, ruleID string, _ int) ([]string, error) {
	return a.statuses[ruleID], a.statusError
}

func (a *alertingFakes) SendWebhook(ctx context.Context, request WebhookRequest) error {
	deadline, _ := ctx.Deadline()
	a.sendDeadlines = append(a.sendDeadlines, deadline)
	a.sent = append(a.sent, request)
	return a.sendError
}

func (a *alertingFakes) PublishRuleFailure(_ context.Context, failure RuleFailure) error {
	if a.publishError != nil {
		return a.publishError
	}
	a.failures = append(a.failures, failure)
	return nil
}

func (a *alertingFakes) ApplyRules(upserts []alert.Rule, removals []RuleKey) {
	for _, rule := range upserts {
		a.rules[RuleKey{TenantID: rule.TenantID(), RuleID: rule.ID()}] = rule
	}
	for _, removal := range removals {
		delete(a.rules, removal)
	}
}

func (a *alertingFakes) ListRules(tenantID, watchID string) []alert.Rule {
	listed := []alert.Rule{}
	for _, rule := range a.rules {
		if rule.TenantID() == tenantID && rule.WatchID() == watchID {
			listed = append(listed, rule)
		}
	}
	return listed
}

func (a *alertingFakes) FindRule(key RuleKey) (alert.Rule, bool) {
	rule, isFound := a.rules[key]
	return rule, isFound
}

func (a *alertingFakes) RemoveRule(key RuleKey) {
	delete(a.rules, key)
}

func (a *alertingFakes) ListEnabledRules() []alert.Rule {
	listed := []alert.Rule{}
	for _, rule := range a.rules {
		if rule.IsEnabled() {
			listed = append(listed, rule)
		}
	}
	return listed
}

func (a *alertingFakes) GenerateID() string {
	if a.blankIDs {
		return ""
	}
	a.idSequence++
	return "d" + strconv.Itoa(a.idSequence)
}

func (a *alertingFakes) Now() time.Time { return now }

func newService(fakes *alertingFakes) *Service {
	return NewService(
		Dependencies{Deliveries: fakes, Sender: fakes, Failures: fakes, Rules: fakes, Stamper: fakes},
		AlertingSettings{MaximumAttempts: 8, WebhookTimeout: 10 * time.Second},
	)
}

func ruleChange(ruleID, tenantID, kind string) RuleChange {
	return RuleChange{
		TenantID: tenantID, RuleID: ruleID, WatchID: "w1", Kind: kind, Destination: "https://hooks.example.com/" + ruleID,
		IsEnabled: true, Secret: signingSecret, ChangedAt: now,
	}
}

func enrichedRecord(isJobPosting bool) EnrichedSignal {
	return EnrichedSignal{
		TenantID: "t1", WatchIDs: []string{"w1", "w9"},
		Signal: RawSignal{Fingerprint: "f1", URL: "https://bsky.app/p/1"},
		Classification: Classification{
			Topics: []string{"go"}, Sentiment: signal.SentimentPositive, IsJobPosting: isJobPosting, Summary: "Go job.", Language: "en",
		},
	}
}

func claimedDelivery(t *testing.T, id, ruleID, status string) DueDelivery {
	t.Helper()
	delivery, err := alert.RestoreDelivery(alert.DeliverySnapshot{
		ID: id, RuleID: ruleID, TenantID: "t1", Fingerprint: "f1", Status: status, Payload: []byte(`{}`), NextAttemptAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return DueDelivery{Delivery: delivery}
}

func TestService_EvaluateBatch_Filters(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	jobOnly := ruleChange("r2", "t1", alert.KindMatch)
	jobOnly.Filters.IsJobPostingOnly = true
	disabled := ruleChange("r4", "t1", alert.KindMatch)
	disabled.IsEnabled = false
	service.ApplyRuleChanges([]RuleChange{
		ruleChange("r1", "t1", alert.KindMatch), jobOnly, ruleChange("r3", "t2", alert.KindMatch), disabled, ruleChange("r5", "t1", alert.KindSpike),
	})
	created, err := service.EvaluateBatch(context.Background(), []EnrichedSignal{enrichedRecord(true)})
	if err != nil || created != 2 {
		t.Fatalf("created = %d, error = %v", created, err)
	}
	if !strings.Contains(string(fakes.created[0].Payload()), `"summary":"Go job."`) || fakes.created[0].Fingerprint() != "f1" {
		t.Fatalf("payload = %s", fakes.created[0].Payload())
	}
	if created, _ := service.EvaluateBatch(context.Background(), []EnrichedSignal{enrichedRecord(false)}); created != 1 {
		t.Fatalf("created for a non-job = %d", created)
	}
}

func TestService_EvaluateBatch_SkipsInvalidClassification(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
	record := enrichedRecord(true)
	record.Classification.Sentiment = "angry"
	if created, err := service.EvaluateBatch(context.Background(), []EnrichedSignal{record}); err != nil || created != 0 {
		t.Fatalf("created = %d, error = %v", created, err)
	}
}

func TestService_EvaluateBatch_RepositoryFailure(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
	fakes.createError = errStore
	if _, err := service.EvaluateBatch(context.Background(), []EnrichedSignal{enrichedRecord(true)}); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_EvaluateBatch_DependencyOutage(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
	fakes.createError = unavailableError{}
	_, err := service.EvaluateBatch(context.Background(), []EnrichedSignal{enrichedRecord(true)})
	var unavailable interface{ Unavailable() bool }
	if !errors.As(err, &unavailable) {
		t.Fatalf("error = %v, want an unavailable error", err)
	}
}

func TestService_EvaluateSpikes_Cases(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindSpike), ruleChange("r2", "t1", alert.KindMatch)})
	spike := Spike{TenantID: "t1", WatchID: "w1", Hour: now.Truncate(time.Hour), RecentCount: 42, BaselineAverage: 9.5}
	if created, err := service.EvaluateSpikes(context.Background(), []Spike{spike}); err != nil || created != 1 {
		t.Fatalf("created = %d, error = %v", created, err)
	}
	_, _ = service.EvaluateSpikes(context.Background(), []Spike{spike})
	if len(fakes.created) != 2 || fakes.created[0].Fingerprint() != "spike:w1:2026010214" || fakes.created[1].Fingerprint() != fakes.created[0].Fingerprint() {
		t.Fatalf("fingerprints = %s, %s", fakes.created[0].Fingerprint(), fakes.created[1].Fingerprint())
	}
	if created, err := service.EvaluateSpikes(context.Background(), []Spike{{TenantID: "t2", WatchID: "w1"}}); err != nil || created != 0 {
		t.Fatalf("created = %d, error = %v", created, err)
	}
}

func TestService_Evaluate_InvalidDelivery(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch), ruleChange("r2", "t1", alert.KindSpike)})
	fakes.blankIDs = true
	if _, err := service.EvaluateBatch(context.Background(), []EnrichedSignal{enrichedRecord(true)}); !errors.Is(err, alert.ErrInvalidDelivery) {
		t.Fatalf("error = %v, want %v", err, alert.ErrInvalidDelivery)
	}
	if _, err := service.EvaluateSpikes(context.Background(), []Spike{{TenantID: "t1", WatchID: "w1"}}); !errors.Is(err, alert.ErrInvalidDelivery) {
		t.Fatalf("error = %v, want %v", err, alert.ErrInvalidDelivery)
	}
	rule, _ := fakes.FindRule(RuleKey{TenantID: "t1", RuleID: "r1"})
	if _, err := service.newDelivery(rule, "f1", make(chan int)); err == nil {
		t.Fatal("unencodable payload accepted")
	}
}

func TestService_DeliverDue_Success(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
	fakes.claimed = []DueDelivery{claimedDelivery(t, "d1", "r1", alert.DeliverySending)}
	if processed, err := service.DeliverDue(context.Background(), 10); err != nil || processed != 1 {
		t.Fatalf("processed = %d, error = %v", processed, err)
	}
	if fakes.saved[0].Status() != alert.DeliverySucceeded || fakes.sent[0].Secret != signingSecret || fakes.sent[0].Destination != "https://hooks.example.com/r1" {
		t.Fatalf("saved = %+v, sent = %+v", fakes.saved[0], fakes.sent[0])
	}
}

func TestService_DeliverDue_Failure_Schedules(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
	fakes.claimed = []DueDelivery{claimedDelivery(t, "d1", "r1", alert.DeliverySending)}
	fakes.sendError = errStore
	if _, err := service.DeliverDue(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	saved := fakes.saved[0]
	if saved.Attempts() != 1 || !saved.NextAttemptAt().Equal(now.Add(10*time.Second)) || saved.Status() != alert.DeliveryPending {
		t.Fatalf("saved = %+v", saved)
	}
}

func TestService_DeliverDue_HostBusy(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
	fakes.claimed = []DueDelivery{claimedDelivery(t, "d1", "r1", alert.DeliverySending)}
	fakes.sendError = ErrHostBusy
	_, _ = service.DeliverDue(context.Background(), 10)
	saved := fakes.saved[0]
	if saved.Attempts() != 0 || !saved.NextAttemptAt().Equal(now) || saved.Status() != alert.DeliveryPending {
		t.Fatalf("saved = %+v", saved)
	}
	if !fakes.saveDeadlines[0].IsZero() {
		t.Fatalf("outcome saved under the send deadline %v", fakes.saveDeadlines[0])
	}
}

func TestService_DeliverDue_Lease(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
	fakes.claimed = []DueDelivery{claimedDelivery(t, "d1", "r1", alert.DeliverySending), claimedDelivery(t, "d2", "r1", alert.DeliverySending)}
	_, _ = service.DeliverDue(context.Background(), 10)
	if fakes.claimRequest.Lease != 200*time.Second || fakes.claimRequest.Limit != 10 || !fakes.claimRequest.Now.Equal(now) {
		t.Fatalf("claim = %+v", fakes.claimRequest)
	}
	for _, deadline := range fakes.sendDeadlines {
		if !deadline.Equal(now.Add(200 * time.Second)) {
			t.Fatalf("deadline = %v", deadline)
		}
	}
}

func TestService_DeliverDue_SaveFailure(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
	fakes.claimed = []DueDelivery{claimedDelivery(t, "d1", "r1", alert.DeliverySending), claimedDelivery(t, "d2", "r1", alert.DeliverySending)}
	fakes.saveErrors["d1"] = errStore
	processed, err := service.DeliverDue(context.Background(), 10)
	if !errors.Is(err, errStore) || processed != 2 || len(fakes.saved) != 1 || fakes.saved[0].ID() != "d2" {
		t.Fatalf("processed = %d, saved = %d, error = %v", processed, len(fakes.saved), err)
	}
}

func TestService_DeliverDue_EdgeCases(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
	fakes.claimed = []DueDelivery{claimedDelivery(t, "d1", "removed", alert.DeliverySending), claimedDelivery(t, "d2", "r1", alert.DeliverySucceeded)}
	_, err := service.DeliverDue(context.Background(), 10)
	if !errors.Is(err, alert.ErrDeliveryFinished) || len(fakes.saved) != 1 || fakes.saved[0].Status() != alert.DeliveryDead || len(fakes.sent) != 1 {
		t.Fatalf("saved = %+v, error = %v", fakes.saved, err)
	}
	fakes.claimError = errStore
	if _, err := service.DeliverDue(context.Background(), 10); !errors.Is(err, errStore) {
		t.Fatalf("error = %v, want %v", err, errStore)
	}
}

func TestService_ReportFailingRules_Cases(t *testing.T) {
	dead := make([]string, 50)
	for index := range dead {
		dead[index] = alert.DeliveryDead
	}
	mixed := append([]string{alert.DeliverySucceeded}, dead[1:]...)
	cases := []struct {
		name         string
		statuses     []string
		publishError error
		statusError  error
		reported     int
		isKept       bool
		err          error
	}{
		{name: "50 dead", statuses: dead, reported: 1},
		{name: "49 dead and 1 succeeded", statuses: mixed, isKept: true},
		{name: "publish fails", statuses: dead, publishError: errStore, isKept: true, err: errStore},
		{name: "status read fails", statusError: errStore, isKept: true, err: errStore},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := newAlertingFakes()
			service := newService(fakes)
			service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
			fakes.statuses["r1"], fakes.publishError, fakes.statusError = testCase.statuses, testCase.publishError, testCase.statusError
			reported, err := service.ReportFailingRules(context.Background())
			_, isKept := fakes.FindRule(RuleKey{TenantID: "t1", RuleID: "r1"})
			if !errors.Is(err, testCase.err) || reported != testCase.reported || isKept != testCase.isKept {
				t.Fatalf("reported = %d, kept = %v, error = %v", reported, isKept, err)
			}
			if reported == 1 && fakes.failures[0] != (RuleFailure{TenantID: "t1", RuleID: "r1"}) {
				t.Fatalf("failures = %+v", fakes.failures)
			}
		})
	}
}

func TestService_ApplyRuleChanges_Cases(t *testing.T) {
	fakes := newAlertingFakes()
	service := newService(fakes)
	invalid := ruleChange("r3", "t1", "sms")
	if skipped := service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch), ruleChange("r2", "t1", alert.KindMatch), invalid}); skipped != 1 || len(fakes.rules) != 2 {
		t.Fatalf("skipped = %d, rules = %d", skipped, len(fakes.rules))
	}
	deleted := ruleChange("r1", "t1", alert.KindMatch)
	deleted.IsDeleted = true
	service.ApplyRuleChanges([]RuleChange{deleted})
	service.ApplyRuleChanges([]RuleChange{ruleChange("r2", "t1", alert.KindMatch)})
	service.ApplyRuleChanges([]RuleChange{ruleChange("r2", "t1", alert.KindMatch)})
	if len(fakes.rules) != 1 {
		t.Fatalf("rules = %d", len(fakes.rules))
	}
}

func TestService_Methods_PropagateCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fakes := newAlertingFakes()
	service := newService(fakes)
	service.ApplyRuleChanges([]RuleChange{ruleChange("r1", "t1", alert.KindMatch)})
	calls := []func() error{
		func() error { _, err := service.EvaluateBatch(ctx, nil); return err },
		func() error { _, err := service.EvaluateSpikes(ctx, nil); return err },
		func() error { _, err := service.DeliverDue(ctx, 10); return err },
		func() error { _, err := service.ReportFailingRules(ctx); return err },
	}
	for index, call := range calls {
		if err := call(); !errors.Is(err, context.Canceled) {
			t.Errorf("call %d error = %v, want %v", index, err, context.Canceled)
		}
	}
}

func TestService_ApplyRuleChanges_WithSeveralChangesOfOneRuleInABatch_KeepsTheLatest(t *testing.T) {
	deleted := ruleChange("r1", "t1", alert.KindMatch)
	deleted.IsDeleted = true
	cases := []struct {
		name    string
		changes []RuleChange
		want    int
	}{
		{name: "created then deleted", changes: []RuleChange{ruleChange("r1", "t1", alert.KindMatch), deleted}, want: 0},
		{name: "deleted then created", changes: []RuleChange{deleted, ruleChange("r1", "t1", alert.KindMatch)}, want: 1},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fakes := newAlertingFakes()
			newService(fakes).ApplyRuleChanges(testCase.changes)
			if len(fakes.rules) != testCase.want {
				t.Fatalf("rules = %d, want %d", len(fakes.rules), testCase.want)
			}
		})
	}
}
