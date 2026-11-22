package alert

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func validDeliveryInput() DeliveryInput {
	return DeliveryInput{ID: "d1", RuleID: "r1", TenantID: "t1", Fingerprint: "f1", Payload: []byte(`{"a":1}`), CreatedAt: createdAt}
}

func newDelivery(t *testing.T) Delivery {
	t.Helper()
	delivery, err := NewDelivery(validDeliveryInput())
	if err != nil {
		t.Fatal(err)
	}
	return delivery
}

func TestNewDelivery_Cases(t *testing.T) {
	cases := []struct {
		name   string
		change func(input *DeliveryInput)
		err    error
	}{
		{name: "valid", change: func(*DeliveryInput) {}},
		{name: "empty payload", change: func(input *DeliveryInput) { input.Payload = nil }, err: ErrInvalidDelivery},
		{name: "65537-byte payload", change: func(input *DeliveryInput) { input.Payload = make([]byte, 65537) }, err: ErrInvalidDelivery},
		{name: "empty fingerprint", change: func(input *DeliveryInput) { input.Fingerprint = "" }, err: ErrInvalidDelivery},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			input := validDeliveryInput()
			testCase.change(&input)
			if _, err := NewDelivery(input); !errors.Is(err, testCase.err) {
				t.Fatalf("error = %v, want %v", err, testCase.err)
			}
		})
	}
}

func TestNewDelivery_StartsPending(t *testing.T) {
	input := validDeliveryInput()
	delivery := newDelivery(t)
	if delivery.Status() != DeliveryPending || !delivery.NextAttemptAt().Equal(createdAt) || delivery.Attempts() != 0 {
		t.Fatalf("delivery = %+v", delivery)
	}
	if delivery.ID() != "d1" || delivery.RuleID() != "r1" || delivery.TenantID() != "t1" || delivery.Fingerprint() != "f1" {
		t.Fatalf("delivery = %+v", delivery)
	}
	input.Payload[0] = 'x'
	delivery.Payload()[1] = 'x'
	if !bytes.Equal(delivery.Payload(), []byte(`{"a":1}`)) {
		t.Fatalf("payload = %s", delivery.Payload())
	}
}

func TestRestoreDelivery_UnknownStatus(t *testing.T) {
	_, err := RestoreDelivery(DeliverySnapshot{ID: "d1", RuleID: "r1", TenantID: "t1", Fingerprint: "f1", Status: "lost", Payload: []byte("x")})
	if !errors.Is(err, ErrInvalidDelivery) {
		t.Fatalf("error = %v, want %v", err, ErrInvalidDelivery)
	}
}

func TestDelivery_RecordFailure_Schedule(t *testing.T) {
	delivery := newDelivery(t)
	delays := []time.Duration{10 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute, 30 * time.Minute, time.Hour, 3 * time.Hour}
	for attempt, delay := range delays {
		at := createdAt.Add(time.Duration(attempt) * time.Hour)
		if err := delivery.RecordFailure("timeout", at, 8); err != nil {
			t.Fatal(err)
		}
		if delivery.Status() != DeliveryPending || !delivery.NextAttemptAt().Equal(at.Add(delay)) || delivery.Attempts() != attempt+1 {
			t.Fatalf("attempt %d: delivery = %+v", attempt+1, delivery)
		}
	}
	if err := delivery.RecordFailure("timeout", changedAt, 8); err != nil || delivery.Status() != DeliveryDead {
		t.Fatalf("delivery = %+v, error = %v", delivery, err)
	}
	if !delivery.LastAttemptAt().Equal(changedAt) || delivery.LastError() != "timeout" {
		t.Fatalf("delivery = %+v", delivery)
	}
}

func TestDelivery_RecordFailure_MaximumAttempts(t *testing.T) {
	delivery := newDelivery(t)
	_ = delivery.RecordFailure("timeout", changedAt, 2)
	if delivery.Status() != DeliveryPending {
		t.Fatalf("status = %s after the first failure", delivery.Status())
	}
	_ = delivery.RecordFailure("timeout", changedAt, 2)
	if delivery.Status() != DeliveryDead {
		t.Fatalf("status = %s after the second failure", delivery.Status())
	}
	if err := delivery.RecordFailure("timeout", changedAt, 2); !errors.Is(err, ErrDeliveryFinished) {
		t.Fatalf("error = %v, want %v", err, ErrDeliveryFinished)
	}
}

func TestDelivery_RecordFailure_TruncatesError(t *testing.T) {
	delivery := newDelivery(t)
	_ = delivery.RecordFailure(strings.Repeat("a", 511)+"é", changedAt, 8)
	if len(delivery.LastError()) != 511 || !utf8.ValidString(delivery.LastError()) {
		t.Fatalf("last error has %d bytes", len(delivery.LastError()))
	}
}

func TestDelivery_RecordSuccess_Cases(t *testing.T) {
	delivery := newDelivery(t)
	if err := delivery.RecordSuccess(changedAt); err != nil || delivery.Status() != DeliverySucceeded || delivery.Attempts() != 1 {
		t.Fatalf("delivery = %+v, error = %v", delivery, err)
	}
	if err := delivery.RecordSuccess(changedAt); !errors.Is(err, ErrDeliveryFinished) {
		t.Fatalf("error = %v, want %v", err, ErrDeliveryFinished)
	}
}

func TestDelivery_RecordSuccess_AfterDead(t *testing.T) {
	delivery := newDelivery(t)
	_ = delivery.RecordFailure("timeout", changedAt, 1)
	if err := delivery.RecordSuccess(changedAt); !errors.Is(err, ErrDeliveryFinished) {
		t.Fatalf("error = %v, want %v", err, ErrDeliveryFinished)
	}
}

func TestDelivery_ScheduleAttempt_Cases(t *testing.T) {
	sending, err := RestoreDelivery(DeliverySnapshot{
		ID: "d1", RuleID: "r1", TenantID: "t1", Fingerprint: "f1", Status: DeliverySending, Payload: []byte("x"), Attempts: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sending.ScheduleAttempt(changedAt); err != nil || sending.Status() != DeliveryPending ||
		!sending.NextAttemptAt().Equal(changedAt) || sending.Attempts() != 2 {
		t.Fatalf("delivery = %+v, error = %v", sending, err)
	}
	dead := newDelivery(t)
	_ = dead.RecordFailure("timeout", changedAt, 1)
	if err := dead.ScheduleAttempt(changedAt); !errors.Is(err, ErrDeliveryFinished) {
		t.Fatalf("error = %v, want %v", err, ErrDeliveryFinished)
	}
}

func TestHasOnlyDeadDeliveries_Cases(t *testing.T) {
	deadStatuses := func(count int) []string { return slices.Repeat([]string{DeliveryDead}, count) }
	cases := []struct {
		name     string
		statuses []string
		want     bool
	}{
		{name: "49 dead", statuses: deadStatuses(49), want: false},
		{name: "50 dead", statuses: deadStatuses(50), want: true},
		{name: "49 dead and 1 succeeded", statuses: append(deadStatuses(49), DeliverySucceeded), want: false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := HasOnlyDeadDeliveries(testCase.statuses); got != testCase.want {
				t.Fatalf("HasOnlyDeadDeliveries = %v, want %v", got, testCase.want)
			}
		})
	}
}
