package alert

import (
	"errors"
	"slices"
	"strings"
	"time"
)

const (
	DeliveryPending   = "pending"
	DeliverySending   = "sending"
	DeliverySucceeded = "succeeded"
	DeliveryDead      = "dead"
)

const (
	maximumPayloadBytes     = 65536
	maximumErrorBytes       = 512
	deadDeliveriesToDisable = 50
)

var (
	ErrInvalidDelivery  = errors.New("invalid alert delivery")
	ErrDeliveryFinished = errors.New("alert delivery finished")
)

var retryDelays = [...]time.Duration{
	10 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute, 30 * time.Minute, time.Hour, 3 * time.Hour,
}

var knownStatuses = []string{DeliveryPending, DeliverySending, DeliverySucceeded, DeliveryDead}

type Delivery struct {
	id            string
	ruleID        string
	tenantID      string
	fingerprint   string
	status        string
	payload       []byte
	attempts      int
	nextAttemptAt time.Time
	lastAttemptAt time.Time
	lastError     string
}

type DeliveryInput struct {
	ID          string
	RuleID      string
	TenantID    string
	Fingerprint string
	Payload     []byte
	CreatedAt   time.Time
}

type DeliverySnapshot struct {
	ID            string
	RuleID        string
	TenantID      string
	Fingerprint   string
	Status        string
	Payload       []byte
	Attempts      int
	NextAttemptAt time.Time
	LastAttemptAt time.Time
	LastError     string
}

func NewDelivery(input DeliveryInput) (Delivery, error) {
	return RestoreDelivery(DeliverySnapshot{
		ID: input.ID, RuleID: input.RuleID, TenantID: input.TenantID, Fingerprint: input.Fingerprint,
		Status: DeliveryPending, Payload: input.Payload, NextAttemptAt: input.CreatedAt,
	})
}

func RestoreDelivery(snapshot DeliverySnapshot) (Delivery, error) {
	if !isDeliverySnapshotValid(snapshot) {
		return Delivery{}, ErrInvalidDelivery
	}
	return Delivery{
		id: snapshot.ID, ruleID: snapshot.RuleID, tenantID: snapshot.TenantID, fingerprint: snapshot.Fingerprint,
		status: snapshot.Status, payload: slices.Clone(snapshot.Payload), attempts: snapshot.Attempts,
		nextAttemptAt: snapshot.NextAttemptAt, lastAttemptAt: snapshot.LastAttemptAt, lastError: snapshot.LastError,
	}, nil
}

func isDeliverySnapshotValid(snapshot DeliverySnapshot) bool {
	hasIdentity := !slices.Contains([]string{snapshot.ID, snapshot.RuleID, snapshot.TenantID, snapshot.Fingerprint}, "")
	hasPayload := len(snapshot.Payload) >= 1 && len(snapshot.Payload) <= maximumPayloadBytes
	return hasIdentity && hasPayload && slices.Contains(knownStatuses, snapshot.Status) && snapshot.Attempts >= 0
}

func (d *Delivery) RecordSuccess(at time.Time) error {
	if d.isFinished() {
		return ErrDeliveryFinished
	}
	d.attempts++
	d.status = DeliverySucceeded
	d.lastAttemptAt = at
	return nil
}

func (d *Delivery) ScheduleAttempt(at time.Time) error {
	if d.isFinished() {
		return ErrDeliveryFinished
	}
	d.status = DeliveryPending
	d.nextAttemptAt = at
	return nil
}

func (d *Delivery) RecordFailure(reason string, at time.Time, maximumAttempts int) error {
	if d.isFinished() {
		return ErrDeliveryFinished
	}
	d.attempts++
	d.lastAttemptAt = at
	d.lastError = truncateError(reason)
	if d.attempts >= maximumAttempts || d.attempts > len(retryDelays) {
		d.status = DeliveryDead
		return nil
	}
	d.status = DeliveryPending
	d.nextAttemptAt = at.Add(retryDelays[d.attempts-1])
	return nil
}

func (d Delivery) isFinished() bool {
	return d.status == DeliverySucceeded || d.status == DeliveryDead
}

func truncateError(reason string) string {
	if len(reason) <= maximumErrorBytes {
		return reason
	}
	return strings.ToValidUTF8(reason[:maximumErrorBytes], "")
}

func HasOnlyDeadDeliveries(lastStatuses []string) bool {
	if len(lastStatuses) < deadDeliveriesToDisable {
		return false
	}
	for _, status := range lastStatuses {
		if status != DeliveryDead {
			return false
		}
	}
	return true
}

func (d Delivery) ID() string {
	return d.id
}

func (d Delivery) RuleID() string {
	return d.ruleID
}

func (d Delivery) TenantID() string {
	return d.tenantID
}

func (d Delivery) Fingerprint() string {
	return d.fingerprint
}

func (d Delivery) Status() string {
	return d.status
}

func (d Delivery) Payload() []byte {
	return slices.Clone(d.payload)
}

func (d Delivery) Attempts() int {
	return d.attempts
}

func (d Delivery) NextAttemptAt() time.Time {
	return d.nextAttemptAt
}

func (d Delivery) LastAttemptAt() time.Time {
	return d.lastAttemptAt
}

func (d Delivery) LastError() string {
	return d.lastError
}
