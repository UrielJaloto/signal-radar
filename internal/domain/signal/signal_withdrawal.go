package signal

import (
	"errors"
	"time"
)

const (
	KindPublished = "published"
	KindWithdrawn = "withdrawn"
)

var ErrMissingWithdrawnAt = errors.New("missing signal withdrawn at")

type Withdrawal struct {
	source      string
	externalID  string
	fingerprint string
	withdrawnAt time.Time
}

func NewWithdrawal(source, externalID string, withdrawnAt time.Time) (Withdrawal, error) {
	if err := ValidateSource(source); err != nil {
		return Withdrawal{}, err
	}
	if externalID == "" || len(externalID) > maximumExternalIDBytes {
		return Withdrawal{}, ErrInvalidExternalID
	}
	if withdrawnAt.IsZero() {
		return Withdrawal{}, ErrMissingWithdrawnAt
	}
	return Withdrawal{
		source: source, externalID: externalID, fingerprint: CalculateFingerprint(source, externalID), withdrawnAt: withdrawnAt,
	}, nil
}

func (w Withdrawal) Source() string {
	return w.source
}

func (w Withdrawal) ExternalID() string {
	return w.externalID
}

func (w Withdrawal) Fingerprint() string {
	return w.fingerprint
}

func (w Withdrawal) WithdrawnAt() time.Time {
	return w.withdrawnAt
}
