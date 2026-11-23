package idempotency

import "time"

type Record struct {
	Scope       string
	Fingerprint string
	Snapshot    []byte
	CompletedAt time.Time
}

type ExecuteInput struct {
	TenantID    string
	Scope       string
	Key         string
	Fingerprint string
}

type Outcome struct {
	Snapshot []byte
	IsReplay bool
}
