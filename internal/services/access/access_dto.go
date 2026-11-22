package access

import (
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
)

type IssueKeyInput struct {
	Name   string
	Scopes []string
}

type IssuedKey struct {
	Key   KeyOutput
	Token string
}

type KeyOutput struct {
	ID         string
	Name       string
	Scopes     []string
	CreatedAt  time.Time
	LastUsedAt time.Time
	RevokedAt  time.Time
}

type KeyPage struct {
	Keys       []KeyOutput
	NextCursor string
}

type KeyPrincipal struct {
	KeyID    string
	TenantID string
	Scopes   []string
}

type KeyUseInput struct {
	TenantID string
	KeyID    string
}

type PageInput struct {
	Cursor string
	Limit  int
}

type AuditOutput struct {
	ID            string
	ActorID       string
	Action        string
	ResourceID    string
	RequestID     string
	ClientAddress string
	OccurredAt    time.Time
}

type AuditPage struct {
	Entries    []AuditOutput
	NextCursor string
}

func toKeyOutput(key apikey.APIKey) KeyOutput {
	return KeyOutput{
		ID: key.ID(), Name: key.Name(), Scopes: key.Scopes(), CreatedAt: key.CreatedAt(),
		LastUsedAt: key.LastUsedAt(), RevokedAt: key.RevokedAt(),
	}
}

func toKeyPage(keys []apikey.APIKey, next page.Cursor) KeyPage {
	outputs := make([]KeyOutput, 0, len(keys))
	for _, key := range keys {
		outputs = append(outputs, toKeyOutput(key))
	}
	return KeyPage{Keys: outputs, NextCursor: page.EncodeNext(next)}
}

func toAuditOutput(entry audit.Entry) AuditOutput {
	return AuditOutput{
		ID: entry.ID(), ActorID: entry.ActorID(), Action: entry.Action(), ResourceID: entry.ResourceID(),
		RequestID: entry.RequestID(), ClientAddress: formatAddress(entry), OccurredAt: entry.OccurredAt(),
	}
}

func formatAddress(entry audit.Entry) string {
	if !entry.ClientAddress().IsValid() {
		return ""
	}
	return entry.ClientAddress().String()
}

func toAuditPage(entries []audit.Entry, next page.Cursor) AuditPage {
	outputs := make([]AuditOutput, 0, len(entries))
	for _, entry := range entries {
		outputs = append(outputs, toAuditOutput(entry))
	}
	return AuditPage{Entries: outputs, NextCursor: page.EncodeNext(next)}
}
