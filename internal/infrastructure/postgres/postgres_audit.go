package postgres

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
)

const (
	auditColumns         = "id, tenant_id, actor_id, action, resource_id, request_id, host(client_address), occurred_at"
	recordEntryStatement = "INSERT INTO catalog.audit_entry (id, tenant_id, actor_id, action, resource_id, request_id, client_address, occurred_at) VALUES ($1, $2, $3, $4, $5, $6, $7::inet, $8)"
	listEntriesStatement = "SELECT " + auditColumns + " FROM catalog.audit_entry WHERE tenant_id = $1 AND ($2::timestamptz IS NULL OR (occurred_at, id) < ($2, $3::uuid)) ORDER BY occurred_at DESC, id DESC LIMIT $4"
)

type AuditRepository struct {
	database *Database
}

type auditRecord struct {
	ID            string    `json:"id"`
	TenantID      string    `json:"tenant_id"`
	ActorID       string    `json:"actor_id"`
	Action        string    `json:"action"`
	ResourceID    string    `json:"resource_id"`
	RequestID     string    `json:"request_id"`
	ClientAddress *string   `json:"client_address"`
	OccurredAt    time.Time `json:"occurred_at"`
}

func NewAuditRepository(database *Database) AuditRepository {
	return AuditRepository{database: database}
}

func (r AuditRepository) RecordEntry(ctx context.Context, entry audit.Entry) error {
	record := buildAuditRecord(entry)
	_, err := selectQuerier(ctx, r.database).Exec(ctx, recordEntryStatement, record.ID, record.TenantID,
		record.ActorID, record.Action, record.ResourceID, record.RequestID, record.ClientAddress, record.OccurredAt)
	return wrapError("recording audit entry", err)
}

func (r AuditRepository) ListEntries(ctx context.Context, tenantID string, cursor page.Cursor, limit page.Limit) ([]audit.Entry, page.Cursor, error) {
	query := pageQuery{statement: listEntriesStatement, tenantID: tenantID, cursor: cursor, limit: limit}
	return listPage(ctx, r.database, query, scanEntry)
}

func scanEntry(row pgx.CollectableRow) (audit.Entry, page.Cursor, error) {
	var input audit.EntryInput
	var clientAddress *string
	if err := row.Scan(&input.ID, &input.TenantID, &input.ActorID, &input.Action, &input.ResourceID,
		&input.RequestID, &clientAddress, &input.OccurredAt); err != nil {
		return audit.Entry{}, page.Cursor{}, err
	}
	address, addressErr := parseOptionalAddress(clientAddress)
	input.ClientAddress, input.OccurredAt = address, input.OccurredAt.UTC()
	entry, err := audit.NewEntry(input)
	cursor, cursorErr := page.NewCursor(input.OccurredAt, input.ID)
	return entry, cursor, errors.Join(addressErr, err, cursorErr)
}

func parseOptionalAddress(text *string) (netip.Addr, error) {
	if text == nil {
		return netip.Addr{}, nil
	}
	return netip.ParseAddr(*text)
}

func buildAuditRecord(entry audit.Entry) auditRecord {
	var clientAddress *string
	if entry.ClientAddress().IsValid() {
		clientAddress = toNullableText(entry.ClientAddress().String())
	}
	return auditRecord{
		ID: entry.ID(), TenantID: entry.TenantID(), ActorID: entry.ActorID(), Action: entry.Action(),
		ResourceID: entry.ResourceID(), RequestID: entry.RequestID(), ClientAddress: clientAddress, OccurredAt: entry.OccurredAt(),
	}
}
