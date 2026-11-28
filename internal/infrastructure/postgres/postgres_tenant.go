package postgres

import (
	"context"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

const createTenantStatement = "SELECT catalog.create_tenant_with_owner($1, $2, $3)"

type TenantRepository struct {
	database *Database
}

type tenantRecord struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

func NewTenantRepository(database *Database) TenantRepository {
	return TenantRepository{database: database}
}

func (r TenantRepository) CreateTenant(ctx context.Context, created tenant.Tenant, owner tenant.Member, entry audit.Entry) error {
	record := tenantRecord{ID: created.ID(), Name: created.Name(), CreatedAt: created.CreatedAt()}
	_, err := selectQuerier(ctx, r.database).Exec(ctx, createTenantStatement,
		record, buildMemberRecord(owner, created.CreatedAt()), buildAuditRecord(entry))
	return mapConstraintError("saving tenant", err, uniqueViolation, tenant.ErrDuplicateMember)
}
