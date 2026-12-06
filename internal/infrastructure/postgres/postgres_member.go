package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
	"github.com/UrielJaloto/signal-radar/internal/services/membership"
)

const (
	memberColumns         = "tenant_id, email, user_id, role, status, created_at"
	saveMemberStatement   = "INSERT INTO catalog.member (" + memberColumns + ") VALUES ($1, $2, $3, $4, $5, now()) ON CONFLICT (tenant_id, lower(email)) DO UPDATE SET user_id = EXCLUDED.user_id, role = EXCLUDED.role, status = EXCLUDED.status"
	findByUserStatement   = "SELECT " + memberColumns + " FROM catalog.find_member_by_user($1)"
	findInviteStatement   = "SELECT " + memberColumns + " FROM catalog.find_invitation_by_email($1)"
	findByEmailStatement  = "SELECT " + memberColumns + " FROM catalog.member WHERE tenant_id = $1 AND lower(email) = lower($2)"
	countOwnersStatement  = "SELECT count(*) FROM catalog.member WHERE tenant_id = $1 AND role = 'owner' AND status = 'active'"
	listMembersStatement  = "SELECT " + memberColumns + " FROM catalog.member WHERE tenant_id = $1 AND ($2::timestamptz IS NULL OR (created_at, email) < ($2, $3::text)) ORDER BY created_at DESC, email DESC LIMIT $4"
	deleteMemberStatement = "DELETE FROM catalog.member WHERE tenant_id = $1 AND lower(email) = lower($2)"
)

type MemberRepository struct {
	database *Database
}

type memberRecord struct {
	TenantID  string    `json:"tenant_id"`
	Email     string    `json:"email"`
	UserID    *string   `json:"user_id"`
	Role      string    `json:"role"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

func NewMemberRepository(database *Database) MemberRepository {
	return MemberRepository{database: database}
}

func (r MemberRepository) SaveMember(ctx context.Context, member tenant.Member) error {
	_, err := selectQuerier(ctx, r.database).Exec(ctx, saveMemberStatement,
		member.TenantID(), member.Email(), toNullableText(member.UserID()), member.Role(), member.Status())
	return mapConstraintError("saving member", err, uniqueViolation, tenant.ErrDuplicateMember)
}

func (r MemberRepository) FindMemberByUser(ctx context.Context, userID string) (tenant.Member, bool, error) {
	return findOne(ctx, r.database, rowQuery{statement: findByUserStatement, arguments: []any{userID}}, scanMember)
}

func (r MemberRepository) FindInvitationByEmail(ctx context.Context, email string) (tenant.Member, bool, error) {
	return findOne(ctx, r.database, rowQuery{statement: findInviteStatement, arguments: []any{email}}, scanMember)
}

func (r MemberRepository) FindMemberByEmail(ctx context.Context, tenantID, email string) (tenant.Member, bool, error) {
	return findOne(ctx, r.database, rowQuery{statement: findByEmailStatement, arguments: []any{tenantID, email}}, scanMember)
}

func (r MemberRepository) CountOwners(ctx context.Context, tenantID string) (int, error) {
	return countMatchingRows(ctx, r.database, rowQuery{statement: countOwnersStatement, arguments: []any{tenantID}})
}

func (r MemberRepository) ListMembers(ctx context.Context, tenantID string, cursor page.Cursor, limit page.Limit) ([]tenant.Member, page.Cursor, error) {
	query := pageQuery{statement: listMembersStatement, tenantID: tenantID, cursor: cursor, limit: limit}
	return listPage(ctx, r.database, query, scanMember)
}

func (r MemberRepository) DeleteMember(ctx context.Context, tenantID, email string) error {
	query := rowQuery{statement: deleteMemberStatement, arguments: []any{tenantID, email}}
	return deleteRow(ctx, r.database, query, membership.ErrMemberNotFound)
}

func scanMember(row pgx.CollectableRow) (tenant.Member, page.Cursor, error) {
	var snapshot tenant.MemberSnapshot
	var userID *string
	var createdAt time.Time
	if err := row.Scan(&snapshot.TenantID, &snapshot.Email, &userID, &snapshot.Role, &snapshot.Status, &createdAt); err != nil {
		return tenant.Member{}, page.Cursor{}, err
	}
	snapshot.UserID = readNullableText(userID)
	member, err := tenant.RestoreMember(snapshot)
	cursor, cursorErr := page.NewCursor(createdAt, snapshot.Email)
	return member, cursor, errors.Join(err, cursorErr)
}

func buildMemberRecord(member tenant.Member, createdAt time.Time) memberRecord {
	return memberRecord{
		TenantID: member.TenantID(), Email: member.Email(), UserID: toNullableText(member.UserID()),
		Role: member.Role(), Status: member.Status(), CreatedAt: createdAt,
	}
}
