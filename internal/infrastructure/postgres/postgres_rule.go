package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/infrastructure/secret"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
)

const (
	ruleColumns         = "id, tenant_id, watch_id, kind, destination, is_job_posting_only, sentiment, topic, secret, is_enabled, created_at, updated_at"
	saveRuleStatement   = "INSERT INTO catalog.alert_rule (" + ruleColumns + ") SELECT $1::uuid, $2::uuid, $3::uuid, $4::text, $5::text, $6::boolean, $7::text, $8::text, $9::bytea, $10::boolean, $11::timestamptz, $12::timestamptz WHERE EXISTS (SELECT 1 FROM catalog.watch WHERE tenant_id = $2 AND id = $3) ON CONFLICT (id) DO UPDATE SET destination = EXCLUDED.destination, is_job_posting_only = EXCLUDED.is_job_posting_only, sentiment = EXCLUDED.sentiment, topic = EXCLUDED.topic, secret = EXCLUDED.secret, is_enabled = EXCLUDED.is_enabled, updated_at = EXCLUDED.updated_at"
	findRuleStatement   = "SELECT " + ruleColumns + " FROM catalog.alert_rule WHERE tenant_id = $1 AND id = $2"
	listRulesStatement  = "SELECT " + ruleColumns + " FROM catalog.alert_rule WHERE tenant_id = $1 AND ($2::timestamptz IS NULL OR (created_at, id) < ($2, $3::uuid)) ORDER BY created_at DESC, id DESC LIMIT $4"
	countRuleStatement  = "SELECT count(*) FROM catalog.alert_rule WHERE tenant_id = $1"
	deleteRuleStatement = "DELETE FROM catalog.alert_rule WHERE tenant_id = $1 AND id = $2"
)

type RuleRepository struct {
	database *Database
	cipher   secret.Cipher
	outbox   OutboxWriter
}

func NewRuleRepository(database *Database, cipher secret.Cipher, outbox OutboxWriter) RuleRepository {
	return RuleRepository{database: database, cipher: cipher, outbox: outbox}
}

func (r RuleRepository) SaveRule(ctx context.Context, rule alert.Rule, change rulebook.RuleChange) error {
	sealed, err := r.cipher.Encrypt([]byte(rule.Secret()))
	if err != nil {
		return fmt.Errorf("encrypting rule secret: %w", err)
	}
	filters := rule.Filters()
	tag, err := selectQuerier(ctx, r.database).Exec(ctx, saveRuleStatement, rule.ID(), rule.TenantID(), rule.WatchID(),
		rule.Kind(), rule.Destination().String(), filters.IsJobPostingOnly, filters.Sentiment, filters.Topic, sealed,
		rule.IsEnabled(), rule.CreatedAt(), rule.UpdatedAt())
	if err != nil {
		return mapConstraintError("saving alert rule", err, foreignKeyMissing, rulebook.ErrWatchNotFound)
	}
	if tag.RowsAffected() == 0 {
		return rulebook.ErrWatchNotFound
	}
	return r.outbox.writeRuleChange(ctx, change)
}

func (r RuleRepository) DeleteRule(ctx context.Context, tenantID, id string, change rulebook.RuleChange) error {
	query := rowQuery{statement: deleteRuleStatement, arguments: []any{tenantID, id}}
	if err := deleteRow(ctx, r.database, query, rulebook.ErrRuleNotFound); err != nil {
		return err
	}
	return r.outbox.writeRuleChange(ctx, change)
}

func (r RuleRepository) FindRule(ctx context.Context, tenantID, id string) (alert.Rule, bool, error) {
	return findTenantRow(ctx, r.database, tenantID, rowQuery{statement: findRuleStatement, arguments: []any{tenantID, id}}, r.scanRule)
}

func (r RuleRepository) ListRules(ctx context.Context, tenantID string, cursor page.Cursor, limit page.Limit) ([]alert.Rule, page.Cursor, error) {
	query := pageQuery{statement: listRulesStatement, tenantID: tenantID, cursor: cursor, limit: limit}
	return listPage(ctx, r.database, query, r.scanRule)
}

func (r RuleRepository) CountRules(ctx context.Context, tenantID string) (int, error) {
	return countMatchingRows(ctx, r.database, rowQuery{statement: countRuleStatement, arguments: []any{tenantID}})
}

func (r RuleRepository) scanRule(row pgx.CollectableRow) (alert.Rule, page.Cursor, error) {
	var snapshot alert.RuleSnapshot
	var sealed []byte
	if err := row.Scan(&snapshot.ID, &snapshot.TenantID, &snapshot.WatchID, &snapshot.Kind, &snapshot.Destination,
		&snapshot.Filters.IsJobPostingOnly, &snapshot.Filters.Sentiment, &snapshot.Filters.Topic, &sealed,
		&snapshot.IsEnabled, &snapshot.CreatedAt, &snapshot.UpdatedAt); err != nil {
		return alert.Rule{}, page.Cursor{}, err
	}
	plain, err := r.cipher.Decrypt(sealed)
	if err != nil {
		return alert.Rule{}, page.Cursor{}, fmt.Errorf("decrypting rule secret: %w", err)
	}
	snapshot.Secret, snapshot.CreatedAt, snapshot.UpdatedAt = string(plain), snapshot.CreatedAt.UTC(), snapshot.UpdatedAt.UTC()
	rule, err := alert.RestoreRule(snapshot)
	cursor, cursorErr := page.NewCursor(snapshot.CreatedAt, snapshot.ID)
	return rule, cursor, errors.Join(err, cursorErr)
}
