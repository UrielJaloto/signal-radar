package postgres

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/services/alerting"
	"github.com/UrielJaloto/signal-radar/internal/services/deliverylog"
)

const (
	deliveryColumns           = "id, rule_id, tenant_id, signal_fingerprint, status, payload, attempts, next_attempt_at, last_attempt_at, last_error"
	createDeliveriesStatement = "SELECT alerting.create_deliveries($1)"
	claimDeliveriesStatement  = "SELECT " + deliveryColumns + " FROM alerting.claim_due_deliveries($1, $2, $3)"
	saveDeliveryStatement     = "SELECT alerting.save_delivery($1)"
	listStatusesStatement     = "SELECT status FROM alerting.list_recent_statuses($1, $2) AS status"
	listDeliveriesStatement   = "SELECT id, status, attempts, last_error, created_at, last_attempt_at, next_attempt_at FROM alerting.delivery WHERE tenant_id = $1 AND rule_id = $2 AND ($3::timestamptz IS NULL OR (created_at, id) < ($3, $4::uuid)) ORDER BY created_at DESC, id DESC LIMIT $5"
)

type DeliveryRepository struct {
	database *Database
}

type deliveryRecord struct {
	ID            string          `json:"id"`
	RuleID        string          `json:"rule_id"`
	TenantID      string          `json:"tenant_id"`
	Fingerprint   string          `json:"signal_fingerprint"`
	Status        string          `json:"status"`
	Payload       json.RawMessage `json:"payload"`
	Attempts      int             `json:"attempts"`
	NextAttemptAt time.Time       `json:"next_attempt_at"`
	LastAttemptAt *time.Time      `json:"last_attempt_at"`
	LastError     string          `json:"last_error"`
}

func NewDeliveryRepository(database *Database) DeliveryRepository {
	return DeliveryRepository{database: database}
}

func (r DeliveryRepository) CreateDeliveries(ctx context.Context, deliveries []alert.Delivery) (int, error) {
	records := make([]map[string]any, 0, len(deliveries))
	for _, delivery := range deliveries {
		record := buildDeliveryRecord(delivery)
		records = append(records, map[string]any{
			"id": record.ID, "rule_id": record.RuleID, "tenant_id": record.TenantID, "signal_fingerprint": record.Fingerprint,
			"status": record.Status, "payload": record.Payload, "attempts": record.Attempts,
			"next_attempt_at": record.NextAttemptAt, "created_at": record.NextAttemptAt,
		})
	}
	return countMatchingRows(ctx, r.database, rowQuery{statement: createDeliveriesStatement, arguments: []any{records}})
}

func (r DeliveryRepository) ClaimDueDeliveries(ctx context.Context, request alerting.ClaimRequest) ([]alerting.DueDelivery, error) {
	rows, _ := selectQuerier(ctx, r.database).Query(ctx, claimDeliveriesStatement, request.Now, request.Limit, request.Lease)
	claimed, err := pgx.CollectRows(rows, scanDueDelivery)
	return claimed, wrapError("claiming deliveries", err)
}

func (r DeliveryRepository) SaveDelivery(ctx context.Context, delivery alert.Delivery) error {
	_, err := selectQuerier(ctx, r.database).Exec(ctx, saveDeliveryStatement, buildDeliveryRecord(delivery))
	return wrapError("saving delivery", err)
}

func (r DeliveryRepository) ListRecentStatuses(ctx context.Context, ruleID string, limit int) ([]string, error) {
	rows, _ := selectQuerier(ctx, r.database).Query(ctx, listStatusesStatement, ruleID, limit)
	statuses, err := pgx.CollectRows(rows, pgx.RowTo[string])
	return statuses, wrapError("listing recent statuses", err)
}

func (r DeliveryRepository) ListDeliveries(ctx context.Context, query deliverylog.DeliveryQuery) ([]deliverylog.DeliveryView, error) {
	cursorTime, cursorID := readCursorArguments(query.Cursor)
	rows, _ := selectQuerier(ctx, r.database).Query(ctx, listDeliveriesStatement, query.TenantID, query.RuleID, cursorTime, cursorID, int(query.Limit))
	listed, err := pgx.CollectRows(rows, scanDeliveryView)
	return listed, wrapError("listing deliveries", err)
}

func scanDueDelivery(row pgx.CollectableRow) (alerting.DueDelivery, error) {
	var snapshot alert.DeliverySnapshot
	var lastAttemptAt *time.Time
	if err := row.Scan(&snapshot.ID, &snapshot.RuleID, &snapshot.TenantID, &snapshot.Fingerprint, &snapshot.Status,
		&snapshot.Payload, &snapshot.Attempts, &snapshot.NextAttemptAt, &lastAttemptAt, &snapshot.LastError); err != nil {
		return alerting.DueDelivery{}, err
	}
	snapshot.NextAttemptAt, snapshot.LastAttemptAt = snapshot.NextAttemptAt.UTC(), readNullableTime(lastAttemptAt)
	delivery, err := alert.RestoreDelivery(snapshot)
	return alerting.DueDelivery{Delivery: delivery}, err
}

func scanDeliveryView(row pgx.CollectableRow) (deliverylog.DeliveryView, error) {
	var view deliverylog.DeliveryView
	var lastAttemptAt *time.Time
	err := row.Scan(&view.ID, &view.Status, &view.Attempts, &view.LastError, &view.CreatedAt, &lastAttemptAt, &view.NextAttemptAt)
	view.CreatedAt, view.NextAttemptAt, view.LastAttemptAt = view.CreatedAt.UTC(), view.NextAttemptAt.UTC(), readNullableTime(lastAttemptAt)
	return view, err
}

func buildDeliveryRecord(delivery alert.Delivery) deliveryRecord {
	return deliveryRecord{
		ID: delivery.ID(), RuleID: delivery.RuleID(), TenantID: delivery.TenantID(), Fingerprint: delivery.Fingerprint(),
		Status: delivery.Status(), Payload: delivery.Payload(), Attempts: delivery.Attempts(),
		NextAttemptAt: delivery.NextAttemptAt(), LastAttemptAt: toNullableTime(delivery.LastAttemptAt()), LastError: delivery.LastError(),
	}
}
