package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/UrielJaloto/signal-radar/internal/infrastructure/secret"
	"github.com/UrielJaloto/signal-radar/internal/services/catalog"
	"github.com/UrielJaloto/signal-radar/internal/services/outbox"
	"github.com/UrielJaloto/signal-radar/internal/services/rulebook"
)

const (
	insertOutboxStatement     = "INSERT INTO catalog.outbox (topic, key, payload, is_tombstone) VALUES ($1, $2, $3, $4)"
	claimOutboxStatement      = "SELECT id, topic, key, payload, is_tombstone FROM catalog.claim_outbox_events($1)"
	deleteOutboxStatement     = "SELECT catalog.delete_outbox_events($1)"
	tryLeadershipStatement    = "SELECT pg_try_advisory_lock(hashtext('radar-outbox'))"
	leadershipReleaseTimeout  = 5 * time.Second
	unlockLeadershipStatement = "SELECT pg_advisory_unlock(hashtext('radar-outbox'))"
	listenOutboxStatement     = "LISTEN radar_outbox"
	unlistenStatement         = "UNLISTEN radar_outbox"
	outboxWaitLimit           = time.Second
)

type OutboxTopics struct {
	Watches    string
	AlertRules string
}

type OutboxWriter struct {
	database *Database
	cipher   secret.Cipher
	topics   OutboxTopics
}

type OutboxStore struct {
	database *Database
	topics   OutboxTopics
	leader   *pgxpool.Conn
}

type outboxEntry struct {
	topic       string
	key         string
	payload     any
	isTombstone bool
}

func NewOutboxWriter(database *Database, cipher secret.Cipher, topics OutboxTopics) OutboxWriter {
	return OutboxWriter{database: database, cipher: cipher, topics: topics}
}

func (w OutboxWriter) PublishWatchChange(ctx context.Context, change catalog.WatchChange) error {
	entry := outboxEntry{topic: w.topics.Watches, key: change.TenantID + ":" + change.WatchID, isTombstone: change.IsDeleted}
	if !change.IsDeleted {
		entry.payload = buildWatchRecord(change)
	}
	return w.insertEntry(ctx, entry)
}

func (w OutboxWriter) writeRuleChange(ctx context.Context, change rulebook.RuleChange) error {
	entry := outboxEntry{topic: w.topics.AlertRules, key: change.TenantID + ":" + change.RuleID, isTombstone: change.IsDeleted}
	if !change.IsDeleted {
		sealed, err := w.cipher.Encrypt([]byte(change.Secret))
		if err != nil {
			return fmt.Errorf("encrypting rule secret for transport: %w", err)
		}
		entry.payload = buildRuleRecord(change, sealed)
	}
	return w.insertEntry(ctx, entry)
}

func (w OutboxWriter) insertEntry(ctx context.Context, entry outboxEntry) error {
	_, err := selectQuerier(ctx, w.database).Exec(ctx, insertOutboxStatement, entry.topic, entry.key, entry.payload, entry.isTombstone)
	return wrapError("writing outbox entry", err)
}

func NewOutboxStore(database *Database, topics OutboxTopics) *OutboxStore {
	return &OutboxStore{database: database, topics: topics}
}

func (s *OutboxStore) AcquireLeadership(ctx context.Context) (bool, error) {
	if s.leader != nil {
		return s.confirmLeadership(ctx), nil
	}
	connection, err := s.database.pool.Acquire(ctx)
	if err != nil {
		return false, wrapError("acquiring leadership connection", err)
	}
	var isLeader bool
	if err := connection.QueryRow(ctx, tryLeadershipStatement).Scan(&isLeader); err != nil || !isLeader {
		connection.Release()
		return false, wrapError("acquiring leadership", err)
	}
	s.leader = connection
	return true, nil
}

func (s *OutboxStore) confirmLeadership(ctx context.Context) bool {
	if err := s.leader.Ping(ctx); err != nil {
		_ = s.ReleaseLeadership(ctx)
		return false
	}
	return true
}

func (s *OutboxStore) ReleaseLeadership(ctx context.Context) error {
	if s.leader == nil {
		return nil
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), leadershipReleaseTimeout)
	defer cancel()
	_, unlockError := s.leader.Exec(cleanup, unlockLeadershipStatement)
	err := errors.Join(unlockError, s.leader.Conn().Close(cleanup))
	s.leader.Release()
	s.leader = nil
	return wrapError("releasing leadership", err)
}

func (s *OutboxStore) ClaimEvents(ctx context.Context, limit int) ([]outbox.OutboxEvent, error) {
	rows, _ := s.database.pool.Query(ctx, claimOutboxStatement, limit)
	events, err := pgx.CollectRows(rows, s.scanEvent)
	return events, wrapError("claiming outbox events", err)
}

func (s *OutboxStore) DeleteEvents(ctx context.Context, ids []int64) error {
	_, err := s.database.pool.Exec(ctx, deleteOutboxStatement, ids)
	return wrapError("deleting outbox events", err)
}

func (s *OutboxStore) WaitForEvents(ctx context.Context) error {
	connection, err := s.database.pool.Acquire(ctx)
	if err != nil {
		return wrapError("acquiring listener connection", err)
	}
	defer connection.Release()
	if _, err := connection.Exec(ctx, listenOutboxStatement); err != nil {
		return wrapError("listening for outbox events", err)
	}
	defer connection.Exec(context.WithoutCancel(ctx), unlistenStatement)
	waitContext, cancel := context.WithTimeout(ctx, outboxWaitLimit)
	defer cancel()
	_, err = connection.Conn().WaitForNotification(waitContext)
	if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return nil
	}
	return wrapError("waiting for outbox events", err)
}

func (s *OutboxStore) scanEvent(row pgx.CollectableRow) (outbox.OutboxEvent, error) {
	var event outbox.OutboxEvent
	var payload []byte
	if err := row.Scan(&event.ID, &event.Topic, &event.Key, &payload, &event.IsTombstone); err != nil || event.IsTombstone {
		return event, err
	}
	if event.Topic == s.topics.Watches {
		var record watchRecord
		err := json.Unmarshal(payload, &record)
		event.Watch = record.buildEvent()
		return event, err
	}
	var record ruleRecord
	err := json.Unmarshal(payload, &record)
	event.Rule = record.buildEvent()
	return event, err
}
