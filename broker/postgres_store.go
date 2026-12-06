package broker

import (
	"bytes"
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

//go:embed migrations/001_messages.sql
var messagesMigration string

const (
	schemaMigrationLock int64 = 1296192075
	storeOperationLimit       = 5 * time.Second
)

// PostgresStore persists messages and coordinates workers using PostgreSQL.
type PostgresStore struct {
	db *sql.DB
}

// OpenPostgresStore connects to PostgreSQL and applies the broker schema migration.
func OpenPostgresStore(ctx context.Context, dsn string) (*PostgresStore, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("configure PostgreSQL connection: %w", err)
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("begin PostgreSQL migration: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, schemaMigrationLock); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("lock PostgreSQL migration: %w", err)
	}
	for _, statement := range strings.Split(messagesMigration, ";") {
		if strings.TrimSpace(statement) == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("migrate PostgreSQL schema: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("commit PostgreSQL migration: %w", err)
	}
	return &PostgresStore{db: db}, nil
}

// Close releases the underlying database connections.
func (s *PostgresStore) Close() error {
	return s.db.Close()
}

// Ready verifies that PostgreSQL is reachable.
func (s *PostgresStore) Ready(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, storeOperationLimit)
	defer cancel()
	if err := s.db.PingContext(pingCtx); err != nil {
		return fmt.Errorf("ping PostgreSQL: %w", err)
	}
	return nil
}

// Accept inserts a message once or returns the prior record for an identical submission.
func (s *PostgresStore) Accept(record MessageRecord) (MessageRecord, bool, error) {
	if record.Envelope.TTL < 0 || int64(record.Envelope.TTL) > maxTTLSeconds {
		return MessageRecord{}, false, ErrInvalidTTL
	}
	if messageExpired(record.Envelope, time.Now()) {
		record.Status = StatusDeadLetter
	}

	var expiresAt any
	if record.Envelope.TTL > 0 {
		expiresAt = messageExpiresAt(record.Envelope)
	}
	ctx, cancel := s.operationContext()
	defer cancel()
	if err := s.expireMessage(ctx, record.Envelope.MessageID); err != nil {
		return MessageRecord{}, false, err
	}
	result, err := s.db.ExecContext(ctx, `
		INSERT INTO broker_messages
			(message_id, envelope, encoded, trace_id, status, attempts, next_attempt_at, expires_at, lease_until, lease_token)
		VALUES ($1, $2::jsonb, $3, $4, $5, $6, $7, $8, NULL, '')
		ON CONFLICT (message_id) DO NOTHING`,
		record.Envelope.MessageID, string(record.Encoded), record.Encoded, record.TraceID,
		string(record.Status), record.Attempts, record.NextAttemptAt, expiresAt)
	if err != nil {
		return MessageRecord{}, false, fmt.Errorf("insert message: %w", err)
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return MessageRecord{}, false, fmt.Errorf("check message insert: %w", err)
	}
	stored, found, err := s.getRecord(ctx, record.Envelope.MessageID)
	if err != nil {
		return MessageRecord{}, false, err
	}
	if !found {
		return MessageRecord{}, false, errors.New("message disappeared after insert")
	}
	if inserted == 0 {
		if !bytes.Equal(stored.Encoded, record.Encoded) {
			return stored, false, ErrMessageIDConflict
		}
		return stored, true, nil
	}
	return stored, false, nil
}

// Acknowledge validates the recipient and applies an ACK atomically.
func (s *PostgresStore) Acknowledge(
	messageID, agentID, outcome string,
	retryAt time.Time,
) (MessageRecord, error) {
	ctx, cancel := s.operationContext()
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return MessageRecord{}, fmt.Errorf("begin ACK transaction: %w", err)
	}
	defer tx.Rollback()

	record, err := scanRecord(tx.QueryRowContext(ctx, `
		SELECT message_id, encoded, trace_id, status, attempts, next_attempt_at, lease_until, lease_token
		FROM broker_messages WHERE message_id = $1 FOR UPDATE`, messageID))
	if errors.Is(err, sql.ErrNoRows) {
		return MessageRecord{}, ErrMessageNotFound
	}
	if err != nil {
		return MessageRecord{}, fmt.Errorf("read message for ACK: %w", err)
	}
	if agentID == "" || agentID != record.Envelope.To {
		return record, ErrAgentMismatch
	}

	now := time.Now()
	if record.Status == StatusPending && messageExpired(record.Envelope, now) {
		record.Status = StatusDeadLetter
		record.LeaseUntil = time.Time{}
		record.LeaseToken = ""
		if err := updateRecordState(ctx, tx, record); err != nil {
			return MessageRecord{}, err
		}
		if err := tx.Commit(); err != nil {
			return MessageRecord{}, fmt.Errorf("commit expired message: %w", err)
		}
		return record, ErrMessageDeadLetter
	}
	if record.Status == StatusDeadLetter {
		return record, ErrMessageDeadLetter
	}

	switch outcome {
	case AckSuccess:
		record.Status = StatusDelivered
		record.LeaseUntil = time.Time{}
		record.LeaseToken = ""
	case AckFailed:
		if record.Status == StatusPending {
			record.NextAttemptAt = retryAt
		}
	default:
		return MessageRecord{}, ErrInvalidAckStatus
	}
	if err := updateRecordState(ctx, tx, record); err != nil {
		return MessageRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return MessageRecord{}, fmt.Errorf("commit ACK: %w", err)
	}
	return record, nil
}

// Get retrieves a message and applies its TTL if the expiration has just elapsed.
func (s *PostgresStore) Get(messageID string) (MessageRecord, bool, error) {
	ctx, cancel := s.operationContext()
	defer cancel()
	if err := s.expireMessage(ctx, messageID); err != nil {
		return MessageRecord{}, false, err
	}
	return s.getRecord(ctx, messageID)
}

func (s *PostgresStore) getRecord(ctx context.Context, messageID string) (MessageRecord, bool, error) {
	record, err := scanRecord(s.db.QueryRowContext(ctx, `
		SELECT message_id, encoded, trace_id, status, attempts, next_attempt_at, lease_until, lease_token
		FROM broker_messages WHERE message_id = $1`, messageID))
	if errors.Is(err, sql.ErrNoRows) {
		return MessageRecord{}, false, nil
	}
	if err != nil {
		return MessageRecord{}, false, fmt.Errorf("get message: %w", err)
	}
	return record, true, nil
}

// ClaimDue atomically reserves the earliest eligible pending message for push delivery.
func (s *PostgresStore) ClaimDue(
	now, leaseUntil time.Time,
	leaseToken string,
	skip func(string) bool,
) (MessageRecord, bool, error) {
	ctx, cancel := s.operationContext()
	defer cancel()

	var cursorTime time.Time
	var cursorID string
	hasCursor := false
	for {
		query := `
			SELECT message_id, envelope->>'to', next_attempt_at
			FROM broker_messages
			WHERE status = 'Pending' AND next_attempt_at <= $1
				AND (lease_until IS NULL OR lease_until <= $1)
				AND (expires_at IS NULL OR expires_at > $1)`
		args := []any{now}
		if hasCursor {
			query += ` AND (next_attempt_at, message_id) > ($2, $3)`
			args = append(args, cursorTime, cursorID)
		}
		query += ` ORDER BY next_attempt_at, message_id LIMIT 128`

		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return MessageRecord{}, false, fmt.Errorf("find due messages: %w", err)
		}
		type candidate struct {
			messageID string
			recipient string
			nextAt    time.Time
		}
		candidates := make([]candidate, 0, 128)
		for rows.Next() {
			var item candidate
			if err := rows.Scan(&item.messageID, &item.recipient, &item.nextAt); err != nil {
				rows.Close()
				return MessageRecord{}, false, fmt.Errorf("read due message candidate: %w", err)
			}
			candidates = append(candidates, item)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return MessageRecord{}, false, fmt.Errorf("read due message candidates: %w", err)
		}
		if err := rows.Close(); err != nil {
			return MessageRecord{}, false, fmt.Errorf("close due message candidates: %w", err)
		}
		if len(candidates) == 0 {
			return MessageRecord{}, false, nil
		}

		for _, item := range candidates {
			cursorTime, cursorID, hasCursor = item.nextAt, item.messageID, true
			if skip != nil && skip(item.recipient) {
				continue
			}
			record, found, err := s.claimOne(ctx, item.messageID, now, leaseUntil, leaseToken)
			if err != nil {
				return MessageRecord{}, false, err
			}
			if found {
				return record, true, nil
			}
		}
		if len(candidates) < 128 {
			return MessageRecord{}, false, nil
		}
	}
}

func (s *PostgresStore) claimOne(
	ctx context.Context,
	messageID string,
	now, leaseUntil time.Time,
	leaseToken string,
) (MessageRecord, bool, error) {
	record, err := scanRecord(s.db.QueryRowContext(ctx, `
		UPDATE broker_messages
		SET lease_until = $2, lease_token = $3, attempts = attempts + 1
		WHERE message_id = $1 AND status = 'Pending' AND next_attempt_at <= $4
			AND (lease_until IS NULL OR lease_until <= $4)
			AND (expires_at IS NULL OR expires_at > $4)
		RETURNING message_id, encoded, trace_id, status, attempts, next_attempt_at, lease_until, lease_token`,
		messageID, leaseUntil, leaseToken, now))
	if errors.Is(err, sql.ErrNoRows) {
		return MessageRecord{}, false, nil
	}
	if err != nil {
		return MessageRecord{}, false, fmt.Errorf("claim due message: %w", err)
	}
	return record, true, nil
}

// ClaimDueFor atomically hands up to limit due messages to one polling agent.
func (s *PostgresStore) ClaimDueFor(
	agentID string,
	now, nextAttemptAt time.Time,
	limit int,
) ([]MessageRecord, error) {
	ctx, cancel := s.operationContext()
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `
		WITH candidates AS (
			SELECT message_id FROM broker_messages
			WHERE status = 'Pending' AND envelope->>'to' = $1 AND next_attempt_at <= $2
				AND (lease_until IS NULL OR lease_until <= $2)
				AND (expires_at IS NULL OR expires_at > $2)
			ORDER BY next_attempt_at, message_id
			LIMIT $4
			FOR UPDATE SKIP LOCKED
		)
		UPDATE broker_messages AS message
		SET attempts = attempts + 1, next_attempt_at = $3, lease_until = NULL, lease_token = ''
		FROM candidates
		WHERE message.message_id = candidates.message_id
		RETURNING message.message_id, message.encoded, message.trace_id, message.status,
			message.attempts, message.next_attempt_at, message.lease_until, message.lease_token`,
		agentID, now, nextAttemptAt, limit)
	if err != nil {
		return nil, fmt.Errorf("claim messages for pull: %w", err)
	}
	defer rows.Close()
	records := make([]MessageRecord, 0, limit)
	for rows.Next() {
		record, err := scanRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("decode claimed message: %w", err)
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read claimed messages: %w", err)
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].NextAttemptAt.Equal(records[j].NextAttemptAt) {
			return records[i].Envelope.MessageID < records[j].Envelope.MessageID
		}
		return records[i].NextAttemptAt.Before(records[j].NextAttemptAt)
	})
	return records, nil
}

// Release ends a delivery claim only if the given token still owns the lease.
func (s *PostgresStore) Release(messageID, leaseToken string, retryAt time.Time) error {
	ctx, cancel := s.operationContext()
	defer cancel()
	result, err := s.db.ExecContext(ctx, `
		UPDATE broker_messages
		SET lease_until = NULL, lease_token = '',
			next_attempt_at = CASE
				WHEN status = 'Pending' AND next_attempt_at < $3 THEN $3
				ELSE next_attempt_at
			END
		WHERE message_id = $1 AND lease_token = $2`,
		messageID, leaseToken, retryAt)
	if err != nil {
		return fmt.Errorf("release delivery claim: %w", err)
	}
	return s.checkUpdatedMessage(ctx, result, messageID, "release")
}

// Unclaim releases a message that was not sent to an agent and does not count an attempt.
func (s *PostgresStore) Unclaim(messageID, leaseToken string) error {
	ctx, cancel := s.operationContext()
	defer cancel()
	result, err := s.db.ExecContext(ctx, `
		UPDATE broker_messages
		SET lease_until = NULL, lease_token = '', attempts = GREATEST(attempts - 1, 0)
		WHERE message_id = $1 AND lease_token = $2`,
		messageID, leaseToken)
	if err != nil {
		return fmt.Errorf("unclaim message: %w", err)
	}
	return s.checkUpdatedMessage(ctx, result, messageID, "unclaim")
}

func (s *PostgresStore) checkUpdatedMessage(
	ctx context.Context,
	result sql.Result,
	messageID, operation string,
) error {
	updated, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("check message %s: %w", operation, err)
	}
	if updated != 0 {
		return nil
	}
	var exists bool
	if err := s.db.QueryRowContext(ctx,
		`SELECT EXISTS(SELECT 1 FROM broker_messages WHERE message_id = $1)`,
		messageID).Scan(&exists); err != nil {
		return fmt.Errorf("check message before %s: %w", operation, err)
	}
	if !exists {
		return ErrMessageNotFound
	}
	return nil
}

// ListDeadLetters returns expired messages ordered by expiration time.
func (s *PostgresStore) ListDeadLetters(limit int) ([]MessageRecord, error) {
	ctx, cancel := s.operationContext()
	defer cancel()
	if err := s.expireMessages(ctx); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT message_id, encoded, trace_id, status, attempts, next_attempt_at, lease_until, lease_token
		FROM broker_messages WHERE status = 'DeadLetter'
		ORDER BY expires_at, message_id LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list dead letters: %w", err)
	}
	defer rows.Close()
	records := make([]MessageRecord, 0)
	for rows.Next() {
		record, err := scanRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("decode dead letter: %w", err)
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read dead letters: %w", err)
	}
	return records, nil
}

// ExpireDue moves messages whose TTL has elapsed into the dead-letter state.
func (s *PostgresStore) ExpireDue() error {
	ctx, cancel := s.operationContext()
	defer cancel()
	return s.expireMessages(ctx)
}

func (s *PostgresStore) expireMessages(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE broker_messages
		SET status = 'DeadLetter', lease_until = NULL, lease_token = ''
		WHERE status = 'Pending' AND expires_at IS NOT NULL AND expires_at <= now()`)
	if err != nil {
		return fmt.Errorf("expire messages: %w", err)
	}
	return nil
}

func (s *PostgresStore) expireMessage(ctx context.Context, messageID string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE broker_messages
		SET status = 'DeadLetter', lease_until = NULL, lease_token = ''
		WHERE message_id = $1 AND status = 'Pending'
			AND expires_at IS NOT NULL AND expires_at <= now()`, messageID)
	if err != nil {
		return fmt.Errorf("expire message %s: %w", messageID, err)
	}
	return nil
}

func (s *PostgresStore) operationContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), storeOperationLimit)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRecord(row rowScanner) (MessageRecord, error) {
	var record MessageRecord
	var status string
	var leaseUntil sql.NullTime
	if err := row.Scan(&record.Envelope.MessageID, &record.Encoded, &record.TraceID, &status,
		&record.Attempts, &record.NextAttemptAt, &leaseUntil, &record.LeaseToken); err != nil {
		return MessageRecord{}, err
	}
	record.Status = Status(status)
	if leaseUntil.Valid {
		record.LeaseUntil = leaseUntil.Time
	}
	if err := json.Unmarshal(record.Encoded, &record.Envelope); err != nil {
		return MessageRecord{}, fmt.Errorf("decode stored envelope: %w", err)
	}
	return record, nil
}

func updateRecordState(ctx context.Context, tx *sql.Tx, record MessageRecord) error {
	var leaseUntil any
	if !record.LeaseUntil.IsZero() {
		leaseUntil = record.LeaseUntil
	}
	_, err := tx.ExecContext(ctx, `
		UPDATE broker_messages
		SET status = $2, next_attempt_at = $3, lease_until = $4, lease_token = $5
		WHERE message_id = $1`,
		record.Envelope.MessageID, string(record.Status), record.NextAttemptAt, leaseUntil, record.LeaseToken)
	if err != nil {
		return fmt.Errorf("update message state: %w", err)
	}
	return nil
}

var _ MessageStore = (*PostgresStore)(nil)
