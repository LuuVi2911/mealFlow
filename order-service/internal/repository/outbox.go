package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// A stable service-specific PostgreSQL session lock key (MFORDROB).
const orderOutboxLock int64 = 0x4d464f5244524f42

type OutboxRecord struct {
	EventID uuid.UUID
	Topic   string
	Key     string
	Bytes   []byte
}

// OutboxSession owns one dedicated PostgreSQL connection. All reads and marks
// use the same session that acquired leadership.
type OutboxSession struct {
	connection *pgx.Conn
	queries    *db.Queries
}

// TryOutboxLeadership returns nil when another session holds the lock.
func (s *Store) TryOutboxLeadership(ctx context.Context) (*OutboxSession, error) {
	// A separate connection avoids consuming the application pool's last slot
	// and prevents returning a session-level advisory lock to the pool.
	connection, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig.Copy())
	if err != nil {
		return nil, fmt.Errorf("connect outbox session: %w", err)
	}
	session := &OutboxSession{
		connection: connection,
		queries:    db.New(connection),
	}
	acquired, err := session.queries.TryOutboxLeadership(ctx, orderOutboxLock)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("acquire outbox leadership: %w", err), session.Close(ctx))
	}
	if !acquired {
		return nil, session.Close(ctx)
	}
	return session, nil
}

func (s *OutboxSession) Next(ctx context.Context) (OutboxRecord, error) {
	row, err := s.queries.NextUnpublishedEvent(ctx)
	if err != nil {
		return OutboxRecord{}, fmt.Errorf("read next outbox event: %w", err)
	}
	return OutboxRecord{
		EventID: row.EventID,
		Topic:   row.Topic,
		Key:     row.PartitionKey,
		Bytes:   row.EventBytes,
	}, nil
}

// NextBatch takes only the earliest pending event per key. A failed send can
// therefore never leave a later version of the same order ahead of its retry.
func (s *OutboxSession) NextBatch(ctx context.Context) ([]OutboxRecord, error) {
	rows, err := s.queries.PendingOutboxBatch(ctx)
	if err != nil {
		return nil, fmt.Errorf("read outbox batch: %w", err)
	}
	records := make([]OutboxRecord, 0, len(rows))
	for _, row := range rows {
		// The schema binds partition_key to aggregate_id, the leading sort key.
		if len(records) > 0 && records[len(records)-1].Key == row.PartitionKey {
			continue
		}
		records = append(records, OutboxRecord{EventID: row.EventID, Topic: row.Topic, Key: row.PartitionKey, Bytes: row.EventBytes})
	}
	return records, nil
}

func (s *OutboxSession) MarkPublished(ctx context.Context, eventID uuid.UUID) error {
	count, err := s.queries.MarkEventPublished(ctx, eventID)
	if err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}
	if count != 1 {
		return errors.New("expected exactly one unpublished outbox event")
	}
	return nil
}

func (s *OutboxSession) OldestPendingAge(ctx context.Context) (time.Duration, error) {
	seconds, err := s.queries.OldestPendingAge(ctx)
	if err != nil {
		return 0, fmt.Errorf("read oldest pending outbox age: %w", err)
	}
	return time.Duration(seconds * float64(time.Second)), nil
}

// Close ends the dedicated session, releasing its advisory lock. Cleanup must
// continue briefly after the worker's context is cancelled.
func (s *OutboxSession) Close(ctx context.Context) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := s.connection.Close(cleanup); err != nil {
		return fmt.Errorf("close outbox session: %w", err)
	}
	return nil
}

// ViewPublicationReady distinguishes a drained view outbox from disabled publication.
func (s *Store) ViewPublicationReady(ctx context.Context) (bool, error) {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return false, err
	}
	defer conn.Release()
	var current bool
	err = conn.QueryRow(ctx, `SELECT
		coalesce(current_setting('mealflow.publish_order_views',true)='on', false)
		AND NOT pg_is_in_recovery()
		AND NOT EXISTS (SELECT 1 FROM outbox_events WHERE published_at IS NULL AND ordinal=2147483647)`).Scan(&current)
	return current, err
}
