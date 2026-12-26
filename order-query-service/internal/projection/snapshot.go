package projection

import (
	"bufio"
	"context"
	"errors"
	"io"
	"strings"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// VerifySnapshot compares the full projection with a Command export taken at
// the same version boundary. Temporary rows never change the projection.
func (s *Store) VerifySnapshot(ctx context.Context, input io.Reader) error {
	return s.verifySnapshot(ctx, input, nil)
}

// ResolveDiagnostic records a disposition only alongside a matching Command
// snapshot. A concurrent or later diagnostic remains a separate blocker.
func (s *Store) ResolveDiagnostic(ctx context.Context, input io.Reader, partition int32, offset int64, reason string) error {
	reason = strings.TrimSpace(reason)
	if partition < 0 || offset < 0 || reason == "" || len(reason) > 512 {
		return errors.New("invalid diagnostic resolution")
	}
	return s.verifySnapshot(ctx, input, func(tx pgx.Tx) error {
		result, err := tx.Exec(ctx, `UPDATE order_view_diagnostics
			SET resolved_at=clock_timestamp(), resolved_by=session_user, resolution=$4
			WHERE topic=$1 AND partition=$2 AND offset_no=$3 AND resolved_at IS NULL`,
			events.OrderTopic, partition, offset, reason)
		if err != nil {
			return err
		}
		if result.RowsAffected() != 1 {
			return errors.New("no unresolved diagnostic at this coordinate")
		}
		return nil
	})
}

func (s *Store) verifySnapshot(ctx context.Context, input io.Reader, resolve func(pgx.Tx) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE expected_order_views(
			order_id uuid NOT NULL,version bigint NOT NULL,payload jsonb NOT NULL,
			PRIMARY KEY(order_id,version)) ON COMMIT DROP`); err != nil {
			return err
		}
		scanner := bufio.NewScanner(input)
		scanner.Buffer(make([]byte, 4096), 1<<20)
		count, err := tx.CopyFrom(ctx, pgx.Identifier{"expected_order_views"}, []string{"order_id", "version", "payload"}, pgx.CopyFromFunc(func() ([]any, error) {
			if !scanner.Scan() {
				return nil, scanner.Err()
			}
			event, route, err := events.Decode(scanner.Bytes())
			if err != nil || route.Consumer != "order-query-service" || event.EventType != "order.view-updated" {
				return nil, ErrInvalidView
			}
			id, err := uuid.Parse(event.OrderID)
			if err != nil || id == uuid.Nil {
				return nil, ErrInvalidView
			}
			return []any{id, event.AggregateVersion, event.Payload}, nil
		}))
		if err != nil {
			return err
		}
		if count == 0 {
			return errors.New("empty Order Command snapshot")
		}
		var equal bool
		err = tx.QueryRow(ctx, `WITH latest AS (
			SELECT DISTINCT ON(order_id) order_id,version,payload FROM expected_order_views ORDER BY order_id,version DESC
		)
		SELECT NOT EXISTS (
			SELECT FROM expected_order_views e FULL JOIN order_view_history h USING(order_id,version)
			WHERE e.payload IS DISTINCT FROM h.payload
		) AND NOT EXISTS (
			SELECT FROM latest e FULL JOIN order_views o USING(order_id)
			WHERE e.version IS DISTINCT FROM o.version
			   OR (e.payload->>'customerId')::uuid IS DISTINCT FROM o.customer_id
			   OR (e.payload->>'createdAt')::timestamptz IS DISTINCT FROM o.created_at
			   OR (e.payload->>'expiresAt')::timestamptz IS DISTINCT FROM o.expires_at
			   OR o.seen_version IS DISTINCT FROM o.version
		)`).Scan(&equal)
		if err != nil {
			return err
		}
		if !equal {
			return errors.New("Order Query snapshot differs from Command")
		}
		if resolve != nil {
			return resolve(tx)
		}
		return nil
	})
}
