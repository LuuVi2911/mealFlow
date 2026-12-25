// Package projection owns the Order Query database and version boundaries.
package projection

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed 001_views.sql
var schema string

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return dbpool.WithTx(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(873011,1)"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema)
		return err
	})
}

type Store struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

var ErrInvalidView = errors.New("invalid or conflicting order view")

func (s *Store) Apply(ctx context.Context, raw []byte) error {
	event, route, err := events.Decode(raw)
	if err != nil || route.Consumer != "order-query-service" || event.EventType != "order.view-updated" {
		return ErrInvalidView
	}
	order, err := uuid.Parse(event.OrderID)
	var view struct {
		CustomerID uuid.UUID `json:"customerId"`
		CreatedAt  time.Time `json:"createdAt"`
		ExpiresAt  time.Time `json:"expiresAt"`
	}
	if err != nil || order == uuid.Nil || json.Unmarshal(event.Payload, &view) != nil ||
		view.CustomerID == uuid.Nil || !view.ExpiresAt.Equal(view.CreatedAt.Add(5*time.Minute)) {
		return ErrInvalidView
	}
	digest := sha256.Sum256(raw)
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		result, err := tx.Exec(ctx, "INSERT INTO order_view_receipts VALUES ($1,$2) ON CONFLICT DO NOTHING", event.EventID, digest[:])
		if err != nil {
			return err
		}
		if result.RowsAffected() == 0 {
			var saved []byte
			if err := tx.QueryRow(ctx, "SELECT fingerprint FROM order_view_receipts WHERE event_id=$1", event.EventID).Scan(&saved); err != nil {
				return err
			}
			if !bytes.Equal(saved, digest[:]) {
				return ErrInvalidView
			}
			return nil
		}
		if _, err := tx.Exec(ctx, `INSERT INTO order_views(order_id,customer_id,created_at,expires_at)
			VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, order, view.CustomerID, view.CreatedAt, view.ExpiresAt); err != nil {
			return err
		}
		var unchanged bool
		var version int64
		if err := tx.QueryRow(ctx, `SELECT customer_id=$2 AND created_at=$3 AND expires_at=$4,version
			FROM order_views WHERE order_id=$1 FOR UPDATE`, order, view.CustomerID, view.CreatedAt, view.ExpiresAt).Scan(&unchanged, &version); err != nil {
			return err
		}
		if !unchanged {
			return ErrInvalidView
		}
		result, err = tx.Exec(ctx, `INSERT INTO order_view_history VALUES ($1,$2,$3)
			ON CONFLICT DO NOTHING`, order, event.AggregateVersion, event.Payload)
		if err != nil {
			return err
		}
		if result.RowsAffected() == 0 {
			if err := tx.QueryRow(ctx, `SELECT payload=$3 FROM order_view_history
				WHERE order_id=$1 AND version=$2`, order, event.AggregateVersion, event.Payload).Scan(&unchanged); err != nil {
				return err
			}
			if !unchanged {
				return ErrInvalidView
			}
			return nil
		}
		if _, err := tx.Exec(ctx, "UPDATE order_views SET seen_version=greatest(seen_version,$2) WHERE order_id=$1", order, event.AggregateVersion); err != nil {
			return err
		}
		if event.AggregateVersion-1 != version {
			return nil
		}
		// Earlier versions are immutable. Publish only the contiguous suffix from the last visible version.
		_, err = tx.Exec(ctx, `WITH candidates AS (
				SELECT version, row_number() OVER (ORDER BY version) AS position
				FROM order_view_history WHERE order_id=$1 AND version>$2
			)
			UPDATE order_views SET version=(SELECT max(version) FROM candidates WHERE version-$2=position)
			WHERE order_id=$1`, order, version)
		return err
	})
}
