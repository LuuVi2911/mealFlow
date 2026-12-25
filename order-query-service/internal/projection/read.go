package projection

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var (
	ErrInvalidPage = errors.New("invalid order page")
	ErrNotFound    = errors.New("order not found")
)

type Summary struct {
	OrderID        uuid.UUID `json:"orderId"`
	Version        int64     `json:"version"`
	CreatedAt      time.Time `json:"createdAt"`
	ExpiresAt      time.Time `json:"expiresAt"`
	Status         string    `json:"status"`
	KitchenStatus  string    `json:"kitchenStatus,omitempty"`
	DeliveryStatus string    `json:"deliveryStatus,omitempty"`
}

type HistoryEntry struct {
	Version        int64     `json:"version"`
	Status         string    `json:"status"`
	KitchenStatus  string    `json:"kitchenStatus,omitempty"`
	DeliveryStatus string    `json:"deliveryStatus,omitempty"`
	Cause          string    `json:"cause"`
	Reason         string    `json:"reason,omitempty"`
	OccurredAt     time.Time `json:"occurredAt"`
}

type Page struct {
	Orders     []Summary `json:"orders"`
	NextCursor string    `json:"nextCursor,omitempty"`
}

type cursor struct {
	At time.Time `json:"at"`
	ID uuid.UUID `json:"id"`
}

func (s *Store) List(ctx context.Context, customer uuid.UUID, limit int, token string) (Page, error) {
	page := Page{Orders: []Summary{}}
	if limit < 1 || limit > 100 || len(token) > 256 {
		return page, ErrInvalidPage
	}
	var start cursor
	var after *time.Time
	if token != "" {
		raw, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil || json.Unmarshal(raw, &start) != nil || start.At.IsZero() || start.ID == uuid.Nil {
			return page, ErrInvalidPage
		}
		after = &start.At
	}
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return page, err
	}
	defer conn.Release()
	rows, err := conn.Query(ctx, `SELECT o.order_id,o.version,o.created_at,o.expires_at,h.payload
		FROM order_views o JOIN order_view_history h USING(order_id,version)
		WHERE o.customer_id=$1 AND o.version>0 AND ($2::timestamptz IS NULL OR (o.created_at,o.order_id)<($2,$3))
		ORDER BY o.created_at DESC,o.order_id DESC LIMIT $4`, customer, after, start.ID, limit+1)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	for rows.Next() {
		var item Summary
		var raw []byte
		if err := rows.Scan(&item.OrderID, &item.Version, &item.CreatedAt, &item.ExpiresAt, &raw); err != nil {
			return page, err
		}
		if err := json.Unmarshal(raw, &item); err != nil {
			return page, err
		}
		item.CreatedAt, item.ExpiresAt = item.CreatedAt.UTC(), item.ExpiresAt.UTC()
		page.Orders = append(page.Orders, item)
	}
	if err := rows.Err(); err != nil {
		return page, err
	}
	if len(page.Orders) > limit {
		last := page.Orders[limit-1]
		raw, err := json.Marshal(cursor{At: last.CreatedAt, ID: last.OrderID})
		if err != nil {
			return page, err
		}
		page.NextCursor = base64.RawURLEncoding.EncodeToString(raw)
		page.Orders = page.Orders[:limit]
	}
	return page, nil
}

func (s *Store) History(ctx context.Context, customer, order uuid.UUID) ([]HistoryEntry, error) {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	rows, err := conn.Query(ctx, `SELECT h.version,h.payload FROM order_views o
		JOIN order_view_history h ON h.order_id=o.order_id AND h.version<=o.version
		WHERE o.order_id=$1 AND o.customer_id=$2 AND o.version>0 ORDER BY h.version`, order, customer)
	if err != nil {
		return nil, err
	}
	history, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (HistoryEntry, error) {
		var entry HistoryEntry
		var raw []byte
		if err := row.Scan(&entry.Version, &raw); err != nil {
			return entry, err
		}
		err := json.Unmarshal(raw, &entry)
		entry.OccurredAt = entry.OccurredAt.UTC()
		return entry, err
	})
	if err != nil {
		return nil, err
	}
	if len(history) == 0 {
		return nil, ErrNotFound
	}
	return history, nil
}

// ReadVersion returns only the contiguous version that the customer can read.
func (s *Store) ReadVersion(ctx context.Context, customer, order uuid.UUID) (int64, error) {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return 0, err
	}
	defer conn.Release()
	var version int64
	err = conn.QueryRow(ctx, "SELECT version FROM order_views WHERE order_id=$1 AND customer_id=$2", order, customer).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && version == 0 {
		return 0, ErrNotFound
	}
	return version, err
}
