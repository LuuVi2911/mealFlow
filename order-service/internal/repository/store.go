package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrPoolUnavailable = errors.New("order database pool unavailable")

// Bound only acquisition. The caller's context still controls statements and commit.
func (s *Store) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	wait, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	conn, err := s.pool.Acquire(wait)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, fmt.Errorf("%w: %w", ErrPoolUnavailable, err)
		}
		return nil, fmt.Errorf("acquire order connection: %w", err)
	}
	return conn, nil
}

// Store owns only the Order database.
type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// WithTx allows a use case to coordinate state, history, grants, receipts,
// command results and outbox writes atomically. No external I/O belongs inside it.
func (s *Store) WithTx(ctx context.Context, apply func(*db.Queries) error) error {
	return s.WithTransaction(ctx, func(tx pgx.Tx) error {
		return apply(db.New(tx))
	})
}

// WithTransaction supports a savepoint for workflow outcomes. The receipt and
// eventual effect or durable deferral still share the outer transaction.
func (s *Store) WithTransaction(ctx context.Context, apply func(pgx.Tx) error) error {
	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	return pgx.BeginFunc(ctx, conn, apply)
}

// Ready checks the migrated schema with the runtime database identity.
func (s *Store) Ready(ctx context.Context) error {
	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	_, err = conn.Exec(ctx, "SELECT 1 FROM orders, draft_items, order_quotes, outbox_events, workflow_diagnostics, payment_reconciliations, order_workflow_facts, order_delivery_offer_links, order_reviews, kitchen_stall_alerts WHERE false")
	return err
}

func CreateDraft(ctx context.Context, q *db.Queries, identity domain.DraftIdentity) (db.Order, error) {
	at, err := q.DatabaseClock(ctx)
	if err != nil {
		return db.Order{}, fmt.Errorf("read draft creation clock: %w", err)
	}
	return CreateDraftAt(ctx, q, identity, at.Time)
}

// CreateDraftAt uses the single timestamp captured by the use case.
func CreateDraftAt(ctx context.Context, q *db.Queries, identity domain.DraftIdentity, at time.Time) (db.Order, error) {
	draft, err := domain.NewDraft(identity, at)
	if err != nil {
		return db.Order{}, err
	}
	row, err := q.CreateOrder(ctx, db.CreateOrderParams{
		ID:            draft.ID,
		CustomerID:    draft.CustomerID,
		RestaurantID:  NullableUUID(draft.RestaurantID),
		CreatedAt:     Timestamp(draft.CreatedAt),
		ExpiresAt:     Timestamp(draft.ExpiresAt),
		CorrelationID: draft.CorrelationID,
	})
	if err != nil {
		return db.Order{}, fmt.Errorf("insert draft: %w", err)
	}
	if err := AppendHistory(ctx, q, draft, "create", "", "", draft.CreatedAt); err != nil {
		return db.Order{}, err
	}
	return row, nil
}

type AppliedTransition struct {
	domain.Result
	OccurredAt time.Time
	GrantID    uuid.UUID
}

// ApplyLocked requires q to belong to the transaction holding the order row
// lock. The clock comes from PostgreSQL after the lock, not the event or caller.
func ApplyLocked(ctx context.Context, q *db.Queries, row db.Order, transition domain.Transition) (AppliedTransition, error) {
	at, err := q.DatabaseClock(ctx)
	if err != nil {
		return AppliedTransition{}, fmt.Errorf("read locked order clock: %w", err)
	}
	return ApplyLockedAt(ctx, q, row, transition, at.Time)
}

// ApplyLockedAt uses the clock captured after acquiring the order lock.
func ApplyLockedAt(ctx context.Context, q *db.Queries, row db.Order, transition domain.Transition, at time.Time) (AppliedTransition, error) {
	transition.At = at.UTC()
	result, err := domain.Apply(State(row), transition)
	if err != nil {
		return AppliedTransition{Result: result, OccurredAt: transition.At}, err
	}
	applied := AppliedTransition{Result: result, OccurredAt: transition.At}
	if !result.Changed {
		return applied, nil
	}
	next := result.State
	updated, err := q.UpdateOrderState(ctx, db.UpdateOrderStateParams{
		ID:                         row.ID,
		ExpectedVersion:            row.Version,
		TransitionAt:               Timestamp(transition.At),
		Status:                     string(next.Status),
		Version:                    next.Version,
		PaymentAttemptID:           NullableUUID(next.PaymentAttemptID),
		TicketID:                   NullableUUID(next.TicketID),
		DeliveryID:                 NullableUUID(next.DeliveryID),
		AssignmentID:               NullableUUID(next.AssignmentID),
		KitchenStatus:              NullableText(string(next.KitchenStatus)),
		DeliveryStatus:             NullableText(string(next.DeliveryStatus)),
		KitchenCancellationPending: next.KitchenCancellationPending,
		ReviewRequired:             next.ReviewRequired,
	})
	if err != nil {
		return AppliedTransition{}, fmt.Errorf("apply order transition: %w", err)
	}
	applied.State = State(updated)
	if err := AppendHistory(ctx, q, applied.State, string(transition.Kind), transition.CauseEventID, transition.Reason, transition.At); err != nil {
		return AppliedTransition{}, err
	}
	if !result.HasEvent(domain.PickupAuthorized) {
		return applied, nil
	}
	grantID, err := uuid.NewRandom()
	if err != nil {
		return AppliedTransition{}, fmt.Errorf("create pickup grant ID: %w", err)
	}
	if err := q.InsertPickupGrant(ctx, db.InsertPickupGrantParams{
		ID:           grantID,
		OrderID:      next.ID,
		DeliveryID:   next.DeliveryID,
		AssignmentID: next.AssignmentID,
		OrderVersion: next.Version,
		AuthorizedAt: Timestamp(transition.At),
	}); err != nil {
		return AppliedTransition{}, fmt.Errorf("persist pickup grant: %w", err)
	}
	applied.GrantID = grantID
	return applied, nil
}

func AppendHistory(ctx context.Context, q *db.Queries, state domain.State, cause, eventID, reason string, at time.Time) error {
	if err := q.InsertHistory(ctx, db.InsertHistoryParams{
		OrderID:        state.ID,
		Version:        state.Version,
		OrderStatus:    string(state.Status),
		KitchenStatus:  NullableText(string(state.KitchenStatus)),
		DeliveryStatus: NullableText(string(state.DeliveryStatus)),
		Cause:          cause,
		CauseEventID:   NullableText(eventID),
		Reason:         reason,
		OccurredAt:     Timestamp(at),
	}); err != nil {
		return fmt.Errorf("append order history: %w", err)
	}
	return nil
}

// State maps an Order database record to the transport-independent aggregate.
func State(row db.Order) domain.State {
	return domain.State{
		ID:                         row.ID,
		CustomerID:                 row.CustomerID,
		RestaurantID:               UUID(row.RestaurantID),
		CorrelationID:              row.CorrelationID,
		Status:                     domain.Status(row.Status),
		Version:                    row.Version,
		CreatedAt:                  row.CreatedAt.Time.UTC(),
		ExpiresAt:                  row.ExpiresAt.Time.UTC(),
		PaymentAttemptID:           UUID(row.PaymentAttemptID),
		TicketID:                   UUID(row.TicketID),
		DeliveryID:                 UUID(row.DeliveryID),
		AssignmentID:               UUID(row.AssignmentID),
		KitchenStatus:              domain.KitchenStatus(row.KitchenStatus.String),
		DeliveryStatus:             domain.DeliveryStatus(row.DeliveryStatus.String),
		KitchenCancellationPending: row.KitchenCancellationPending,
		ReviewRequired:             row.ReviewRequired,
	}
}

func NullableUUID(id uuid.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: id, Valid: id != uuid.Nil}
}

func UUID(id pgtype.UUID) uuid.UUID {
	if !id.Valid {
		return uuid.Nil
	}
	return uuid.UUID(id.Bytes)
}

func NullableText(value string) pgtype.Text {
	return pgtype.Text{String: value, Valid: value != ""}
}

func Timestamp(at time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: at, Valid: true}
}

// ReadSnapshot keeps a detail or history read consistent across related tables.
func (s *Store) ReadSnapshot(ctx context.Context, read func(*db.Queries) error) error {
	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	options := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	return pgx.BeginTxFunc(ctx, conn, options, func(tx pgx.Tx) error {
		return read(db.New(tx))
	})
}
