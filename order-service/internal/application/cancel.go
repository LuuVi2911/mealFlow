package application

import (
	"context"
	"errors"

	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const customerCancelled = "CUSTOMER_CANCELLED"

func (s *Drafts) Cancel(ctx context.Context, actor RequestIdentity, id uuid.UUID) (domain.OrderSummary, error) {
	var view domain.OrderSummary
	var expired bool
	err := s.store.WithTx(ctx, func(q *db.Queries) error {
		row, err := q.LockOwnedOrder(ctx, db.LockOwnedOrderParams{ID: id, CustomerID: actor.CustomerID})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrOrderNotFound
		}
		if err != nil {
			return err
		}
		at, err := s.clock(ctx, q)
		if err != nil {
			return err
		}
		if row.Status == string(domain.Expired) {
			expired = true
			return nil
		}
		if row.Status == string(domain.Draft) && !at.Before(row.ExpiresAt.Time) {
			expired = true
			return expireLocked(ctx, q, row, at, actor.RequestID)
		}
		if row.Status != string(domain.Draft) && row.Status != string(domain.PaymentPending) {
			return domain.ErrDraftConflict
		}
		applied, err := repository.ApplyLockedAt(ctx, q, row, domain.Transition{Kind: domain.Cancel, Reason: customerCancelled, CauseEventID: actor.RequestID}, at)
		if err != nil {
			return err
		}
		if !applied.Changed || applied.State.Status != domain.Cancelled {
			return domain.ErrDraftConflict
		}
		view = summary(row)
		view.Status = applied.State.Status
		view.Version = applied.State.Version
		return appendDraftEvents(ctx, q, applied.State, at, actor.RequestID, customerCancelled, applied.Events)
	})
	if err != nil {
		return domain.OrderSummary{}, err
	}
	if expired {
		return domain.OrderSummary{}, domain.ErrDraftExpired
	}
	return view, nil
}
