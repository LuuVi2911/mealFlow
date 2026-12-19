package application

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type ReconcilePolicy struct {
	InitialWait   time.Duration
	BaseDelay     time.Duration
	MaxDelay      time.Duration
	LeaseDuration time.Duration
	MaxAttempts   int32
}

func DefaultReconcilePolicy() ReconcilePolicy {
	return ReconcilePolicy{InitialWait: 5 * time.Second, BaseDelay: time.Second, MaxDelay: 10 * time.Second, LeaseDuration: 10 * time.Second, MaxAttempts: 8}
}

type Reconciler struct {
	drafts *Drafts
	inbox  *Inbox
	lookup *PaymentLookup
	policy ReconcilePolicy
}

func NewReconciler(drafts *Drafts, inbox *Inbox, lookup *PaymentLookup, policy ReconcilePolicy) (*Reconciler, error) {
	if drafts == nil || inbox == nil || lookup == nil || policy.InitialWait <= 0 || policy.BaseDelay <= 0 || policy.MaxDelay < policy.BaseDelay || policy.LeaseDuration <= time.Second || policy.MaxAttempts < 1 {
		return nil, errors.New("invalid payment reconciliation configuration")
	}
	return &Reconciler{drafts: drafts, inbox: inbox, lookup: lookup, policy: policy}, nil
}

func (r *Reconciler) claim(ctx context.Context) (db.PaymentReconciliation, bool, error) {
	var claim db.PaymentReconciliation
	var found bool
	err := r.drafts.store.WithTx(ctx, func(q *db.Queries) error {
		at, err := r.drafts.clock(ctx, q)
		if err != nil {
			return err
		}
		if err := q.EnsurePaymentReconciliations(ctx, db.EnsurePaymentReconciliationsParams{NowAt: repository.Timestamp(at), EligibleAt: repository.Timestamp(at.Add(-r.policy.InitialWait))}); err != nil {
			return err
		}
		due, err := q.LockDuePaymentReconciliation(ctx, repository.Timestamp(at))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		claim, err = q.LeasePaymentReconciliation(ctx, db.LeasePaymentReconciliationParams{OrderID: due.OrderID, LeaseToken: repository.NullableUUID(uuid.New()), LeaseUntil: repository.Timestamp(at.Add(r.policy.LeaseDuration)), NowAt: repository.Timestamp(at)})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		found = err == nil
		return err
	})
	return claim, found, err
}

// RunOnce leases one due pending payment; the lease is durable and no
// database transaction is open during the HTTP lookup or its timeout.
func (r *Reconciler) RunOnce(ctx context.Context) (bool, error) {
	claim, found, err := r.claim(ctx)
	if err != nil || !found {
		return false, err
	}
	raw, hasOutcome, lookupErr := r.lookup.Lookup(ctx, claim.OrderID)
	reason := "PAYMENT_UNAVAILABLE"
	reissue := false
	if lookupErr == nil {
		if !hasOutcome {
			reason = "PAYMENT_NOT_FOUND"
			reissue = true
		} else {
			err := r.inbox.ApplyReconciledPayment(ctx, claim.OrderID, raw)
			switch {
			case errors.Is(err, errInvalidReconciledPayment):
				reason = "PAYMENT_OUTCOME_INVALID"
			case err != nil:
				reason = "PAYMENT_OUTCOME_RETRY"
			default:
				reason = "PAYMENT_OUTCOME_NOT_APPLIED"
			}
		}
	}
	return true, r.finish(ctx, claim, reason, raw, reissue)
}

func (r *Reconciler) finish(ctx context.Context, claim db.PaymentReconciliation, reason string, raw []byte, reissue bool) error {
	return r.drafts.store.WithTx(ctx, func(q *db.Queries) error {
		row, err := q.LockOrder(ctx, claim.OrderID)
		if err != nil {
			return err
		}
		current, err := q.GetPaymentReconciliation(ctx, claim.OrderID)
		if err != nil {
			return err
		}
		if current.LeaseToken != claim.LeaseToken {
			return nil
		}
		at, err := r.drafts.clock(ctx, q)
		if err != nil {
			return err
		}
		params := db.FinishPaymentReconciliationParams{OrderID: row.ID, LeaseToken: claim.LeaseToken, Attempts: current.Attempts + 1, NextAttemptAt: repository.Timestamp(at), LastError: reason, LastOutcomeBytes: raw}
		if row.Status != string(domain.PaymentPending) || repository.UUID(row.PaymentAttemptID) != claim.AttemptID {
			params.ResolvedAt = repository.Timestamp(at)
			params.LastError = ""
			return q.FinishPaymentReconciliation(ctx, params)
		}
		if reissue {
			reason, err := requeuePayment(ctx, q, row, claim.AttemptID)
			if err != nil {
				return err
			}
			params.LastError = reason
		}
		if params.Attempts >= r.policy.MaxAttempts {
			params.EscalatedAt = repository.Timestamp(at)
		} else {
			params.NextAttemptAt = repository.Timestamp(at.Add(r.delay(params.Attempts)))
		}
		return q.FinishPaymentReconciliation(ctx, params)
	})
}

func (r *Reconciler) delay(attempts int32) time.Duration {
	delay := r.policy.BaseDelay
	for i := int32(1); i < attempts && delay < r.policy.MaxDelay; i++ {
		if delay > r.policy.MaxDelay/2 {
			return r.policy.MaxDelay
		}
		delay *= 2
	}
	return min(delay, r.policy.MaxDelay)
}

func requeuePayment(ctx context.Context, q *db.Queries, row db.Order, attemptID uuid.UUID) (string, error) {
	record, err := q.GetOriginalPaymentRequest(ctx, row.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "PAYMENT_REQUEST_MISSING", nil
	}
	if err != nil {
		return "", err
	}
	event, route, err := events.Decode(record.EventBytes)
	var payload struct {
		AttemptID uuid.UUID `json:"attemptId"`
	}
	if err != nil || route.Topic != events.OrderTopic || event.EventType != string(domain.PaymentRequested) || event.OrderID != row.ID.String() || event.EventID != record.EventID.String() || json.Unmarshal(event.Payload, &payload) != nil || payload.AttemptID != attemptID {
		return "PAYMENT_REQUEST_INVALID", nil
	}
	// If publication is still pending, the normal publisher already owns the
	// retry. Otherwise requeue these exact persisted bytes and event identity.
	if err := q.RequeueOriginalPaymentRequest(ctx, record.EventID); err != nil {
		return "", err
	}
	return "PAYMENT_NOT_FOUND", nil
}

func (r *Reconciler) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("invalid payment reconciliation interval")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		for range 32 {
			work, cancel := context.WithTimeout(ctx, 3*time.Second)
			processed, err := r.RunOnce(work)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Warn("payment reconciliation retry scheduled")
			}
			if err != nil || !processed {
				break
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}
