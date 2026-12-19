package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type SenderPolicy struct {
	MaxAttempts               int32
	LeaseDuration, RetryDelay time.Duration
}

func DefaultSenderPolicy() SenderPolicy {
	return SenderPolicy{MaxAttempts: 3, LeaseDuration: 10 * time.Second, RetryDelay: time.Second}
}

type LeaseClaim struct {
	JobID, Token uuid.UUID
	LeaseUntil   time.Time
	CanSend      bool
}

func currentLease(job db.NotificationDelivery, claim LeaseClaim, now time.Time) bool {
	return job.Status == "LEASED" && job.LeaseToken.Valid && job.LeaseToken.Bytes == claim.Token && job.LeaseUntil.Valid && now.Before(job.LeaseUntil.Time)
}

type Simulator struct {
	store   *repository.Store
	fixture *domain.SenderFixture
	clock   Clock
}

func NewSimulator(store *repository.Store, fixture *domain.SenderFixture, clock Clock) *Simulator {
	if clock == nil {
		clock = databaseClock
	}
	return &Simulator{store: store, fixture: fixture, clock: clock}
}

// Send owns a separate short transaction. A successful simulated side effect
// and its stable receipt are the same durable write, independent of finalize.
// Attempts are counted at the actual simulated send, not at lease acquisition.
func (s *Simulator) Send(ctx context.Context, claim LeaseClaim) error {
	return s.store.WithTx(ctx, func(q *db.Queries) error {
		job, err := q.LockJob(ctx, claim.JobID)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrLeaseLost
		}
		if err != nil {
			return err
		}
		now, err := s.clock(ctx, q)
		if err != nil {
			return err
		}
		if !currentLease(job, claim, now) {
			return domain.ErrLeaseLost
		}
		if _, err := q.GetSendReceipt(ctx, job.ID); err == nil {
			return nil
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if !claim.CanSend || job.AttemptedLeaseToken.Valid && job.AttemptedLeaseToken.Bytes == claim.Token {
			return nil
		}
		notification, err := q.GetNotification(ctx, job.NotificationID)
		if err != nil {
			return err
		}
		failed := s.fixture.Fails(notification.RecipientID, notification.Channel)
		result := "SUCCEEDED"
		if failed {
			result = "SIMULATED_PERMANENT_FAILURE"
		}
		count, err := q.RecordAttempt(ctx, db.RecordAttemptParams{ID: job.ID, LeaseToken: job.LeaseToken, LastResult: result})
		if err != nil {
			return err
		}
		if count != 1 {
			return domain.ErrLeaseLost
		}
		if failed {
			return nil
		}
		return q.InsertSendReceipt(ctx, db.InsertSendReceiptParams{DeliveryID: job.ID, SentAt: repository.Timestamp(now)})
	})
}

type SenderWorker struct {
	store     *repository.Store
	simulator *Simulator
	policy    SenderPolicy
	clock     Clock
}

func NewSenderWorker(store *repository.Store, simulator *Simulator, policy SenderPolicy, clock Clock) (*SenderWorker, error) {
	if store == nil || simulator == nil || policy.MaxAttempts < 1 || policy.LeaseDuration <= 0 || policy.RetryDelay <= 0 {
		return nil, errors.New("invalid notification sender configuration")
	}
	if clock == nil {
		clock = databaseClock
	}
	return &SenderWorker{store: store, simulator: simulator, policy: policy, clock: clock}, nil
}

func (w *SenderWorker) Claim(ctx context.Context) (*LeaseClaim, error) {
	var claim *LeaseClaim
	err := w.store.WithTx(ctx, func(q *db.Queries) error {
		now, err := w.clock(ctx, q)
		if err != nil {
			return err
		}
		job, err := q.LockDueJob(ctx, repository.Timestamp(now))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		now, err = w.clock(ctx, q)
		if err != nil {
			return err
		}
		if job.Status == "PENDING" && now.Before(job.NextAttemptAt.Time) || job.Status == "LEASED" && now.Before(job.LeaseUntil.Time) {
			return nil
		}
		token := uuid.New()
		expires := now.Add(w.policy.LeaseDuration)
		row, err := q.LeaseJob(ctx, db.LeaseJobParams{ID: job.ID, LeaseToken: pgtype.UUID{Bytes: token, Valid: true}, LeaseUntil: repository.Timestamp(expires)})
		if err != nil {
			return err
		}
		claim = &LeaseClaim{JobID: row.ID, Token: token, LeaseUntil: row.LeaseUntil.Time.UTC(), CanSend: row.Attempts < w.policy.MaxAttempts}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("claim notification job: %w", err)
	}
	return claim, nil
}

func (w *SenderWorker) Finalize(ctx context.Context, claim LeaseClaim) error {
	return w.store.WithTx(ctx, func(q *db.Queries) error {
		job, err := q.LockJob(ctx, claim.JobID)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrLeaseLost
		}
		if err != nil {
			return err
		}
		now, err := w.clock(ctx, q)
		if err != nil {
			return err
		}
		if !currentLease(job, claim, now) {
			return domain.ErrLeaseLost
		}
		_, err = q.GetSendReceipt(ctx, job.ID)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		success := err == nil
		if !success && job.Attempts < w.policy.MaxAttempts {
			if !job.AttemptedLeaseToken.Valid || job.AttemptedLeaseToken.Bytes != claim.Token {
				return errors.New("simulated send attempt not recorded")
			}
			count, err := q.RetryJob(ctx, db.RetryJobParams{ID: job.ID, LeaseToken: job.LeaseToken, NextAttemptAt: repository.Timestamp(now.Add(w.policy.RetryDelay))})
			if err != nil {
				return err
			}
			if count != 1 {
				return domain.ErrLeaseLost
			}
			return nil
		}
		status, result, kind := "FAILED", job.LastResult, "notification.delivery-failed"
		if success {
			status, result, kind = "SUCCEEDED", "SUCCEEDED", "notification.delivery-succeeded"
		}
		if result == "" {
			result = "RETRY_EXHAUSTED"
		}
		count, err := q.FinishJob(ctx, db.FinishJobParams{ID: job.ID, LeaseToken: job.LeaseToken, Status: status, LastResult: result, TerminalAt: repository.Timestamp(now)})
		if err != nil {
			return err
		}
		if count != 1 {
			return domain.ErrLeaseLost
		}
		notification, err := q.GetNotification(ctx, job.NotificationID)
		if err != nil {
			return err
		}
		return appendNotificationEvent(ctx, q, notification, kind, status, 2, now)
	})
}

func (w *SenderWorker) ProcessOne(ctx context.Context) (bool, error) {
	claim, err := w.Claim(ctx)
	if err != nil || claim == nil {
		return false, err
	}
	if err := w.simulator.Send(ctx, *claim); err != nil {
		return true, err
	}
	return true, w.Finalize(ctx, *claim)
}

func (w *SenderWorker) Run(ctx context.Context) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
		processed, err := w.ProcessOne(attempt)
		cancel()
		if err != nil && ctx.Err() == nil && !errors.Is(err, domain.ErrLeaseLost) {
			slog.WarnContext(ctx, "notification sender retry scheduled")
		}
		if processed && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}
