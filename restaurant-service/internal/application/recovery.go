package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type decisionResult string

func (d decisionResult) Error() string { return string(d) }

func retryAt(now time.Time, attempt int32) time.Time {
	return now.Add(rand.N(min(10*time.Second, 250*time.Millisecond<<(attempt-1))))
}

// Keep the receipt even when the handler must roll back a partial kitchen.
func (s *Kitchen) attempt(ctx context.Context, tx pgx.Tx, event events.Envelope) (string, error) {
	sp, err := tx.Begin(ctx)
	if err != nil {
		return "", err
	}
	if event.EventType == "order.kitchen-cancellation-requested" {
		err = s.cancel(ctx, db.New(sp), event)
	} else {
		err = s.intake(ctx, db.New(sp), event)
	}
	if err == nil {
		return "APPLIED", sp.Commit(ctx)
	}
	if rollback := sp.Rollback(ctx); rollback != nil {
		return "", errors.Join(err, rollback)
	}
	var result decisionResult
	if errors.As(err, &result) {
		return string(result), nil
	}
	var fault *pgconn.PgError
	if errors.As(err, &fault) {
		switch fault.Code {
		case "55P03", "40001", "40P01":
			return "RETRYABLE_HANDLER", nil
		}
	}
	return "", err
}

func (s *Kitchen) ReplayDue(ctx context.Context) (bool, error) {
	worked := false
	err := s.store.WithTransaction(ctx, func(tx pgx.Tx) error {
		q := db.New(tx)
		d, err := q.DueCase(ctx)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		worked = true
		event, route, decodeErr := events.Decode(d.EventBytes)
		fingerprint := sha256.Sum256(d.EventBytes)
		receipt, err := q.GetKitchenReceipt(ctx, d.EventID.String)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		result := "INVALID_REPLAY"
		if decodeErr == nil && route.Topic == d.Topic && route.Consumer == "restaurant-service" && (event.EventType == "order.restaurant-requested" || event.EventType == "order.kitchen-cancellation-requested") && event.PartitionKey == string(d.EventKey) && event.EventID == d.EventID.String && bytes.Equal(receipt.Fingerprint, fingerprint[:]) {
			result, err = s.attempt(ctx, tx, event)
			if err != nil {
				return err
			}
		}
		update := db.UpdateCaseParams{Topic: d.Topic, Partition: d.Partition, OffsetNo: d.OffsetNo, Disposition: "QUARANTINED", Reason: result, Attempts: min(d.Attempts+1, 8)}
		switch result {
		case "APPLIED", "SATISFIED":
			update.Disposition = result
			update.Reason = d.Reason
		case "RETRYABLE_HANDLER", "TICKET_NOT_FOUND", "RESTAURANT_NOT_FOUND":
			if update.Attempts == 8 {
				update.Reason = "REPLAY_EXHAUSTED"
			} else {
				at, err := q.KitchenDatabaseClock(ctx)
				if err != nil {
					return err
				}
				update.Disposition = "PENDING"
				update.NextAttemptAt = repository.Timestamp(retryAt(at.Time, update.Attempts+1))
			}
		}
		n, err := q.UpdateCase(ctx, update)
		if err != nil {
			return err
		}
		if n != 1 {
			return errors.New("kitchen case no longer pending")
		}
		if update.Disposition == "QUARANTINED" {
			slog.Warn("kitchen recovery quarantined", "reason", update.Reason)
		}
		return nil
	})
	return worked, err
}

func (s *Kitchen) RunRecovery(ctx context.Context) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
		worked, err := s.ReplayDue(attempt)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("kitchen recovery unavailable")
		}
		if err == nil && worked {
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

func retryable(reason string) bool {
	return reason == "RETRYABLE_HANDLER" || reason == "TICKET_NOT_FOUND" || reason == "RESTAURANT_NOT_FOUND"
}
