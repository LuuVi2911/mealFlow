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
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type decisionResult string

func (d decisionResult) Error() string { return string(d) }

func retryAt(now time.Time, attempt int32) time.Time {
	return now.Add(rand.N(min(10*time.Second, 250*time.Millisecond<<(attempt-1))))
}

// Keep the receipt even when the handler must roll back a partial delivery.
func (s *Intake) attempt(ctx context.Context, tx pgx.Tx, event events.Envelope) (string, error) {
	sp, err := tx.Begin(ctx)
	if err != nil {
		return "", err
	}
	if event.EventType == "order.pickup-authorized" {
		err = s.grantPickup(ctx, db.New(sp), event)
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

func (s *Intake) ReplayDue(ctx context.Context) (bool, error) {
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
		receipt, err := q.GetReceipt(ctx, d.EventID.String)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		result := "INVALID_REPLAY"
		if decodeErr == nil && route.Topic == d.Topic && route.Consumer == "delivery-service" && (event.EventType == "order.delivery-requested" || event.EventType == "order.pickup-authorized") && event.PartitionKey == string(d.EventKey) && event.EventID == d.EventID.String && bytes.Equal(receipt.Fingerprint, fingerprint[:]) {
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
		case "RETRYABLE_HANDLER", "ASSIGNMENT_NOT_FOUND":
			if update.Attempts == 8 {
				update.Reason = "REPLAY_EXHAUSTED"
			} else {
				at, err := q.DatabaseClock(ctx)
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
			return errors.New("delivery case no longer pending")
		}
		if update.Disposition == "QUARANTINED" {
			slog.Warn("delivery recovery quarantined", "reason", update.Reason)
		}
		return nil
	})
	return worked, err
}

func (s *Intake) RunRecovery(ctx context.Context) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
		worked, err := s.ReplayDue(attempt)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("delivery recovery unavailable")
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
	return reason == "RETRYABLE_HANDLER" || reason == "ASSIGNMENT_NOT_FOUND"
}
