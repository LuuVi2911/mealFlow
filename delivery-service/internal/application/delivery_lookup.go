package application

import (
	"bytes"
	"context"
	"errors"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	recovery "github.com/LuuVi2911/mealFlow/contracts/recovery/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

var ErrRecoveryMismatch = errors.New("unverified delivery request identity")

func (i *Intake) Lookup(ctx context.Context, order uuid.UUID, request string) (recovery.Response, error) {
	result := recovery.Response{OrderID: order, RequestID: request, Outcomes: [][]byte{}}
	err := i.store.RecoverySnapshot(ctx, func(q *db.Queries) error {
		receipt, err := q.GetReceipt(ctx, request)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		cases, err := q.DeliveryRecoveryCases(ctx, repository.NullableText(request))
		if err != nil {
			return err
		}
		for _, c := range cases {
			if c.OrderID.String != order.String() || !bytes.Equal(c.Fingerprint, receipt.Fingerprint) || result.State != "" {
				return ErrRecoveryMismatch
			}
			result.State = recovery.State(c.Disposition)
		}
		if result.State != "" {
			return nil
		}
		delivery, err := q.RecoveryDelivery(ctx, order)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if receipt.EventID == "" {
			if delivery.RequestEventID == request {
				return ErrRecoveryMismatch
			}
			result.State = recovery.Absent
			return nil
		}
		if delivery.ID == uuid.Nil {
			return ErrRecoveryMismatch
		}
		if delivery.RequestEventID != request {
			_, err := q.RecoveryGrant(ctx, db.RecoveryGrantParams{DeliveryID: delivery.ID, GrantEventID: request})
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrRecoveryMismatch
			}
			if err != nil {
				return err
			}
			result.State = recovery.Applied
			return nil
		}
		outcomes, err := q.DeliveryOutcomes(ctx, db.DeliveryOutcomesParams{OrderID: pgtype.UUID{Bytes: order, Valid: true}, AggregateID: delivery.ID})
		if err != nil {
			return err
		}
		version := int64(1)
		offers := make(map[string]bool)
		for _, raw := range outcomes {
			event, _, err := events.Decode(raw)
			if err != nil || event.OrderID != order.String() || event.CorrelationID != delivery.CorrelationID {
				return ErrRecoveryMismatch
			}
			if event.EventType == "delivery.offer-created" {
				if event.CausationID != request {
					return ErrRecoveryMismatch
				}
				offers[event.EventID] = true
			} else {
				if event.EventType == "delivery.driver-assigned" && !offers[event.CausationID] {
					return ErrRecoveryMismatch
				}
				version++
				if event.AggregateID != delivery.ID.String() || event.AggregateVersion != version {
					return ErrRecoveryMismatch
				}
			}
			result.Outcomes = append(result.Outcomes, raw)
		}
		if version != delivery.Version {
			return ErrRecoveryMismatch
		}
		result.State = recovery.Applied
		if delivery.Status == "WAITING_FOR_DRIVER" {
			result.State = recovery.Pending
		}
		return nil
	})
	return result, err
}
