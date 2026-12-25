package application

import (
	"bytes"
	"context"
	"errors"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	recovery "github.com/LuuVi2911/mealFlow/contracts/recovery/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var ErrRecoveryMismatch = errors.New("unverified kitchen request identity")

func (k *Kitchen) Lookup(ctx context.Context, order uuid.UUID, request string) (recovery.Response, error) {
	result := recovery.Response{OrderID: order, RequestID: request, Outcomes: [][]byte{}}
	err := k.store.RecoverySnapshot(ctx, func(q *db.Queries) error {
		receipt, err := q.GetKitchenReceipt(ctx, request)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		cases, err := q.KitchenRecoveryCases(ctx, repository.NullableText(request))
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
		ticket, err := q.GetTicketByOrder(ctx, order)
		if errors.Is(err, pgx.ErrNoRows) && receipt.EventID == "" {
			result.State = recovery.Absent
			return nil
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if receipt.EventID == "" {
			if ticket.RequestEventID == request {
				return ErrRecoveryMismatch
			}
			result.State = recovery.Absent
			return nil
		}
		if ticket.ID == uuid.Nil {
			return ErrRecoveryMismatch
		}
		outcomes, err := q.TicketOutcomes(ctx, ticket.ID)
		if err != nil {
			return err
		}
		if int64(len(outcomes)) != ticket.Version {
			return ErrRecoveryMismatch
		}
		for i, raw := range outcomes {
			event, _, err := events.Decode(raw)
			if err != nil || event.OrderID != order.String() || event.AggregateID != ticket.ID.String() || event.AggregateVersion != int64(i+1) {
				return ErrRecoveryMismatch
			}
			if ticket.RequestEventID == request || event.EventType == "restaurant.ticket-cancelled" && event.CausationID == request {
				result.Outcomes = append(result.Outcomes, raw)
			}
		}
		if len(result.Outcomes) == 0 {
			return ErrRecoveryMismatch
		}
		result.State = recovery.Applied
		if ticket.Status == "PENDING" {
			result.State = recovery.Pending
		}
		return nil
	})
	return result, err
}
