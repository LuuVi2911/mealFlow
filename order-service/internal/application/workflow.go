package application

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Workflow struct{ clock Clock }

func NewWorkflow(drafts *Drafts) *Workflow { return &Workflow{clock: drafts.clock} }

type paymentOutcome struct {
	AttemptID   uuid.UUID `json:"attemptId"`
	AmountMinor int64     `json:"amountMinor"`
	Currency    string    `json:"currency"`
	ResultCode  string    `json:"resultCode"`
}

func (w *Workflow) Handle(ctx context.Context, q *db.Queries, event events.Envelope) (WorkflowOutcome, error) {
	switch event.EventType {
	case "payment.authorized", "payment.failed":
		return w.payment(ctx, q, event)
	case "delivery.offer-created":
		return w.offer(ctx, q, event)
	case "restaurant.order-accepted", "restaurant.order-rejected", "restaurant.preparation-started", "restaurant.food-ready", "restaurant.ticket-cancelled":
		return w.kitchen(ctx, q, event)
	case "delivery.driver-assigned", "delivery.order-picked-up", "delivery.started", "delivery.completed", "delivery.failed":
		return w.delivery(ctx, q, event)
	default:
		return Rejected("UNSUPPORTED_WORKFLOW_EVENT"), nil
	}
}

func (w *Workflow) payment(ctx context.Context, q *db.Queries, event events.Envelope) (WorkflowOutcome, error) {
	orderID, err := uuid.Parse(event.OrderID)
	if err != nil || orderID == uuid.Nil {
		return Rejected("INVALID_ORDER_ID"), nil
	}
	var payload paymentOutcome
	if err := json.Unmarshal(event.Payload, &payload); err != nil || payload.AttemptID == uuid.Nil || !safeCode(payload.ResultCode) {
		return Rejected("INVALID_PAYMENT_OUTCOME"), nil
	}
	row, err := q.LockOrder(ctx, orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Deferred("ORDER_MISSING"), nil
	}
	if err != nil {
		return WorkflowOutcome{}, err
	}
	if event.CorrelationID != row.CorrelationID {
		return Rejected("PAYMENT_CORRELATION_MISMATCH"), nil
	}
	if row.Status == string(domain.Draft) {
		return Deferred("CHECKOUT_MISSING"), nil
	}
	if repository.UUID(row.PaymentAttemptID) != payload.AttemptID {
		return Rejected("PAYMENT_ATTEMPT_MISMATCH"), nil
	}
	snapshot, err := q.GetOrderSnapshot(ctx, orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Rejected("ORDER_SNAPSHOT_MISSING"), nil
	}
	if err != nil {
		return WorkflowOutcome{}, err
	}
	if snapshot.TotalMinor != payload.AmountMinor || snapshot.Currency != payload.Currency {
		return Rejected("PAYMENT_TERMS_MISMATCH"), nil
	}
	if row.Status == string(domain.Cancelled) {
		return Applied(), nil
	}
	approved := event.EventType == "payment.authorized"
	if row.Status != string(domain.PaymentPending) {
		// Matching repeated outcomes are already reflected in the workflow. A
		// conflicting fresh decision is retained in diagnostics without reopening it.
		previouslyDeclined := row.Status == string(domain.PaymentFailed)
		if (previouslyDeclined && approved) || (!previouslyDeclined && !approved) {
			return Rejected("CONFLICTING_PAYMENT_DECISION"), nil
		}
		return Applied(), nil
	}
	at, err := w.clock(ctx, q)
	if err != nil {
		return WorkflowOutcome{}, err
	}
	kind := domain.PaymentDeclined
	if approved {
		kind = domain.PaymentAuthorized
	}
	applied, err := repository.ApplyLockedAt(ctx, q, row, domain.Transition{Kind: kind, PaymentAttemptID: payload.AttemptID, CauseEventID: event.EventID, Reason: payload.ResultCode}, at)
	if err != nil {
		return WorkflowOutcome{}, err
	}
	if !applied.Changed {
		return Applied(), nil
	}
	if err := appendPaymentWorkflowEvents(ctx, q, applied, snapshot, event.EventID, payload.ResultCode, at); err != nil {
		return WorkflowOutcome{}, err
	}
	return Applied(), nil
}

func appendPaymentWorkflowEvents(ctx context.Context, q *db.Queries, applied repository.AppliedTransition, snapshot db.OrderSnapshot, cause, reason string, at time.Time) error {
	for ordinal, event := range applied.Events {
		var payload any
		switch event {
		case domain.RestaurantRequested:
			request, err := kitchenHandoff(ctx, q, snapshot)
			if err != nil {
				return err
			}
			payload = request
		case domain.ProgressUpdated:
			payload = progressPayload(applied.State, reason)
		default:
			return domain.ErrInvalidTransition
		}
		if err := AppendOutbox(ctx, q, applied.State, at, cause, int32(ordinal), event, payload); err != nil {
			return err
		}
	}
	return nil
}

type kitchenItem struct {
	FoodID   uuid.UUID       `json:"foodId"`
	Name     string          `json:"name"`
	Quantity int32           `json:"quantity"`
	Options  json.RawMessage `json:"options"`
	Note     string          `json:"note,omitempty"`
}

type kitchenRequest struct {
	RestaurantID   uuid.UUID     `json:"restaurantId"`
	Items          []kitchenItem `json:"items"`
	RestaurantNote string        `json:"restaurantNote,omitempty"`
}

func kitchenHandoff(ctx context.Context, q *db.Queries, snapshot db.OrderSnapshot) (kitchenRequest, error) {
	rows, err := q.ListOrderItems(ctx, snapshot.OrderID)
	if err != nil {
		return kitchenRequest{}, err
	}
	request := kitchenRequest{RestaurantID: snapshot.RestaurantID, RestaurantNote: snapshot.RestaurantNote, Items: make([]kitchenItem, 0, len(rows))}
	for _, item := range rows {
		request.Items = append(request.Items, kitchenItem{FoodID: item.FoodID, Name: item.Name, Quantity: item.Quantity, Options: json.RawMessage(item.Options), Note: item.Note})
	}
	return request, nil
}
