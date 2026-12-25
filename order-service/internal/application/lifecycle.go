package application

import (
	"bytes"
	"context"
	"crypto/sha256"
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

func lockWorkflowOrder(ctx context.Context, q *db.Queries, event events.Envelope) (db.Order, WorkflowOutcome, error) {
	orderID, err := uuid.Parse(event.OrderID)
	if err != nil || orderID == uuid.Nil {
		return db.Order{}, Rejected("INVALID_ORDER_ID"), nil
	}
	row, err := q.LockOrder(ctx, orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return db.Order{}, Deferred("ORDER_MISSING"), nil
	}
	if err != nil {
		return db.Order{}, WorkflowOutcome{}, err
	}
	if row.CorrelationID != event.CorrelationID {
		return row, Rejected("WORKFLOW_CORRELATION_MISMATCH"), nil
	}
	return row, WorkflowOutcome{}, nil
}

// A fresh envelope ID for an already-applied source version must carry the
// same immutable fact. Canonical JSON ignores field ordering and whitespace.
func existingFact(ctx context.Context, q *db.Queries, row db.Order, event events.Envelope, source string) ([]byte, WorkflowOutcome, error) {
	var payload any
	decoder := json.NewDecoder(bytes.NewReader(event.Payload))
	decoder.UseNumber()
	if err := decoder.Decode(&payload); err != nil {
		return nil, Rejected("INVALID_WORKFLOW_PAYLOAD"), nil
	}
	canonical, err := json.Marshal(struct {
		Type, Aggregate, Cause string
		Payload                any
	}{event.EventType, event.AggregateID, event.CausationID, payload})
	if err != nil {
		return nil, WorkflowOutcome{}, err
	}
	digest := sha256.Sum256(canonical)
	fact, err := q.GetWorkflowFact(ctx, db.GetWorkflowFactParams{OrderID: row.ID, SourceKind: source, SourceVersion: event.AggregateVersion})
	if errors.Is(err, pgx.ErrNoRows) {
		return digest[:], WorkflowOutcome{}, nil
	}
	if err != nil {
		return nil, WorkflowOutcome{}, err
	}
	if !bytes.Equal(fact.Fingerprint, digest[:]) {
		return nil, Rejected("WORKFLOW_VERSION_CONFLICT"), nil
	}
	return nil, Applied(), nil
}

func sequence(ctx context.Context, q *db.Queries, row db.Order, event events.Envelope, source string, terminalAck bool) (WorkflowOutcome, error) {
	latest, err := q.LatestWorkflowVersion(ctx, db.LatestWorkflowVersionParams{OrderID: row.ID, SourceKind: source})
	if err != nil {
		return WorkflowOutcome{}, err
	}
	if event.AggregateVersion <= latest {
		return Rejected("STALE_WORKFLOW_VERSION"), nil
	}
	// A cancellation acknowledgment may jump past late kitchen facts that are
	// deliberately absorbed by the terminal Order state.
	if !terminalAck && event.AggregateVersion != latest+1 {
		return Deferred("WORKFLOW_VERSION_MISSING"), nil
	}
	return WorkflowOutcome{}, nil
}

type kitchenFact struct {
	TicketID      uuid.UUID `json:"ticketId"`
	RestaurantID  uuid.UUID `json:"restaurantId"`
	TicketVersion int64     `json:"ticketVersion"`
	Reason        string    `json:"reason,omitempty"`
}

func (w *Workflow) kitchen(ctx context.Context, q *db.Queries, event events.Envelope) (WorkflowOutcome, error) {
	var payload kitchenFact
	if err := json.Unmarshal(event.Payload, &payload); err != nil || payload.TicketID == uuid.Nil || payload.RestaurantID == uuid.Nil || payload.TicketVersion != event.AggregateVersion {
		return Rejected("INVALID_KITCHEN_FACT"), nil
	}
	kind := domain.Trigger(event.EventType)
	if (kind == domain.RestaurantRejectedFact || kind == domain.TicketCancelled) && !safeCode(payload.Reason) {
		return Rejected("INVALID_KITCHEN_REASON"), nil
	}
	switch kind {
	case domain.RestaurantAccepted, domain.RestaurantRejectedFact:
		if payload.TicketVersion != 2 {
			return Rejected("INVALID_KITCHEN_VERSION"), nil
		}
	case domain.PreparationStarted:
		if payload.TicketVersion != 3 {
			return Rejected("INVALID_KITCHEN_VERSION"), nil
		}
	case domain.FoodReady:
		if payload.TicketVersion != 4 {
			return Rejected("INVALID_KITCHEN_VERSION"), nil
		}
	case domain.TicketCancelled:
		if payload.TicketVersion < 3 || payload.TicketVersion > 5 {
			return Rejected("INVALID_KITCHEN_VERSION"), nil
		}
	}
	row, outcome, err := lockWorkflowOrder(ctx, q, event)
	if err != nil || outcome.kind != 0 {
		return outcome, err
	}
	digest, outcome, err := existingFact(ctx, q, row, event, "kitchen")
	if err != nil || outcome.kind != 0 {
		return outcome, err
	}
	state := repository.State(row)
	if state.RestaurantID != uuid.Nil && state.RestaurantID != payload.RestaurantID {
		return Rejected("KITCHEN_RESTAURANT_MISMATCH"), nil
	}
	if state.TicketID != uuid.Nil && state.TicketID != payload.TicketID {
		return Rejected("KITCHEN_TICKET_MISMATCH"), nil
	}
	terminalAck := kind == domain.TicketCancelled && state.Status == domain.DeliveryFailed && state.KitchenCancellationPending
	if state.Status.Terminal() && !terminalAck {
		return Applied(), nil
	}
	if kind == domain.TicketCancelled {
		if !terminalAck {
			return Deferred("KITCHEN_CANCELLATION_MISSING"), nil
		}
		request, err := q.GetWorkflowOutbox(ctx, db.GetWorkflowOutboxParams{AggregateID: row.ID, EventType: string(domain.KitchenCancellationRequested)})
		if errors.Is(err, pgx.ErrNoRows) {
			return Deferred("KITCHEN_CANCELLATION_MISSING"), nil
		}
		if err != nil {
			return WorkflowOutcome{}, err
		}
		if event.CausationID != request.EventID.String() {
			return Rejected("KITCHEN_CANCELLATION_MISMATCH"), nil
		}
		requestEvent, _, err := events.Decode(request.EventBytes)
		if err != nil {
			return WorkflowOutcome{}, err
		}
		var cancelled struct {
			Reason string `json:"reason"`
		}
		if err := json.Unmarshal(requestEvent.Payload, &cancelled); err != nil {
			return WorkflowOutcome{}, err
		}
		if cancelled.Reason != payload.Reason {
			return Rejected("KITCHEN_CANCELLATION_MISMATCH"), nil
		}
	}
	if outcome, err := sequence(ctx, q, row, event, "kitchen", terminalAck); err != nil || outcome.kind != 0 {
		return outcome, err
	}
	transition := domain.Transition{Kind: kind, TicketID: payload.TicketID, CauseEventID: event.EventID, Reason: payload.Reason}
	return w.applyLifecycle(ctx, q, row, event, transition, "kitchen", payload.TicketID, uuid.Nil, digest, "")
}

type offerFact struct {
	OfferID         uuid.UUID `json:"offerId"`
	DriverID        uuid.UUID `json:"driverId"`
	PickupZone      string    `json:"pickupZone"`
	DestinationZone string    `json:"destinationZone"`
	ExpiresAt       time.Time `json:"expiresAt"`
}

func (w *Workflow) offer(ctx context.Context, q *db.Queries, event events.Envelope) (WorkflowOutcome, error) {
	var payload offerFact
	if err := json.Unmarshal(event.Payload, &payload); err != nil || payload.OfferID == uuid.Nil || payload.DriverID == uuid.Nil || event.AggregateVersion != 1 || payload.ExpiresAt.IsZero() || !payload.ExpiresAt.After(event.OccurredAt) {
		return Rejected("INVALID_DELIVERY_OFFER"), nil
	}
	row, outcome, err := lockWorkflowOrder(ctx, q, event)
	if err != nil || outcome.kind != 0 {
		return outcome, err
	}
	if domain.Status(row.Status).Terminal() {
		return Applied(), nil
	}
	request, err := q.GetWorkflowOutbox(ctx, db.GetWorkflowOutboxParams{AggregateID: row.ID, EventType: string(domain.DeliveryRequested)})
	if errors.Is(err, pgx.ErrNoRows) {
		return Deferred("DELIVERY_REQUEST_MISSING"), nil
	}
	if err != nil {
		return WorkflowOutcome{}, err
	}
	if event.CausationID != request.EventID.String() {
		return Rejected("DELIVERY_REQUEST_MISMATCH"), nil
	}
	snapshot, err := q.GetOrderSnapshot(ctx, row.ID)
	if err != nil {
		return WorkflowOutcome{}, err
	}
	if payload.PickupZone != snapshot.PickupZone || payload.DestinationZone != snapshot.DestinationZone {
		return Rejected("DELIVERY_ZONE_MISMATCH"), nil
	}
	existing, err := q.GetDeliveryOfferIdentity(ctx, payload.OfferID)
	if err == nil {
		if existing.OrderID != row.ID || existing.DriverID != payload.DriverID || existing.RequestEventID != request.EventID || existing.PickupZone != payload.PickupZone || existing.DestinationZone != payload.DestinationZone || !existing.ExpiresAt.Time.Equal(payload.ExpiresAt) {
			return Rejected("DELIVERY_OFFER_CONFLICT"), nil
		}
		return Applied(), nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return WorkflowOutcome{}, err
	}
	err = q.InsertDeliveryOfferLink(ctx, db.InsertDeliveryOfferLinkParams{EventID: event.EventID, OrderID: row.ID, OfferID: payload.OfferID, DriverID: payload.DriverID, RequestEventID: request.EventID, PickupZone: payload.PickupZone, DestinationZone: payload.DestinationZone, ExpiresAt: repository.Timestamp(payload.ExpiresAt)})
	if err != nil {
		return WorkflowOutcome{}, err
	}
	return Applied(), nil
}

type deliveryFact struct {
	DeliveryID      uuid.UUID `json:"deliveryId"`
	AssignmentID    uuid.UUID `json:"assignmentId"`
	DriverID        uuid.UUID `json:"driverId"`
	DeliveryVersion int64     `json:"deliveryVersion"`
	Stage           string    `json:"stage"`
	Reason          string    `json:"reason"`
	PickupOccurred  bool      `json:"pickupOccurred"`
}

func deliveryFactVersion(kind domain.Trigger, p deliveryFact) int64 {
	switch kind {
	case domain.DriverAssigned:
		if p.AssignmentID != uuid.Nil && p.DriverID != uuid.Nil {
			return 2
		}
	case domain.PickedUpFact:
		if p.DeliveryVersion == 3 && p.AssignmentID != uuid.Nil && p.DriverID != uuid.Nil {
			return 3
		}
	case domain.DeliveryStarted:
		if p.DeliveryVersion == 4 && p.AssignmentID != uuid.Nil && p.DriverID != uuid.Nil {
			return 4
		}
	case domain.DeliveryCompleted:
		if p.DeliveryVersion == 5 && p.AssignmentID != uuid.Nil && p.DriverID != uuid.Nil {
			return 5
		}
	case domain.DeliveryFailedFact:
		if !safeCode(p.Reason) {
			return 0
		}
		switch p.Stage {
		case "WAITING_FOR_DRIVER":
			if p.AssignmentID == uuid.Nil && !p.PickupOccurred && p.Reason == "NO_DRIVER" {
				return 2
			}
		case "DRIVER_ASSIGNED":
			if p.AssignmentID != uuid.Nil && !p.PickupOccurred && p.Reason != "NO_DRIVER" {
				return 3
			}
		case "PICKED_UP":
			if p.AssignmentID != uuid.Nil && p.PickupOccurred && p.Reason != "NO_DRIVER" {
				return 4
			}
		case "DELIVERING":
			if p.AssignmentID != uuid.Nil && p.PickupOccurred && p.Reason != "NO_DRIVER" {
				return 5
			}
		}
	}
	return 0
}

func (w *Workflow) delivery(ctx context.Context, q *db.Queries, event events.Envelope) (WorkflowOutcome, error) {
	var payload deliveryFact
	kind := domain.Trigger(event.EventType)
	if err := json.Unmarshal(event.Payload, &payload); err != nil || payload.DeliveryID == uuid.Nil || deliveryFactVersion(kind, payload) != event.AggregateVersion {
		return Rejected("INVALID_DELIVERY_FACT"), nil
	}
	row, outcome, err := lockWorkflowOrder(ctx, q, event)
	if err != nil || outcome.kind != 0 {
		return outcome, err
	}
	digest, outcome, err := existingFact(ctx, q, row, event, "delivery")
	if err != nil || outcome.kind != 0 {
		return outcome, err
	}
	state := repository.State(row)
	if state.DeliveryID != uuid.Nil && state.DeliveryID != payload.DeliveryID {
		return Rejected("DELIVERY_ID_MISMATCH"), nil
	}
	if state.AssignmentID != uuid.Nil && state.AssignmentID != payload.AssignmentID {
		return Rejected("DELIVERY_ASSIGNMENT_MISMATCH"), nil
	}
	if state.Status.Terminal() {
		return Applied(), nil
	}
	// Every delivery fact depends on the request. First assignment binds via a
	// verified offer fact, and waiting-stage failure binds directly to request.
	request, err := q.GetWorkflowOutbox(ctx, db.GetWorkflowOutboxParams{AggregateID: row.ID, EventType: string(domain.DeliveryRequested)})
	if errors.Is(err, pgx.ErrNoRows) {
		return Deferred("DELIVERY_REQUEST_MISSING"), nil
	}
	if err != nil {
		return WorkflowOutcome{}, err
	}
	if kind == domain.DriverAssigned {
		link, err := q.GetDeliveryOfferLink(ctx, event.CausationID)
		if errors.Is(err, pgx.ErrNoRows) {
			return Deferred("DELIVERY_OFFER_MISSING"), nil
		}
		if err != nil {
			return WorkflowOutcome{}, err
		}
		if link.OrderID != row.ID || link.RequestEventID != request.EventID || link.DriverID != payload.DriverID || !event.OccurredAt.Before(link.ExpiresAt.Time) {
			return Rejected("DELIVERY_OFFER_MISMATCH"), nil
		}
	} else if kind == domain.DeliveryFailedFact && payload.Stage == "WAITING_FOR_DRIVER" {
		if event.CausationID != request.EventID.String() {
			return Rejected("DELIVERY_REQUEST_MISMATCH"), nil
		}
	} else {
		if state.AssignmentID == uuid.Nil {
			return Deferred("DELIVERY_ASSIGNMENT_MISSING"), nil
		}
		assigned, err := q.GetWorkflowFact(ctx, db.GetWorkflowFactParams{OrderID: row.ID, SourceKind: "delivery", SourceVersion: 2})
		if errors.Is(err, pgx.ErrNoRows) {
			return Deferred("DELIVERY_ASSIGNMENT_MISSING"), nil
		}
		if err != nil {
			return WorkflowOutcome{}, err
		}
		if payload.DriverID != uuid.Nil && repository.UUID(assigned.DriverID) != payload.DriverID {
			return Rejected("DELIVERY_DRIVER_MISMATCH"), nil
		}
		// A pre-pickup failure may precede the driver's receipt of a grant.
		// Its direct cause is the current assignment event in that case.
		beforeGrantFailure := kind == domain.DeliveryFailedFact && payload.Stage == "DRIVER_ASSIGNED" && event.CausationID == assigned.EventID
		if !beforeGrantFailure {
			grant, err := q.GetWorkflowOutbox(ctx, db.GetWorkflowOutboxParams{AggregateID: row.ID, EventType: string(domain.PickupAuthorized)})
			if errors.Is(err, pgx.ErrNoRows) {
				return Deferred("PICKUP_GRANT_MISSING"), nil
			}
			if err != nil {
				return WorkflowOutcome{}, err
			}
			if event.CausationID != grant.EventID.String() {
				return Rejected("PICKUP_GRANT_MISMATCH"), nil
			}
		}
	}
	if outcome, err := sequence(ctx, q, row, event, "delivery", false); err != nil || outcome.kind != 0 {
		return outcome, err
	}
	if kind == domain.DeliveryFailedFact && string(state.DeliveryStatus) != payload.Stage {
		return Rejected("DELIVERY_FAILURE_STAGE_MISMATCH"), nil
	}
	transition := domain.Transition{Kind: kind, DeliveryID: payload.DeliveryID, AssignmentID: payload.AssignmentID, CauseEventID: event.EventID, Reason: payload.Reason, PickupOccurred: payload.PickupOccurred}
	return w.applyLifecycle(ctx, q, row, event, transition, "delivery", payload.DeliveryID, payload.DriverID, digest, payload.Stage)
}

func (w *Workflow) applyLifecycle(ctx context.Context, q *db.Queries, row db.Order, event events.Envelope, transition domain.Transition, source string, aggregate, driver uuid.UUID, digest []byte, stage string) (WorkflowOutcome, error) {
	at, err := w.clock(ctx, q)
	if err != nil {
		return WorkflowOutcome{}, err
	}
	applied, err := repository.ApplyLockedAt(ctx, q, row, transition, at)
	if errors.Is(err, domain.ErrMissingPredecessor) {
		return Deferred("WORKFLOW_PREDECESSOR_MISSING"), nil
	}
	if errors.Is(err, domain.ErrInvalidTransition) {
		return Rejected("INVALID_WORKFLOW_TRANSITION"), nil
	}
	if err != nil {
		return WorkflowOutcome{}, err
	}
	if !applied.Changed {
		return Applied(), nil
	}
	if err := q.InsertWorkflowFact(ctx, db.InsertWorkflowFactParams{OrderID: row.ID, SourceKind: source, SourceVersion: event.AggregateVersion, AggregateID: aggregate, EventType: event.EventType, EventID: event.EventID, Fingerprint: digest, DriverID: repository.NullableUUID(driver)}); err != nil {
		return WorkflowOutcome{}, err
	}
	if applied.State.ReviewRequired && transition.Kind == domain.DeliveryFailedFact {
		if err := q.InsertOrderReview(ctx, db.InsertOrderReviewParams{OrderID: row.ID, DeliveryID: transition.DeliveryID, AssignmentID: transition.AssignmentID, Stage: stage, Reason: transition.Reason, EventID: event.EventID, RecordedAt: repository.Timestamp(at)}); err != nil {
			return WorkflowOutcome{}, err
		}
	}
	if err := advanceSaga(ctx, q, row.ID, transition.Kind, event.EventID, at); err != nil {
		return WorkflowOutcome{}, err
	}
	if err := appendLifecycleEvents(ctx, q, applied, event.EventID, transition.Reason, at); err != nil {
		return WorkflowOutcome{}, err
	}
	return Applied(), nil
}

func appendLifecycleEvents(ctx context.Context, q *db.Queries, applied repository.AppliedTransition, cause, reason string, at time.Time) error {
	state := applied.State
	for ordinal, kind := range applied.Events {
		var payload any
		switch kind {
		case domain.DeliveryRequested:
			snapshot, err := q.GetOrderSnapshot(ctx, state.ID)
			if err != nil {
				return err
			}
			payload = map[string]any{"pickupId": snapshot.PickupID, "pickupZone": snapshot.PickupZone, "destinationZone": snapshot.DestinationZone, "routeVersion": snapshot.RouteVersion, "deliveryRef": snapshot.DeliveryRef}
		case domain.PickupAuthorized:
			payload = map[string]any{"deliveryId": state.DeliveryID, "assignmentId": state.AssignmentID}
		case domain.KitchenCancellationRequested:
			payload = map[string]any{"restaurantId": state.RestaurantID, "ticketId": state.TicketID, "reason": reason}
		case domain.OrderDelivered:
			rows, err := q.ListOrderItems(ctx, state.ID)
			if err != nil {
				return err
			}
			type item struct {
				FoodID   uuid.UUID `json:"foodId"`
				Quantity int32     `json:"quantity"`
			}
			items := make([]item, 0, len(rows))
			for _, row := range rows {
				items = append(items, item{FoodID: row.FoodID, Quantity: row.Quantity})
			}
			payload = map[string]any{"restaurantId": state.RestaurantID, "items": items}
		case domain.ProgressUpdated:
			payload = progressPayload(state, reason)
		default:
			return domain.ErrInvalidTransition
		}
		if err := AppendOutbox(ctx, q, state, at, cause, int32(ordinal), kind, payload); err != nil {
			return err
		}
	}
	return nil
}

func advanceSaga(ctx context.Context, q *db.Queries, order uuid.UUID, kind domain.Trigger, eventID string, at time.Time) error {
	resolution := repository.NullableText(eventID)
	var step string
	switch kind {
	case domain.RestaurantAccepted, domain.RestaurantRejectedFact:
		step = "TICKET"
	case domain.PreparationStarted:
		step = "PREPARATION"
	case domain.FoodReady:
		step = "READINESS"
	case domain.DriverAssigned:
		step = "DISPATCH"
	case domain.PickedUpFact:
		step = "PICKUP"
	case domain.TicketCancelled:
		step = "CANCELLATION"
	case domain.DeliveryFailedFact:
		return q.EndFailedSagaSteps(ctx, db.EndFailedSagaStepsParams{OrderID: order, ResolutionEventID: resolution})
	default:
		return nil
	}
	if err := q.ResolveSagaStep(ctx, db.ResolveSagaStepParams{OrderID: order, Step: step, ResolutionEventID: resolution}); err != nil {
		return err
	}
	if kind == domain.RestaurantAccepted {
		return q.OpenKitchenStages(ctx, db.OpenKitchenStagesParams{OrderID: order, NextCheckAt: repository.Timestamp(at.Add(30 * time.Second))})
	}
	return nil
}
