package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type KitchenClock func(context.Context, *db.Queries) (time.Time, error)

type Kitchen struct {
	store *repository.Store
	clock KitchenClock
}

func NewKitchen(store *repository.Store, clock KitchenClock) *Kitchen {
	if clock == nil {
		clock = func(ctx context.Context, q *db.Queries) (time.Time, error) {
			at, err := q.KitchenDatabaseClock(ctx)
			return at.Time.UTC(), err
		}
	}
	return &Kitchen{store: store, clock: clock}
}

func (k *Kitchen) Consume(ctx context.Context, record domain.BrokerRecord) error {
	if record.Topic == "" || record.Partition < 0 || record.Offset < 0 {
		return errors.New("invalid broker coordinates")
	}
	event, route, err := events.Decode(record.Value)
	if err != nil {
		return k.store.WithTx(ctx, func(q *db.Queries) error { return diagnoseKitchen(ctx, q, record, "INVALID_EVENT") })
	}
	if route.Topic != record.Topic || event.PartitionKey != string(record.Key) {
		return k.store.WithTx(ctx, func(q *db.Queries) error { return diagnoseKitchen(ctx, q, record, "INVALID_ROUTE") })
	}
	if (event.EventType != "order.restaurant-requested" && event.EventType != "order.kitchen-cancellation-requested") || route.Consumer != "restaurant-service" {
		return nil
	}
	fingerprint := sha256.Sum256(record.Value)
	return k.store.WithTransaction(ctx, func(tx pgx.Tx) error {
		q := db.New(tx)
		_, err := q.ClaimKitchenReceipt(ctx, db.ClaimKitchenReceiptParams{EventID: event.EventID, Fingerprint: fingerprint[:]})
		if errors.Is(err, pgx.ErrNoRows) {
			receipt, err := q.GetKitchenReceipt(ctx, event.EventID)
			if err != nil {
				return err
			}
			if !bytes.Equal(receipt.Fingerprint, fingerprint[:]) {
				return diagnoseKitchen(ctx, q, record, "EVENT_ID_CONFLICT")
			}
			return nil
		}
		if err != nil {
			return err
		}
		result, err := k.attempt(ctx, tx, event)
		if err != nil || result == "APPLIED" || result == "SATISFIED" {
			return err
		}
		return diagnoseKitchen(ctx, q, record, result)
	})
}

func (k *Kitchen) intake(ctx context.Context, q *db.Queries, event events.Envelope) error {
	orderID, err := uuid.Parse(event.OrderID)
	if err != nil || orderID == uuid.Nil {
		return decisionResult("INVALID_ORDER_ID")
	}
	var request domain.KitchenRequest
	if err := json.Unmarshal(event.Payload, &request); err != nil || !request.Valid() {
		return decisionResult("INVALID_KITCHEN_REQUEST")
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return err
	}
	terms := sha256.Sum256(raw)
	owner, err := q.GetRestaurantOwner(ctx, request.RestaurantID)
	if errors.Is(err, pgx.ErrNoRows) {
		return decisionResult("RESTAURANT_NOT_FOUND")
	}
	if err != nil {
		return err
	}
	at, err := k.clock(ctx, q)
	if err != nil {
		return err
	}
	ticket, err := q.ClaimTicket(ctx, db.ClaimTicketParams{
		ID: uuid.New(), OrderID: orderID, RestaurantID: request.RestaurantID, OwnerUserID: owner, RestaurantNote: request.RestaurantNote,
		CreatedAt: repository.Timestamp(at), ResponseDeadline: repository.Timestamp(at.Add(domain.TicketLifetime)),
		CorrelationID: event.CorrelationID, RequestEventID: event.EventID, TermsFingerprint: terms[:],
	})
	if errors.Is(err, pgx.ErrNoRows) {
		existing, err := q.GetTicketByOrder(ctx, orderID)
		if err != nil {
			return err
		}
		if existing.RestaurantID != request.RestaurantID || existing.CorrelationID != event.CorrelationID || !bytes.Equal(existing.TermsFingerprint, terms[:]) {
			return decisionResult("KITCHEN_REQUEST_CONFLICT")
		}
		return decisionResult("SATISFIED")
	}
	if err != nil {
		return err
	}
	if err := q.WakeCancellations(ctx, repository.NullableText(event.OrderID)); err != nil {
		return err
	}
	for index, item := range request.Items {
		options, err := json.Marshal(item.Options)
		if err != nil {
			return err
		}
		if err := q.InsertTicketItem(ctx, db.InsertTicketItemParams{TicketID: ticket.ID, LineNo: int32(index + 1), FoodID: item.FoodID, Name: item.Name, Quantity: item.Quantity, Options: options, Note: item.Note}); err != nil {
			return err
		}
	}
	return appendTicketEvent(ctx, q, ticket, "restaurant.ticket-created", event.EventID, at, map[string]any{"ticketId": ticket.ID, "restaurantId": ticket.RestaurantID, "ownerUserId": ticket.OwnerUserID, "responseDeadline": ticket.ResponseDeadline.Time.UTC()})
}

func appendTicketEvent(ctx context.Context, q *db.Queries, ticket db.RestaurantOrder, eventType, cause string, at time.Time, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	id := uuid.New()
	envelope := events.Envelope{
		EventID: id.String(), EventType: eventType, EventVersion: 1, OccurredAt: at.UTC(), Producer: "restaurant-service",
		AggregateID: ticket.ID.String(), AggregateVersion: ticket.Version, OrderID: ticket.OrderID.String(), PartitionKey: ticket.OrderID.String(),
		CorrelationID: ticket.CorrelationID, CausationID: cause, Payload: body,
	}
	raw, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	if _, _, err := events.Decode(raw); err != nil {
		return fmt.Errorf("validate kitchen event: %w", err)
	}
	return q.AddOutboxEvent(ctx, db.AddOutboxEventParams{EventID: id, Topic: events.RestaurantTopic, PartitionKey: envelope.PartitionKey, AggregateID: ticket.ID, AggregateKind: "ticket", AggregateVersion: ticket.Version, Ordinal: 0, EventBytes: raw})
}

func diagnoseKitchen(ctx context.Context, q *db.Queries, record domain.BrokerRecord, reason string) error {

	var identity struct {
		CorrelationID string `json:"correlationId"`
		EventID       string `json:"eventId"`
		OrderID       string `json:"orderId"`
	}
	if err := json.Unmarshal(record.Value, &identity); err != nil {
		identity.EventID = ""
		identity.OrderID = ""
		identity.CorrelationID = ""
	}
	headers := record.Headers
	if headers == nil {
		headers = []domain.BrokerHeader{}
	}
	rawHeaders, err := json.Marshal(headers)
	if err != nil {
		return err
	}
	value := record.Value
	if value == nil {
		value = []byte{}
	}
	disposition := "QUARANTINED"
	var next time.Time
	if retryable(reason) {
		disposition = "PENDING"
		at, err := q.KitchenDatabaseClock(ctx)
		if err != nil {
			return err
		}
		next = retryAt(at.Time, 1)
	}
	return q.InsertKitchenDiagnostic(ctx, db.InsertKitchenDiagnosticParams{
		Dependency: repository.NullableText(reason), CorrelationID: repository.NullableText(identity.CorrelationID), Disposition: disposition, NextAttemptAt: repository.Timestamp(next),
		Topic: record.Topic, Partition: record.Partition, OffsetNo: record.Offset, EventID: repository.NullableText(identity.EventID), OrderID: repository.NullableText(identity.OrderID), Reason: reason, EventKey: record.Key, EventBytes: value, EventHeaders: rawHeaders, BrokerTimestamp: repository.Timestamp(record.Timestamp)})
}
