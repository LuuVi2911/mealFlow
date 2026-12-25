package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Intake struct {
	store *repository.Store
	clock Clock
}

func NewIntake(store *repository.Store, clock Clock) *Intake {
	if clock == nil {
		clock = databaseClock
	}
	return &Intake{store: store, clock: clock}
}

func (i *Intake) Consume(ctx context.Context, record domain.BrokerRecord) error {
	if record.Topic == "" || record.Partition < 0 || record.Offset < 0 {
		return errors.New("invalid broker coordinates")
	}
	event, route, err := events.Decode(record.Value)
	if err != nil {
		return i.store.WithTx(ctx, func(q *db.Queries) error { return diagnose(ctx, q, record, "INVALID_EVENT") })
	}
	if route.Topic != record.Topic || event.PartitionKey != string(record.Key) {
		return i.store.WithTx(ctx, func(q *db.Queries) error { return diagnose(ctx, q, record, "INVALID_ROUTE") })
	}
	if (event.EventType != "order.delivery-requested" && event.EventType != "order.pickup-authorized") || route.Consumer != "delivery-service" {
		return nil
	}
	fingerprint := sha256.Sum256(record.Value)
	return i.store.WithTransaction(ctx, func(tx pgx.Tx) error {
		q := db.New(tx)
		_, err := q.ClaimReceipt(ctx, db.ClaimReceiptParams{EventID: event.EventID, Fingerprint: fingerprint[:]})
		if errors.Is(err, pgx.ErrNoRows) {
			receipt, err := q.GetReceipt(ctx, event.EventID)
			if err != nil {
				return err
			}
			if !bytes.Equal(receipt.Fingerprint, fingerprint[:]) {
				return diagnose(ctx, q, record, "EVENT_ID_CONFLICT")
			}
			return nil
		}
		if err != nil {
			return err
		}
		result, err := i.attempt(ctx, tx, event)
		if err != nil || result == "APPLIED" || result == "SATISFIED" {
			return err
		}
		return diagnose(ctx, q, record, result)
	})
}

func (i *Intake) intake(ctx context.Context, q *db.Queries, event events.Envelope) error {
	orderID, err := uuid.Parse(event.OrderID)
	if err != nil || orderID == uuid.Nil {
		return decisionResult("INVALID_ORDER_ID")
	}
	var request domain.DeliveryRequest
	if err := json.Unmarshal(event.Payload, &request); err != nil || !request.Valid() {
		return decisionResult("INVALID_DELIVERY_REQUEST")
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return err
	}
	terms := sha256.Sum256(raw)
	at, err := i.clock(ctx, q)
	if err != nil {
		return err
	}
	delivery, err := q.ClaimDelivery(ctx, db.ClaimDeliveryParams{
		ID: uuid.New(), OrderID: orderID, DeliveryRef: request.DeliveryRef, PickupID: request.PickupID, PickupZone: request.PickupZone, DestinationZone: request.DestinationZone,
		RouteVersion: request.RouteVersion, CreatedAt: repository.Timestamp(at), DispatchDeadline: repository.Timestamp(at.Add(domain.DispatchLifetime)),
		CorrelationID: event.CorrelationID, RequestEventID: event.EventID, TermsFingerprint: terms[:],
	})
	if errors.Is(err, pgx.ErrNoRows) {
		existing, err := q.FindDeliveryIdentities(ctx, db.FindDeliveryIdentitiesParams{OrderID: orderID, DeliveryRef: request.DeliveryRef})
		if err != nil {
			return err
		}
		if len(existing) != 1 || existing[0].OrderID != orderID || existing[0].DeliveryRef != request.DeliveryRef || existing[0].CorrelationID != event.CorrelationID || !bytes.Equal(existing[0].TermsFingerprint, terms[:]) {
			return decisionResult("DELIVERY_REQUEST_CONFLICT")
		}
		return decisionResult("SATISFIED")
	}
	if err != nil {
		return err
	}
	return q.InsertDeliveryHistory(ctx, db.InsertDeliveryHistoryParams{DeliveryID: delivery.ID, Version: delivery.Version, Status: delivery.Status, CauseEventID: event.EventID, Reason: "", OccurredAt: delivery.CreatedAt})
}

func diagnose(ctx context.Context, q *db.Queries, record domain.BrokerRecord, reason string) error {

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
		at, err := q.DatabaseClock(ctx)
		if err != nil {
			return err
		}
		next = retryAt(at.Time, 1)
	}
	return q.InsertDiagnostic(ctx, db.InsertDiagnosticParams{
		Dependency: repository.NullableText(reason), CorrelationID: repository.NullableText(identity.CorrelationID), Disposition: disposition, NextAttemptAt: repository.Timestamp(next),
		Topic: record.Topic, Partition: record.Partition, OffsetNo: record.Offset, EventID: repository.NullableText(identity.EventID), OrderID: repository.NullableText(identity.OrderID), Reason: reason, EventKey: record.Key, EventBytes: value, EventHeaders: rawHeaders, BrokerTimestamp: repository.Timestamp(record.Timestamp)})
}
