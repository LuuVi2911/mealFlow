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
	"github.com/LuuVi2911/mealFlow/payment-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Decisions struct {
	store   *repository.Store
	fixture domain.Fixture
}

func NewDecisions(store *repository.Store, fixture domain.Fixture) *Decisions {
	return &Decisions{store: store, fixture: fixture}
}

func (s *Decisions) Consume(ctx context.Context, record domain.BrokerRecord) error {
	if record.Topic == "" || record.Partition < 0 || record.Offset < 0 {
		return errors.New("invalid broker coordinates")
	}
	event, route, err := events.Decode(record.Value)
	if err != nil {
		return s.store.WithTx(ctx, func(q *db.Queries) error { return diagnose(ctx, q, record, "INVALID_EVENT") })
	}
	if route.Topic != record.Topic || event.PartitionKey != string(record.Key) {
		return s.store.WithTx(ctx, func(q *db.Queries) error { return diagnose(ctx, q, record, "INVALID_ROUTE") })
	}
	if event.EventType != "order.payment-requested" || route.Consumer != "payment-service" {
		return nil
	}
	fingerprint := sha256.Sum256(record.Value)
	return s.store.WithTransaction(ctx, func(tx pgx.Tx) error {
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
		result, err := s.attempt(ctx, tx, event)
		if err != nil || result == "APPLIED" || result == "SATISFIED" {
			return err
		}
		return diagnose(ctx, q, record, result)
	})
}

func (s *Decisions) decide(ctx context.Context, q *db.Queries, event events.Envelope) error {
	orderID, err := uuid.Parse(event.OrderID)
	if err != nil || orderID == uuid.Nil {
		return decisionResult("INVALID_ORDER_ID")
	}
	var request domain.PaymentRequest
	if err := json.Unmarshal(event.Payload, &request); err != nil || !request.Valid() {
		return decisionResult("INVALID_PAYMENT_REQUEST")
	}
	at, err := q.DatabaseClock(ctx)
	if err != nil {
		return err
	}
	payment, err := q.ClaimPayment(ctx, db.ClaimPaymentParams{ID: uuid.New(), OrderID: orderID, AttemptID: request.AttemptID, CorrelationID: event.CorrelationID, CreatedAt: at})
	if errors.Is(err, pgx.ErrNoRows) {
		return checkExisting(ctx, q, event, orderID, request)
	}
	if err != nil {
		return err
	}
	decision := s.fixture.Decision(orderID)
	return persistDecision(ctx, q, payment, event, request, decision)
}

func checkExisting(ctx context.Context, q *db.Queries, event events.Envelope, orderID uuid.UUID, request domain.PaymentRequest) error {
	// A uniqueness conflict waits for the winner's transaction. The next
	// READ COMMITTED statement sees the immutable payment and attempt together.
	existing, err := q.FindPaymentIdentities(ctx, db.FindPaymentIdentitiesParams{OrderID: orderID, AttemptID: request.AttemptID})
	if err != nil {
		return err
	}
	if len(existing) != 1 || existing[0].OrderID != orderID || existing[0].AttemptID != request.AttemptID || existing[0].CorrelationID != event.CorrelationID {
		return decisionResult("PAYMENT_IDENTITY_CONFLICT")
	}
	attempt, err := q.GetPaymentAttempt(ctx, existing[0].ID)
	if err != nil {
		return fmt.Errorf("load committed payment attempt: %w", err)
	}
	if attempt.AmountMinor != request.AmountMinor || attempt.Currency != request.Currency {
		return decisionResult("PAYMENT_TERMS_MISMATCH")
	}
	return decisionResult("SATISFIED")
}

func persistDecision(ctx context.Context, q *db.Queries, payment db.Payment, requestEvent events.Envelope, request domain.PaymentRequest, decision domain.Decision) error {
	eventID := uuid.New()
	payload, err := json.Marshal(struct {
		PaymentID   uuid.UUID `json:"paymentId"`
		AttemptID   uuid.UUID `json:"attemptId"`
		AmountMinor int64     `json:"amountMinor"`
		Currency    string    `json:"currency"`
		ResultCode  string    `json:"resultCode"`
	}{payment.ID, request.AttemptID, request.AmountMinor, request.Currency, decision.ResultCode()})
	if err != nil {
		return err
	}
	event := events.Envelope{
		EventID: eventID.String(), EventType: decision.EventType(), EventVersion: 1, OccurredAt: payment.CreatedAt.Time.UTC(),
		Producer: "payment-service", AggregateID: payment.ID.String(), AggregateVersion: 1,
		OrderID: payment.OrderID.String(), PartitionKey: payment.OrderID.String(), CorrelationID: payment.CorrelationID, CausationID: requestEvent.EventID, Payload: payload,
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if _, _, err := events.Decode(raw); err != nil {
		return fmt.Errorf("validate payment outcome: %w", err)
	}
	if err := q.InsertOutbox(ctx, db.InsertOutboxParams{EventID: eventID, Topic: events.PaymentTopic, PartitionKey: event.PartitionKey, AggregateID: payment.ID, OrderID: payment.OrderID, AggregateVersion: 1, Ordinal: 0, EventBytes: raw}); err != nil {
		return err
	}
	return q.InsertPaymentAttempt(ctx, db.InsertPaymentAttemptParams{
		ID: request.AttemptID, PaymentID: payment.ID, AmountMinor: request.AmountMinor, Currency: request.Currency,
		Decision: string(decision), ResultCode: decision.ResultCode(), RequestEventID: requestEvent.EventID, OutcomeEventID: eventID, DecidedAt: payment.CreatedAt,
	})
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
	if reason == "RETRYABLE_HANDLER" {
		disposition = "PENDING"
		at, err := q.DatabaseClock(ctx)
		if err != nil {
			return err
		}
		next = retryAt(at.Time, 1)
	}
	return q.InsertDiagnostic(ctx, db.InsertDiagnosticParams{
		CorrelationID: repository.NullableText(identity.CorrelationID), Disposition: disposition, NextAttemptAt: repository.Timestamp(next),
		Topic: record.Topic, Partition: record.Partition, OffsetNo: record.Offset, EventID: repository.NullableText(identity.EventID), OrderID: repository.NullableText(identity.OrderID), Reason: reason, EventKey: record.Key, EventBytes: value, EventHeaders: rawHeaders, BrokerTimestamp: repository.Timestamp(record.Timestamp)})
}
