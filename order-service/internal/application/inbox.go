package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type disposition uint8

const (
	outcomeApplied disposition = iota + 1
	outcomeDeferred
	outcomeRejected
)

type WorkflowOutcome struct {
	kind   disposition
	detail string
}

func Applied() WorkflowOutcome { return WorkflowOutcome{kind: outcomeApplied} }
func Deferred(dependency string) WorkflowOutcome {
	return WorkflowOutcome{kind: outcomeDeferred, detail: dependency}
}
func Rejected(reason string) WorkflowOutcome {
	return WorkflowOutcome{kind: outcomeRejected, detail: reason}
}

type WorkflowHandler func(context.Context, *db.Queries, events.Envelope) (WorkflowOutcome, error)

type ReplayPolicy struct {
	MaxAttempts int32
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

func DefaultReplayPolicy() ReplayPolicy {
	return ReplayPolicy{MaxAttempts: 8, BaseDelay: 250 * time.Millisecond, MaxDelay: 10 * time.Second}
}

type Inbox struct {
	store   *repository.Store
	name    string
	handler WorkflowHandler
	policy  ReplayPolicy
	clock   Clock
}

func NewInbox(store *repository.Store, name string, handler WorkflowHandler, policy ReplayPolicy, clock Clock) (*Inbox, error) {
	if store == nil || name == "" || handler == nil || policy.MaxAttempts < 1 || policy.BaseDelay <= 0 || policy.MaxDelay < policy.BaseDelay {
		return nil, errors.New("invalid workflow inbox configuration")
	}
	if clock == nil {
		clock = func(ctx context.Context, q *db.Queries) (time.Time, error) {
			at, err := q.DatabaseClock(ctx)
			return at.Time.UTC(), err
		}
	}
	return &Inbox{store: store, name: name, handler: handler, policy: policy, clock: clock}, nil
}

var errConflictingEvent = errors.New("conflicting workflow event identity")

func (i *Inbox) claim(ctx context.Context, q *db.Queries, id string, raw []byte) (bool, error) {
	_, err := q.ClaimReceipt(ctx, db.ClaimReceiptParams{ConsumerName: i.name, EventID: id, Raw: raw})
	if !errors.Is(err, pgx.ErrNoRows) {
		return err == nil, err
	}
	conflict, err := q.ReceiptConflict(ctx, db.ReceiptConflictParams{ConsumerName: i.name, EventID: id, Raw: raw})
	if err != nil {
		return false, err
	}
	if conflict {
		return false, errConflictingEvent
	}
	return false, nil
}

// Consume only acknowledges a validated event once the receipt and effect,
// pending work or diagnostic are committed. Unrelated valid events are ignored
// because service topics also contain facts for other consumers.
func (i *Inbox) Consume(ctx context.Context, record domain.BrokerRecord) error {
	if record.Topic == "" || record.Partition < 0 || record.Offset < 0 {
		return errors.New("invalid broker coordinates")
	}
	envelope, route, err := events.Decode(record.Value)
	if err != nil {
		return i.diagnose(ctx, record, "INVALID_EVENT")
	}
	if route.Topic != record.Topic || envelope.PartitionKey != string(record.Key) {
		return i.diagnose(ctx, record, "INVALID_ROUTE")
	}
	if !orderWorkflowEvent(envelope, route) {
		return nil
	}
	return i.store.WithTransaction(ctx, func(tx pgx.Tx) error {
		q := db.New(tx)
		fresh, err := i.claim(ctx, q, envelope.EventID, record.Value)
		if errors.Is(err, errConflictingEvent) {
			return i.recordDiagnostic(ctx, q, record, "EVENT_ID_CONFLICT")
		}
		if err != nil || !fresh {
			return err
		}
		outcome, err := i.runHandler(ctx, tx, envelope)
		if err != nil {
			return err
		}
		switch outcome.kind {
		case outcomeApplied:
			return nil
		case outcomeRejected:
			return i.recordDiagnostic(ctx, q, record, outcome.detail)
		case outcomeDeferred:
			orderID, err := uuid.Parse(envelope.OrderID)
			if err != nil || orderID == uuid.Nil {
				return i.recordDiagnostic(ctx, q, record, "INVALID_ORDER_ID")
			}
			at, err := i.clock(ctx, q)
			if err != nil {
				return err
			}
			headers, err := encodeHeaders(record.Headers)
			if err != nil {
				return err
			}
			return q.DeferWorkflowEvent(ctx, db.DeferWorkflowEventParams{ConsumerName: i.name, EventID: envelope.EventID, OrderID: orderID, Dependency: outcome.detail, EventBytes: record.Value, Topic: record.Topic, Partition: record.Partition, OffsetNo: record.Offset, NextAttemptAt: repository.Timestamp(at.Add(i.retryDelay(0))), EventKey: record.Key, EventHeaders: headers, BrokerTimestamp: optionalTimestamp(record.Timestamp)})
		default:
			return errors.New("unknown workflow outcome")
		}
	})
}

// Offers also reach Notification. Order needs the supporting fact for the
// assignment's causation chain, without a customer-visible state change.
func orderWorkflowEvent(envelope events.Envelope, route events.Route) bool {
	return route.Consumer == "order-service" || envelope.EventType == "delivery.offer-created"
}

// A handler that defers or rejects cannot accidentally commit a partial effect.
// A nested transaction is a PostgreSQL savepoint; only Applied releases it.
func (i *Inbox) runHandler(ctx context.Context, tx pgx.Tx, envelope events.Envelope) (WorkflowOutcome, error) {
	effect, err := tx.Begin(ctx)
	if err != nil {
		return WorkflowOutcome{}, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = effect.Rollback(cleanup)
	}()
	outcome, err := i.handler(ctx, db.New(effect), envelope)
	if err != nil {
		return WorkflowOutcome{}, err
	}
	if outcome.kind == outcomeApplied {
		id, err := uuid.Parse(envelope.OrderID)
		if err != nil {
			return WorkflowOutcome{}, err
		}
		q := db.New(effect)
		now, err := i.clock(ctx, q)
		if err != nil {
			return WorkflowOutcome{}, err
		}
		if err := q.WakeWorkflowDependencies(ctx, db.WakeWorkflowDependenciesParams{
			ConsumerName: i.name, OrderID: id, NextAttemptAt: repository.Timestamp(now),
		}); err != nil {
			return WorkflowOutcome{}, err
		}
		return outcome, effect.Commit(ctx)
	}
	if (outcome.kind != outcomeDeferred && outcome.kind != outcomeRejected) || !safeCode(outcome.detail) {
		return WorkflowOutcome{}, errors.New("invalid workflow outcome")
	}
	if err := effect.Rollback(ctx); err != nil {
		return WorkflowOutcome{}, err
	}
	return outcome, nil
}

func safeCode(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for _, c := range value {
		if !(c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_') {
			return false
		}
	}
	return true
}

func encodeHeaders(headers []domain.BrokerHeader) ([]byte, error) {
	if headers == nil {
		headers = []domain.BrokerHeader{}
	}
	return json.Marshal(headers)
}
func optionalTimestamp(at time.Time) pgtype.Timestamptz {
	if at.IsZero() {
		return pgtype.Timestamptz{}
	}
	return repository.Timestamp(at.UTC())
}

func (i *Inbox) diagnose(ctx context.Context, record domain.BrokerRecord, reason string) error {
	return i.store.WithTx(ctx, func(q *db.Queries) error { return i.recordDiagnostic(ctx, q, record, reason) })
}
func (i *Inbox) recordDiagnostic(ctx context.Context, q *db.Queries, record domain.BrokerRecord, reason string) error {
	var identity struct {
		EventID       string `json:"eventId"`
		OrderID       string `json:"orderId"`
		CorrelationID string `json:"correlationId"`
	}
	if err := json.Unmarshal(record.Value, &identity); err != nil {
		identity.EventID = ""
		identity.OrderID = ""
		identity.CorrelationID = ""
	}
	headers, err := encodeHeaders(record.Headers)
	if err != nil {
		return err
	}
	// PostgreSQL text cannot contain NUL. Keep the unmodified bytes in the case.
	clean := func(value string) pgtype.Text { return repository.NullableText(strings.ReplaceAll(value, "\x00", "")) }
	return q.InsertWorkflowDiagnostic(ctx, db.InsertWorkflowDiagnosticParams{ConsumerName: i.name, Topic: record.Topic, Partition: record.Partition, OffsetNo: record.Offset, EventID: clean(identity.EventID), OrderID: clean(identity.OrderID), CorrelationID: clean(identity.CorrelationID), EventKey: record.Key, EventBytes: record.Value, EventHeaders: headers, BrokerTimestamp: optionalTimestamp(record.Timestamp), Reason: reason})
}

// ReplayDue claims one due pending input under lock. Its committed receipt is
// deliberately bypassed; the pending row itself is the durable work identity.
func (i *Inbox) ReplayDue(ctx context.Context) (bool, error) {
	processed := false
	err := i.store.WithTransaction(ctx, func(tx pgx.Tx) error {
		q := db.New(tx)
		now, err := i.clock(ctx, q)
		if err != nil {
			return err
		}
		pending, err := q.LockDueWorkflowEvent(ctx, db.LockDueWorkflowEventParams{ConsumerName: i.name, NextAttemptAt: repository.Timestamp(now)})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		processed = true
		record := domain.BrokerRecord{Topic: pending.Topic, Partition: pending.Partition, Offset: pending.OffsetNo, Key: pending.EventKey, Value: pending.EventBytes, Timestamp: pending.BrokerTimestamp.Time}
		if err := json.Unmarshal(pending.EventHeaders, &record.Headers); err != nil {
			return fmt.Errorf("decode pending event headers: %w", err)
		}
		envelope, route, decodeErr := events.Decode(record.Value)
		if record.Key == nil && decodeErr == nil {
			record.Key = []byte(envelope.PartitionKey)
		} // O01 pending rows did not retain the key.
		if decodeErr != nil || route.Topic != record.Topic || envelope.PartitionKey != string(record.Key) || !orderWorkflowEvent(envelope, route) || envelope.EventID != pending.EventID || envelope.OrderID != pending.OrderID.String() {
			if err := i.recordDiagnostic(ctx, q, record, "INVALID_DEFERRED_EVENT"); err != nil {
				return err
			}
			return deletePending(ctx, q, pending, "REJECTED")
		}
		outcome, err := i.runHandler(ctx, tx, envelope)
		if err != nil {
			return err
		}
		switch outcome.kind {
		case outcomeApplied:
			return deletePending(ctx, q, pending, "APPLIED")
		case outcomeRejected:
			if err := i.recordDiagnostic(ctx, q, record, outcome.detail); err != nil {
				return err
			}
			return deletePending(ctx, q, pending, "REJECTED")
		case outcomeDeferred:
			attempts := pending.Attempts + 1
			if attempts >= i.policy.MaxAttempts {
				if err := i.recordDiagnostic(ctx, q, record, "REPLAY_EXHAUSTED"); err != nil {
					return err
				}
				return deletePending(ctx, q, pending, "REJECTED")
			}
			at, err := i.clock(ctx, q)
			if err != nil {
				return err
			}
			count, err := q.RescheduleWorkflowEvent(ctx, db.RescheduleWorkflowEventParams{ConsumerName: pending.ConsumerName, EventID: pending.EventID, Dependency: outcome.detail, NextAttemptAt: repository.Timestamp(at.Add(i.retryDelay(attempts)))})
			if err != nil {
				return err
			}
			if count != 1 {
				return errors.New("pending workflow row missing during retry")
			}
			return nil
		default:
			return errors.New("unknown replay outcome")
		}
	})
	return processed && err == nil, err
}

func deletePending(ctx context.Context, q *db.Queries, pending db.PendingEvent, resolution string) error {
	if err := q.FinishWorkflowCase(ctx, db.FinishWorkflowCaseParams{ConsumerName: pending.ConsumerName, EventID: pending.EventID, Outcome: resolution}); err != nil {
		return err
	}
	count, err := q.DeletePendingWorkflowEvent(ctx, db.DeletePendingWorkflowEventParams{ConsumerName: pending.ConsumerName, EventID: pending.EventID})
	if err != nil {
		return err
	}
	if count != 1 {
		return errors.New("pending workflow row missing during resolution")
	}
	return nil
}

func (i *Inbox) retryDelay(attempts int32) time.Duration {
	delay := i.policy.BaseDelay
	for n := int32(0); n < attempts && delay < i.policy.MaxDelay; n++ {
		if delay > i.policy.MaxDelay/2 {
			delay = i.policy.MaxDelay
			break
		}
		delay *= 2
	}
	return time.Duration(rand.Int64N(int64(delay)))
}

func (i *Inbox) RunReplay(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("invalid workflow replay interval")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		for range 32 {
			work, cancel := context.WithTimeout(ctx, 3*time.Second)
			processed, err := i.ReplayDue(work)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Warn("workflow replay retry scheduled", "consumer", i.name)
			}
			if err != nil || !processed {
				break
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}

var errInvalidReconciledPayment = errors.New("invalid reconciled payment outcome")

// ApplyReconciledPayment shares the Kafka inbox's receipt identity and handler
// savepoint. There are no synthetic broker coordinates for an HTTP lookup;
// rejected or deferred results roll back the receipt and are recorded by the
// reconciliation worker with the original outcome bytes.
func (i *Inbox) ApplyReconciledPayment(ctx context.Context, orderID uuid.UUID, raw []byte) error {
	envelope, route, err := events.Decode(raw)
	if err != nil || route.Topic != events.PaymentTopic || route.Consumer != "order-service" || envelope.OrderID != orderID.String() || (envelope.EventType != "payment.authorized" && envelope.EventType != "payment.failed") {
		return errInvalidReconciledPayment
	}
	return i.store.WithTransaction(ctx, func(tx pgx.Tx) error {
		q := db.New(tx)
		fresh, err := i.claim(ctx, q, envelope.EventID, raw)
		if errors.Is(err, errConflictingEvent) {
			return errInvalidReconciledPayment
		}
		if err != nil || !fresh {
			return err
		}
		outcome, err := i.runHandler(ctx, tx, envelope)
		if err != nil {
			return err
		}
		if outcome.kind != outcomeApplied {
			return errInvalidReconciledPayment
		}
		return nil
	})
}
