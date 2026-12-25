package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type Clock func(context.Context, *db.Queries) (time.Time, error)

type Notifications struct {
	store *repository.Store
	clock Clock
}

func databaseClock(ctx context.Context, q *db.Queries) (time.Time, error) {
	at, err := q.DatabaseClock(ctx)
	return at.Time.UTC(), err
}

func NewNotifications(store *repository.Store, clock Clock) *Notifications {
	if clock == nil {
		clock = databaseClock
	}
	return &Notifications{store: store, clock: clock}
}

func (n *Notifications) Consume(ctx context.Context, record domain.BrokerRecord) error {
	if record.Topic == "" || record.Partition < 0 || record.Offset < 0 {
		return errors.New("invalid broker coordinates")
	}
	event, route, err := events.Decode(record.Value)
	if err != nil {
		return n.store.WithTx(ctx, func(q *db.Queries) error { return diagnose(ctx, q, record, "INVALID_EVENT") })
	}
	if route.Topic != record.Topic || event.PartitionKey != string(record.Key) {
		return n.store.WithTx(ctx, func(q *db.Queries) error { return diagnose(ctx, q, record, "INVALID_ROUTE") })
	}
	if route.Consumer != "notification-service" || !domain.NotificationSource(event.EventType) {
		return nil
	}
	fingerprint := sha256.Sum256(record.Value)
	return n.store.WithTransaction(ctx, func(tx pgx.Tx) error {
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
		result, err := n.attempt(ctx, tx, event)
		if err != nil || result == "APPLIED" {
			return err
		}
		return diagnose(ctx, q, record, result)
	})
}

func (n *Notifications) create(ctx context.Context, q *db.Queries, event events.Envelope) error {
	recipient, valid := domain.Recipient(event)
	if !valid {
		return decisionResult("INVALID_NOTIFICATION_SOURCE")
	}
	var orderID uuid.UUID
	var driverVersion pgtype.Int8
	if event.EventType == "delivery.driver-status-changed" {
		_, err := q.AdvanceDriverVersion(ctx, db.AdvanceDriverVersionParams{RecipientID: recipient, LastVersion: event.AggregateVersion})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		driverVersion = pgtype.Int8{Int64: event.AggregateVersion, Valid: true}
	} else {
		var err error
		orderID, err = uuid.Parse(event.OrderID)
		if err != nil || orderID == uuid.Nil {
			return decisionResult("INVALID_NOTIFICATION_SOURCE")
		}
	}
	cursor, err := q.AllocateCursor(ctx, recipient)
	if err != nil {
		return err
	}
	streamVisible := true
	var orderVersion pgtype.Int8
	if event.EventType == "order.progress-updated" {
		orderVersion = pgtype.Int8{Int64: event.AggregateVersion, Valid: true}
		_, err := q.AdvanceOrderVersion(ctx, db.AdvanceOrderVersionParams{RecipientID: recipient, OrderID: orderID, LastVersion: event.AggregateVersion})
		if errors.Is(err, pgx.ErrNoRows) {
			streamVisible = false
		} else if err != nil {
			return err
		}
	}
	now, err := n.clock(ctx, q)
	if err != nil {
		return err
	}
	row, err := q.InsertNotification(ctx, db.InsertNotificationParams{ID: uuid.New(), SourceEventID: event.EventID, RecipientID: recipient, Cursor: cursor, OrderID: pgtype.UUID{Bytes: orderID, Valid: orderID != uuid.Nil}, DriverVersion: driverVersion, SourceType: event.EventType, CorrelationID: event.CorrelationID, Payload: event.Payload, CreatedAt: repository.Timestamp(now), OrderVersion: orderVersion, StreamVisible: streamVisible})
	if err != nil {
		return err
	}
	if driverVersion.Valid {
		return nil
	}
	if err := q.InsertDeliveryJob(ctx, db.InsertDeliveryJobParams{ID: uuid.New(), NotificationID: row.ID, NextAttemptAt: repository.Timestamp(now)}); err != nil {
		return err
	}
	return appendNotificationEvent(ctx, q, row, "notification.created", "CREATED", 1, now)
}

func appendNotificationEvent(ctx context.Context, q *db.Queries, row db.Notification, kind, result string, version int64, now time.Time) error {
	payload, err := json.Marshal(map[string]any{"notificationId": row.ID, "channel": row.Channel, "resultCode": result})
	if err != nil {
		return err
	}
	id := uuid.New()
	raw, err := json.Marshal(events.Envelope{EventID: id.String(), EventType: kind, EventVersion: 1, OccurredAt: now.UTC(), Producer: "notification-service", AggregateID: row.ID.String(), AggregateVersion: version, OrderID: uuid.UUID(row.OrderID.Bytes).String(), PartitionKey: uuid.UUID(row.OrderID.Bytes).String(), CorrelationID: row.CorrelationID, CausationID: row.SourceEventID, Payload: payload})
	if err != nil {
		return err
	}
	if _, _, err := events.Decode(raw); err != nil {
		return err
	}
	return q.InsertOutbox(ctx, db.InsertOutboxParams{EventID: id, PartitionKey: uuid.UUID(row.OrderID.Bytes).String(), AggregateID: row.ID, OrderID: uuid.UUID(row.OrderID.Bytes), AggregateVersion: version, EventBytes: raw, CreatedAt: repository.Timestamp(now)})
}

func (n *Notifications) List(ctx context.Context, recipient uuid.UUID, after int64, limit int32) ([]domain.NotificationView, error) {
	result := make([]domain.NotificationView, 0)
	err := n.store.WithTx(ctx, func(q *db.Queries) error {
		rows, err := q.ListNotifications(ctx, db.ListNotificationsParams{RecipientID: recipient, AfterCursor: after, PageSize: limit})
		if err != nil {
			return err
		}
		for _, row := range rows {
			result = append(result, view(row))
		}
		return nil
	})
	return result, err
}

func (n *Notifications) MarkRead(ctx context.Context, recipient, id uuid.UUID) (domain.NotificationView, error) {
	var result domain.NotificationView
	err := n.store.WithTx(ctx, func(q *db.Queries) error {
		row, err := q.LockNotification(ctx, db.LockNotificationParams{RecipientID: recipient, ID: id})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrNotificationNotFound
		}
		if err != nil {
			return err
		}
		if !row.ReadAt.Valid {
			now, err := n.clock(ctx, q)
			if err != nil {
				return err
			}
			row, err = q.MarkRead(ctx, db.MarkReadParams{ReadAt: repository.Timestamp(now), RecipientID: recipient, ID: id})
			if err != nil {
				return err
			}
		}
		result = view(row)
		return nil
	})
	return result, err
}

func view(row db.Notification) domain.NotificationView {
	result := domain.NotificationView{ID: row.ID, SourceEventID: row.SourceEventID, OrderID: uuid.UUID(row.OrderID.Bytes), DriverVersion: row.DriverVersion.Int64, Type: row.SourceType, Channel: row.Channel, Cursor: row.Cursor, Payload: row.Payload, CreatedAt: row.CreatedAt.Time.UTC(), StreamVisible: row.StreamVisible}
	if row.ReadAt.Valid {
		at := row.ReadAt.Time.UTC()
		result.ReadAt = &at
	}
	return result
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
