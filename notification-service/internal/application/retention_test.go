package application_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/testutil"
	"github.com/google/uuid"
)

func TestRetentionReplay(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	inbox := application.NewNotifications(database.Store, nil)
	recipient, order := uuid.New(), uuid.New()
	var old domain.BrokerRecord
	for i := 1; i <= 3; i++ {
		payload, err := json.Marshal(map[string]any{"customerId": recipient, "orderVersion": i, "orderStatus": "CONFIRMED"})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(events.Envelope{EventID: uuid.NewString(), EventType: "order.progress-updated", EventVersion: 1, OccurredAt: time.Now().UTC(), Producer: "order-service", AggregateID: order.String(), AggregateVersion: int64(i), OrderID: order.String(), PartitionKey: order.String(), CorrelationID: "fixture", CausationID: "fixture", Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		r := domain.BrokerRecord{Topic: events.OrderTopic, Offset: int64(i), Key: []byte(order.String()), Value: raw}
		if err := inbox.Consume(ctx, r); err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			old = r
		}
	}
	rows, err := inbox.List(ctx, recipient, 0, 10)
	if err != nil || len(rows) != 3 {
		t.Fatalf("seed %d %v", len(rows), err)
	}
	id := rows[1].ID
	simulator := application.NewSimulator(database.Store, &domain.SenderFixture{}, nil)
	sender, err := application.NewSenderWorker(database.Store, simulator, application.DefaultSenderPolicy(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if ok, err := sender.ProcessOne(ctx); err != nil || !ok {
			t.Fatalf("send: %v %v", ok, err)
		}
	}
	if _, err := database.Admin.Exec(ctx, `UPDATE notifications SET created_at='2024-01-01',read_at='2024-02-29 02:14:59.999999Z' WHERE cursor=2`); err != nil {
		t.Fatal(err)
	}
	const expire = "SELECT expire_notification_displays('2024-02-29 02:15Z')"
	var n int
	if err := database.Runtime.QueryRow(ctx, expire).Scan(&n); err == nil {
		t.Fatal("runtime may not run retention")
	}
	if err := database.Admin.QueryRow(ctx, expire).Scan(&n); err != nil || n != 0 {
		t.Fatalf("unpublished display expired: %d %v", n, err)
	}
	if _, err := database.Admin.Exec(ctx, "UPDATE outbox_events SET published_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{1, 0} {
		if err := database.Admin.QueryRow(ctx, expire).Scan(&n); err != nil || n != want {
			t.Fatalf("expired %d want %d: %v", n, want, err)
		}
	}
	if err := inbox.Consume(ctx, old); err != nil {
		t.Fatal(err)
	}
	var retained bool
	if err := database.Runtime.QueryRow(ctx, `SELECT
        (SELECT count(*) FROM notifications)=3 AND
        (SELECT count(*) FROM outbox_events)=6 AND
        (SELECT count(*) FROM simulated_send_receipts)=3 AND
        (SELECT count(*) FROM processed_events)=3 AND
        (SELECT last_version FROM recipient_order_versions WHERE recipient_id=$1 AND order_id=$2)=3 AND
        EXISTS(SELECT FROM notifications WHERE id=$3 AND payload='{}' AND expired_at IS NOT NULL)`, recipient, order, id).Scan(&retained); err != nil || !retained {
		t.Fatalf("replay evidence preserved=%v err=%v", retained, err)
	}
	rows, err = inbox.List(ctx, recipient, 0, 10)
	if err != nil || len(rows) != 2 || rows[0].Cursor != 1 || rows[1].Cursor != 3 {
		t.Fatalf("retained rows %d %v", len(rows), err)
	}
	if _, err := inbox.MarkRead(ctx, recipient, id); !errors.Is(err, domain.ErrNotificationNotFound) {
		t.Fatalf("expired display: %v", err)
	}
	batch, err := inbox.ReadStream(ctx, recipient, 0, false, 1)
	if err != nil || !batch.Resync || batch.HighWater != 3 || len(batch.Entries) != 0 {
		t.Fatalf("old cursor %+v %v", batch, err)
	}
	batch, err = inbox.ReadStream(ctx, recipient, 2, false, 1)
	if err != nil || batch.Resync || len(batch.Entries) != 1 || batch.Entries[0].Cursor != 3 {
		t.Fatalf("resume %+v %v", batch, err)
	}
}
