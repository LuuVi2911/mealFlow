package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kmsg"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestNotificationRedrive(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	inbox := application.NewNotifications(database.Store, nil)
	recipient, orderID, version, status := uuid.New(), uuid.New(), int64(5), "CONFIRMED"

	payload, err := json.Marshal(map[string]any{"customerId": recipient, "orderVersion": version, "orderStatus": status, "kitchenStatus": "READY", "deliveryStatus": "DRIVER_ASSIGNED"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(events.Envelope{EventID: uuid.NewString(), EventType: "order.progress-updated", EventVersion: 1, OccurredAt: time.Now().UTC(), Producer: "order-service", AggregateID: orderID.String(), AggregateVersion: version, OrderID: orderID.String(), PartitionKey: orderID.String(), CorrelationID: "fixture", CausationID: "fixture", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	event, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	produce := func(value []byte) *kgo.Record {
		t.Helper()
		rec := &kgo.Record{Topic: events.OrderTopic, Key: []byte(event.OrderID), Value: value, Headers: []kgo.RecordHeader{{Key: "fixture", Value: []byte("original")}}}
		if err := producer.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatal(err)
		}
		return rec
	}
	admin := func(query string) {
		t.Helper()
		if _, err := database.Admin.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	poll := func(handle messaging.RecordHandler) error {
		t.Helper()
		c, err := messaging.NewConsumer(brokers, messaging.NotificationGroup, []string{events.OrderTopic}, handle)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_, err = c.PollOnce(ctx, 1)
		return err
	}
	broken := produce([]byte{0xff})
	rec := produce(raw)
	admin("REVOKE INSERT ON notification_diagnostics FROM notification_runtime")
	if err := poll(inbox.Consume); err == nil {
		t.Fatal("missing diagnostic storage accepted")
	}
	checkOffset(t, ctx, producer, broken, -1)
	admin("GRANT INSERT ON notification_diagnostics TO notification_runtime")
	if err := poll(inbox.Consume); err != nil {
		t.Fatal(err)
	}
	checkOffset(t, ctx, producer, broken, broken.Offset+1)
	// Fail after allocating the cursor and inserting the notification, proving a retry cannot commit the earlier effects.
	admin(`CREATE FUNCTION block_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE lock_not_available; END $$;
 CREATE TRIGGER blocked BEFORE INSERT ON notification_deliveries FOR EACH ROW EXECUTE FUNCTION block_attempt();`)
	crash := errors.New("stop before offset commit")
	if err := poll(func(ctx context.Context, r domain.BrokerRecord) error {
		if err := inbox.Consume(ctx, r); err != nil {
			return err
		}
		return crash
	}); !errors.Is(err, crash) {
		t.Fatalf("expected durable deferral before crash: %v", err)
	}
	checkOffset(t, ctx, producer, rec, rec.Offset)
	if err := poll(inbox.Consume); err != nil {
		t.Fatal(err)
	}
	checkOffset(t, ctx, producer, rec, rec.Offset+1)
	for n := 0; n < 8; n++ {
		admin("UPDATE notification_diagnostics SET next_attempt_at=clock_timestamp() WHERE disposition='PENDING'")
		if worked, err := inbox.ReplayDue(ctx); !worked || err != nil {
			t.Fatalf("retry %d: %v %v", n, worked, err)
		}
	}
	var ready bool
	if err := database.Admin.QueryRow(ctx, `SELECT attempts=8 AND disposition='QUARANTINED' AND event_bytes=$1
 AND jsonb_array_length(event_headers)=1 AND NOT EXISTS(SELECT FROM recipient_cursors) AND NOT EXISTS(SELECT FROM notifications)
 AND NOT EXISTS(SELECT FROM outbox_events) FROM notification_diagnostics WHERE event_id=$2`, raw, event.EventID).Scan(&ready); err != nil || !ready {
		t.Fatalf("exhausted %t %v", ready, err)
	}
	if err := database.Admin.QueryRow(ctx, `SELECT disposition='QUARANTINED' AND event_bytes=$4 AND reason='INVALID_EVENT'
 AND NOT redrive_case($1,$2,$3,'INVALID_INPUT') FROM inspect_case($1,$2,$3)`, broken.Topic, broken.Partition, broken.Offset, broken.Value).Scan(&ready); err != nil || !ready {
		t.Fatalf("poison lost or eligible %v %v", ready, err)
	}
	admin("DROP TRIGGER blocked ON notification_deliveries")
	const claim = "SELECT redrive_case($1,$2,$3,'LOCK_RELEASED')"
	args := []any{rec.Topic, rec.Partition, rec.Offset}
	if _, err := database.Runtime.Exec(ctx, claim, args...); err == nil {
		t.Fatal("runtime could redrive")
	}
	start := make(chan struct{})
	result := make(chan bool, 2)
	for range 2 {
		go func() {
			<-start
			var ok bool
			if err := database.Admin.QueryRow(ctx, claim, args...).Scan(&ok); err != nil {
				t.Error(err)
			}
			result <- ok
		}()
	}
	close(start)
	if (<-result) == (<-result) {
		t.Fatal("expected one successful claim")
	}
	if worked, err := inbox.ReplayDue(ctx); !worked || err != nil {
		t.Fatalf("redrive %t %v", worked, err)
	}
	produce(raw)
	if err := poll(inbox.Consume); err != nil {
		t.Fatal(err)
	}
	if err := database.Admin.QueryRow(ctx, `SELECT disposition='APPLIED' AND redrive_actor='admin' AND resolved_at IS NOT NULL
 AND consumer_name=$2 AND fingerprint=sha256($3::bytea) AND correlation_id=$4 AND redrive_reason='LOCK_RELEASED'
 AND (SELECT last_cursor FROM recipient_cursors)=1 AND (SELECT count(*) FROM notifications)=1 AND (SELECT count(*) FROM notification_deliveries)=1
 AND (SELECT count(*) FROM outbox_events)=1 FROM notification_diagnostics WHERE event_id=$1`, event.EventID, messaging.NotificationGroup, raw, event.CorrelationID).Scan(&ready); err != nil || !ready {
		t.Fatalf("resolved %t %v", ready, err)
	}
	t.Logf("partition %d, poison offset %d, crash offset %d, eight retries, one claim and one outcome", rec.Partition, broken.Offset, rec.Offset)
}

func checkOffset(t *testing.T, ctx context.Context, client *kgo.Client, record *kgo.Record, want int64) {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Groups = []kmsg.OffsetFetchRequestGroup{{Group: messaging.NotificationGroup, MemberEpoch: -1, Topics: []kmsg.OffsetFetchRequestGroupTopic{{Topic: record.Topic, Partitions: []int32{record.Partition}}}}}
	res, err := req.RequestWith(ctx, client)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Groups) != 1 || res.Groups[0].ErrorCode != 0 || len(res.Groups[0].Topics) != 1 || len(res.Groups[0].Topics[0].Partitions) != 1 {
		t.Fatal("missing Kafka offset")
	}
	p := res.Groups[0].Topics[0].Partitions[0]
	if p.ErrorCode != 0 || p.Partition != record.Partition || p.Offset != want {
		t.Fatalf("offset=%d want=%d code=%d", p.Offset, want, p.ErrorCode)
	}
}
