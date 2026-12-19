package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/testutil"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestNotificationLeaseRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	migrator, err := migrate.New("file://../repository/migrations", database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Migrate(1); err != nil {
		t.Fatal(err)
	}
	sourceErr, dbErr := migrator.Close()
	if sourceErr != nil || dbErr != nil {
		t.Fatalf("close migration %v %v", sourceErr, dbErr)
	}
	var instant atomic.Int64
	instant.Store(time.Now().UTC().Truncate(time.Microsecond).UnixMicro())
	clock := func(context.Context, *db.Queries) (time.Time, error) {
		return time.UnixMicro(instant.Load()).UTC(), nil
	}
	inbox := application.NewNotifications(database.Store, clock)
	successRecipient, failureRecipient := uuid.New(), uuid.New()
	var offset int64
	create := func(recipient uuid.UUID) uuid.UUID {
		t.Helper()
		order := uuid.New()
		payload, err := json.Marshal(map[string]any{"customerId": recipient, "orderVersion": 1, "orderStatus": "DRAFT"})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(events.Envelope{EventID: uuid.NewString(), EventType: "order.progress-updated", EventVersion: 1, OccurredAt: time.UnixMicro(instant.Load()).UTC(), Producer: "order-service", AggregateID: order.String(), AggregateVersion: 1, OrderID: order.String(), PartitionKey: order.String(), CorrelationID: "fixture", CausationID: "fixture", Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		if err := inbox.Consume(ctx, domain.BrokerRecord{Topic: events.OrderTopic, Offset: offset, Key: []byte(order.String()), Value: raw}); err != nil {
			t.Fatal(err)
		}
		offset++
		var job uuid.UUID
		if err := database.Runtime.QueryRow(ctx, "SELECT d.id FROM notification_deliveries d JOIN notifications n ON n.id=d.notification_id WHERE n.order_id=$1", order).Scan(&job); err != nil {
			t.Fatal(err)
		}
		return job
	}
	// Seed the actual v1 row shape before the new schema is applied. Current
	// notification intake requires the v3 order-version table.
	success, notificationID, orderID, sourceID := uuid.New(), uuid.New(), uuid.New(), uuid.NewString()
	now, _ := clock(ctx, nil)
	payload, err := json.Marshal(map[string]any{"customerId": successRecipient, "orderVersion": 1, "orderStatus": "DRAFT"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, "INSERT INTO recipient_cursors(recipient_id,last_cursor) VALUES($1,1)", successRecipient); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO notifications(id,source_event_id,recipient_id,channel,cursor,order_id,source_type,correlation_id,payload,created_at) VALUES($1,$2,$3,'IN_APP',1,$4,'order.progress-updated','fixture',$5,$6)`, notificationID, sourceID, successRecipient, orderID, payload, now); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO notification_deliveries(id,notification_id,status,next_attempt_at,created_at) VALUES($1,$2,'PENDING',$3,$3)`, success, notificationID, now); err != nil {
		t.Fatal(err)
	}
	createdPayload, err := json.Marshal(map[string]any{"notificationId": notificationID, "channel": "IN_APP", "resultCode": "CREATED"})
	if err != nil {
		t.Fatal(err)
	}
	eventID := uuid.New()
	raw, err := json.Marshal(events.Envelope{EventID: eventID.String(), EventType: "notification.created", EventVersion: 1, OccurredAt: now, Producer: "notification-service", AggregateID: notificationID.String(), AggregateVersion: 1, OrderID: orderID.String(), PartitionKey: orderID.String(), CorrelationID: "fixture", CausationID: sourceID, Payload: createdPayload})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO outbox_events(event_id,topic,partition_key,aggregate_id,order_id,aggregate_version,ordinal,event_bytes,created_at) VALUES($1,'mealflow.notification.events.v1',$2,$3,$4,1,0,$5,$6)`, eventID, orderID.String(), notificationID, orderID, raw, now); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	var status string
	var attempts int32
	if err := database.Runtime.QueryRow(ctx, "SELECT status,attempts FROM notification_deliveries WHERE id=$1", success).Scan(&status, &attempts); err != nil || status != "PENDING" || attempts != 0 {
		t.Fatalf("upgrade changed pending job %s %d %v", status, attempts, err)
	}
	fixture, err := domain.ParseSenderFixture(strings.NewReader(`{"version":1,"failures":[{"recipientId":"` + failureRecipient.String() + `","channel":"IN_APP"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	simulator := application.NewSimulator(database.Store, fixture, clock)
	policy := application.SenderPolicy{MaxAttempts: 1, LeaseDuration: time.Second, RetryDelay: time.Second}
	worker, err := application.NewSenderWorker(database.Store, simulator, policy, clock)
	if err != nil {
		t.Fatal(err)
	}
	// A separate connection holds the job row. Claim must skip rather than wait.
	hold, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := hold.Exec(ctx, "SELECT 1 FROM notification_deliveries WHERE id=$1 FOR UPDATE", success); err != nil {
		t.Fatal(err)
	}
	if claim, err := worker.Claim(ctx); err != nil || claim != nil {
		t.Fatalf("locked job claim %v %v", claim, err)
	}
	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	claim, err := worker.Claim(ctx)
	if err != nil || claim == nil || claim.JobID != success || !claim.CanSend {
		t.Fatalf("claim %v %v", claim, err)
	}
	if err := simulator.Send(ctx, *claim); err != nil {
		t.Fatal(err)
	}
	// Crash boundary: receipt committed, finalization deliberately omitted.
	var receipts, results int
	if err := database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM simulated_send_receipts WHERE delivery_id=$1),(SELECT count(*) FROM outbox_events WHERE aggregate_version=2)`, success).Scan(&receipts, &results); err != nil || receipts != 1 || results != 0 {
		t.Fatalf("crash boundary %d %d %v", receipts, results, err)
	}
	instant.Store(claim.LeaseUntil.UnixMicro())
	if err := worker.Finalize(ctx, *claim); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expired lease finalized: %v", err)
	}
	restarted, err := application.NewSenderWorker(database.Store, simulator, policy, clock)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := restarted.Claim(ctx)
	if err != nil || replacement == nil || replacement.JobID != success || replacement.Token == claim.Token || replacement.CanSend {
		t.Fatalf("final-attempt reclaim %v %v", replacement, err)
	}
	if err := worker.Finalize(ctx, *claim); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("old token finalized: %v", err)
	}
	if err := simulator.Send(ctx, *claim); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("stale sender accepted: %v", err)
	}
	if err := simulator.Send(ctx, *replacement); err != nil {
		t.Fatal(err)
	}
	if err := simulator.Send(ctx, *replacement); err != nil {
		t.Fatalf("receipt replay: %v", err)
	}
	if err := restarted.Finalize(ctx, *replacement); err != nil {
		t.Fatal(err)
	}
	if err := worker.Finalize(ctx, *claim); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("old token after success: %v", err)
	}
	assertJob(t, ctx, database, success, "SUCCEEDED", 1, 1, 1)
	failure := create(failureRecipient)
	failureWorker, err := application.NewSenderWorker(database.Store, simulator, application.SenderPolicy{MaxAttempts: 2, LeaseDuration: time.Second, RetryDelay: time.Second}, clock)
	if err != nil {
		t.Fatal(err)
	}
	if processed, err := failureWorker.ProcessOne(ctx); err != nil || !processed {
		t.Fatalf("first failure %t %v", processed, err)
	}
	assertJob(t, ctx, database, failure, "PENDING", 1, 0, 0)
	if processed, err := failureWorker.ProcessOne(ctx); err != nil || processed {
		t.Fatalf("retried too soon %t %v", processed, err)
	}
	instant.Add(time.Second.Microseconds())
	if processed, err := failureWorker.ProcessOne(ctx); err != nil || !processed {
		t.Fatalf("final failure %t %v", processed, err)
	}
	assertJob(t, ctx, database, failure, "FAILED", 2, 0, 1)
	if processed, err := failureWorker.ProcessOne(ctx); err != nil || processed {
		t.Fatalf("terminal job reclaimed %t %v", processed, err)
	}
	verifySenderEvents(t, ctx, database)
	t.Log("existing v1 job preserved, locked candidate skipped, crash after durable receipt, final-attempt lease recovery and stale token rejection, bounded permanent failure")
}

func assertJob(t *testing.T, ctx context.Context, database *testutil.Database, job uuid.UUID, want string, wantAttempts, wantReceipts, wantEvents int) {
	t.Helper()
	var status string
	var attempts, receipts, result int
	var lease bool
	if err := database.Runtime.QueryRow(ctx, `SELECT d.status,d.attempts,d.lease_token IS NOT NULL,(SELECT count(*) FROM simulated_send_receipts WHERE delivery_id=d.id),(SELECT count(*) FROM outbox_events WHERE aggregate_id=d.notification_id AND aggregate_version=2) FROM notification_deliveries d WHERE d.id=$1`, job).Scan(&status, &attempts, &lease, &receipts, &result); err != nil || status != want || attempts != wantAttempts || lease || receipts != wantReceipts || result != wantEvents {
		t.Fatalf("job %s %d %t %d %d expected %s %d %d %d: %v", status, attempts, lease, receipts, result, want, wantAttempts, wantReceipts, wantEvents, err)
	}
}

func verifySenderEvents(t *testing.T, ctx context.Context, database *testutil.Database) {
	t.Helper()
	brokers := testutil.KafkaBrokers(t, ctx, events.NotificationTopic)
	client, err := messaging.NewKafkaClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- messaging.NewPublisher(database.Store, client).Run(workerCtx) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(events.NotificationTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	readCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	seen := make(map[string]bool)
	counts := make(map[string]int)
	for len(seen) < 4 {
		fetch := consumer.PollFetches(readCtx)
		if err := fetch.Err(); err != nil {
			t.Fatal(err)
		}
		for _, record := range fetch.Records() {
			event, _, err := events.Decode(record.Value)
			if err != nil {
				t.Fatal(err)
			}
			if seen[event.EventID] || string(record.Key) != event.OrderID {
				t.Fatal("duplicate or wrong key")
			}
			seen[event.EventID] = true
			counts[event.EventType]++
		}
	}
	if counts["notification.created"] != 2 || counts["notification.delivery-succeeded"] != 1 || counts["notification.delivery-failed"] != 1 {
		t.Fatalf("wrong Kafka results %v", counts)
	}
}
