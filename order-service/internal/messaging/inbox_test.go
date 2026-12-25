package messaging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestDeferredEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.PaymentTopic)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	now := time.Now().UTC().Truncate(time.Second)
	var clock atomic.Int64
	clock.Store(now.Unix())
	var fail atomic.Bool
	crash := errors.New("injected transaction rollback after effect")
	handler := func(ctx context.Context, q *db.Queries, envelope events.Envelope) (application.WorkflowOutcome, error) {
		id, err := uuid.Parse(envelope.OrderID)
		if err != nil {
			return application.Rejected("INVALID_ORDER_ID"), nil
		}
		var payload struct {
			AttemptID uuid.UUID `json:"attemptId"`
		}
		if err := json.Unmarshal(envelope.Payload, &payload); err != nil {
			return application.Rejected("INVALID_ATTEMPT"), nil
		}
		row, err := q.LockOrder(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return application.Deferred("ORDER_MISSING"), nil
		}
		if err != nil {
			return application.WorkflowOutcome{}, err
		}
		applied, err := repository.ApplyLocked(ctx, q, row, domain.Transition{Kind: domain.PaymentAuthorized, PaymentAttemptID: payload.AttemptID, CauseEventID: envelope.EventID})
		if errors.Is(err, domain.ErrMissingPredecessor) {
			// Prove a deferred outcome cannot accidentally keep partial effects.
			if err := q.SetInitialDraftNote(ctx, db.SetInitialDraftNoteParams{ID: id, RestaurantNote: "must roll back"}); err != nil {
				return application.WorkflowOutcome{}, err
			}
			return application.Deferred("PAYMENT_PENDING"), nil
		}
		if errors.Is(err, domain.ErrInvalidTransition) {
			return application.Rejected("INVALID_TRANSITION"), nil
		}
		if err != nil {
			return application.WorkflowOutcome{}, err
		}
		if fail.Load() && applied.Changed {
			return application.WorkflowOutcome{}, crash
		}
		return application.Applied(), nil
	}
	group := "o03-test-" + uuid.NewString()
	inbox, err := application.NewInbox(database.Store, group, handler, application.ReplayPolicy{MaxAttempts: 8, BaseDelay: time.Second, MaxDelay: 2 * time.Second}, func(context.Context, *db.Queries) (time.Time, error) { return time.Unix(clock.Load(), 0).UTC(), nil })
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := messaging.NewConsumer(brokers, group, []string{events.PaymentTopic}, inbox.Consume)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	create := func() (db.Order, uuid.UUID) {
		t.Helper()
		var order db.Order
		err := database.Store.WithTx(ctx, func(q *db.Queries) error {
			var err error
			order, err = repository.CreateDraft(ctx, q, domain.DraftIdentity{ID: uuid.New(), CustomerID: uuid.New(), RestaurantID: uuid.New(), CorrelationID: uuid.NewString()})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return order, uuid.New()
	}
	checkout := func(order db.Order, attempt uuid.UUID) {
		t.Helper()
		if err := database.Store.WithTx(ctx, func(q *db.Queries) error {
			row, err := q.LockOrder(ctx, order.ID)
			if err != nil {
				return err
			}
			_, err = repository.ApplyLocked(ctx, q, row, domain.Transition{Kind: domain.Checkout, PaymentAttemptID: attempt})
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	event := func(orderID, attempt uuid.UUID, correlation string) []byte {
		t.Helper()
		paymentID := uuid.NewString()
		payload, err := json.Marshal(map[string]any{"paymentId": paymentID, "attemptId": attempt, "amountMinor": 1200, "currency": "EUR", "resultCode": "APPROVED"})
		if err != nil {
			t.Fatal(err)
		}
		envelope := events.Envelope{EventID: uuid.NewString(), EventType: "payment.authorized", EventVersion: 1, OccurredAt: now, Producer: "payment-service", AggregateID: paymentID, AggregateVersion: 1, OrderID: orderID.String(), PartitionKey: orderID.String(), CorrelationID: correlation, CausationID: uuid.NewString(), Payload: payload}
		raw, err := json.Marshal(envelope)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := events.Decode(raw); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	publish := func(key uuid.UUID, raw []byte) *kgo.Record {
		t.Helper()
		results := producer.ProduceSync(ctx, &kgo.Record{Topic: events.PaymentTopic, Key: []byte(key.String()), Value: raw})
		if err := results.FirstErr(); err != nil {
			t.Fatal(err)
		}
		return results[0].Record
	}
	consume := func(c *messaging.Consumer, n int) {
		t.Helper()
		sum := 0
		for sum < n {
			got, err := c.PollOnce(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			sum += got
		}
	}
	assertCount := func(query string, want int, args ...any) {
		t.Helper()
		var count int
		if err := database.Runtime.QueryRow(ctx, query, args...).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != want {
			t.Fatalf("count got %d want %d", count, want)
		}
	}
	assertState := func(orderID uuid.UUID, want string, version int64) {
		t.Helper()
		row, err := db.New(database.Runtime).GetOrder(ctx, orderID)
		if err != nil || row.Status != want || row.Version != version {
			t.Fatalf("order state %s version %d expected %s %d: %v", row.Status, row.Version, want, version, err)
		}
	}

	order, attempt := create()
	raw := event(order.ID, attempt, order.CorrelationID)
	publish(order.ID, raw)
	publish(order.ID, raw)
	consume(consumer, 2)
	assertCount("SELECT count(*) FROM processed_events", 1)
	assertCount("SELECT count(*) FROM pending_events WHERE order_id=$1 AND event_bytes=$2 AND dependency='PAYMENT_PENDING'", 1, order.ID, raw)
	assertState(order.ID, "DRAFT", 1)
	assertCount("SELECT count(*) FROM orders WHERE id=$1 AND restaurant_note=''", 1, order.ID)
	checkout(order, attempt)
	clock.Store(now.Add(time.Second).Unix())
	workerCtx, stopWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() { workerDone <- inbox.RunReplay(workerCtx, 10*time.Millisecond) }()
	workerStopped := false
	defer func() {
		if !workerStopped {
			stopWorker()
			if err := <-workerDone; err != nil {
				t.Error(err)
			}
		}
	}()
	waitCtx, cancelWait := context.WithTimeout(ctx, 5*time.Second)
	defer cancelWait()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		var status string
		if err := database.Runtime.QueryRow(waitCtx, "SELECT status FROM orders WHERE id=$1", order.ID).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if status == "RESTAURANT_PENDING" {
			break
		}
		select {
		case <-waitCtx.Done():
			t.Fatal("replay worker did not resolve pending input")
		case <-ticker.C:
		}
	}
	stopWorker()
	if err := <-workerDone; err != nil {
		t.Fatal(err)
	}
	workerStopped = true
	assertState(order.ID, "RESTAURANT_PENDING", 3)
	assertCount("SELECT count(*) FROM pending_events", 0)
	assertCount("SELECT count(*) FROM processed_events", 1)
	assertCount("SELECT count(*) FROM order_history WHERE order_id=$1", 3, order.ID)
	publish(order.ID, raw)
	consume(consumer, 1)
	assertState(order.ID, "RESTAURANT_PENDING", 3)

	// A failed effect is followed by another record in the SAME partition.
	// Neither failed receipt nor later offset can commit before retry.
	second, attempt2 := create()
	checkout(second, attempt2)
	next := event(second.ID, attempt2, second.CorrelationID)
	failedRecord := publish(second.ID, next)
	laterRecord := publish(second.ID, next)
	if laterRecord.Partition != failedRecord.Partition || laterRecord.Offset != failedRecord.Offset+1 {
		t.Fatal("records are not contiguous")
	}
	beforeOffset := testutil.CommittedOffset(t, ctx, producer, group, failedRecord.Topic, failedRecord.Partition)
	fail.Store(true)
	_, err = consumer.PollOnce(ctx, 32)
	if !errors.Is(err, crash) {
		t.Fatalf("expected injected failure, got %v", err)
	}
	if _, err := consumer.PollOnce(ctx, 32); err == nil {
		t.Fatal("failed consumer accepted another poll")
	}
	consumer.Close()
	if after := testutil.CommittedOffset(t, ctx, producer, group, failedRecord.Topic, failedRecord.Partition); after != beforeOffset {
		t.Fatalf("failed offset advanced from %d to %d", beforeOffset, after)
	}
	assertCount("SELECT count(*) FROM processed_events", 1)
	assertState(second.ID, "PAYMENT_PENDING", 2)
	fail.Store(false)
	restarted, err := messaging.NewConsumer(brokers, group, []string{events.PaymentTopic}, inbox.Consume)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	consume(restarted, 2)
	if offset := testutil.CommittedOffset(t, ctx, producer, group, laterRecord.Topic, laterRecord.Partition); offset != laterRecord.Offset+1 {
		t.Fatalf("restarted contiguous offset %d want %d", offset, laterRecord.Offset+1)
	}
	assertState(second.ID, "RESTAURANT_PENDING", 3)
	assertCount("SELECT count(*) FROM processed_events", 2)
	assertCount("SELECT count(*) FROM order_history WHERE order_id=$1", 3, second.ID)

	malformed := []byte{0xff, 0x00, 0x01}
	bad := publish(second.ID, malformed)
	consume(restarted, 1)
	assertCount("SELECT count(*) FROM workflow_diagnostics WHERE topic=$1 AND partition=$2 AND offset_no=$3 AND event_bytes=$4", 1, bad.Topic, bad.Partition, bad.Offset, malformed)
	missingOrder := uuid.New()
	never := event(missingOrder, uuid.New(), uuid.NewString())
	publish(missingOrder, never)
	consume(restarted, 1)
	assertCount("SELECT count(*) FROM pending_events WHERE order_id=$1", 1, missingOrder)
	clock.Store(now.Add(2 * time.Second).Unix())
	if ok, err := inbox.ReplayDue(ctx); err != nil || !ok {
		t.Fatalf("first unresolved replay %t %v", ok, err)
	}
	for n := 2; n < 8; n++ {
		clock.Add(2)
		if ok, err := inbox.ReplayDue(ctx); err != nil || !ok {
			t.Fatalf("attempt %d: %v", n, err)
		}
	}
	clock.Add(2)
	if ok, err := inbox.ReplayDue(ctx); err != nil || !ok {
		t.Fatalf("exhausted replay %t %v", ok, err)
	}
	assertCount("SELECT count(*) FROM pending_events", 0)
	assertCount("SELECT count(*) FROM workflow_diagnostics WHERE order_id=$1 AND reason='REPLAY_EXHAUSTED' AND event_bytes=$2", 1, missingOrder.String(), never)
	// FI-28. An exhausted receipt survives repair and concurrent operator claims.
	repaired, attempt3 := create()
	original := event(repaired.ID, attempt3, repaired.CorrelationID)
	rec := publish(repaired.ID, original)
	consume(restarted, 1)
	changed := bytes.Replace(original, []byte(`"amountMinor":1200`), []byte(`"amountMinor":1300`), 1)
	publish(repaired.ID, changed)
	consume(restarted, 1)
	assertCount("SELECT count(*) FROM workflow_diagnostics WHERE reason='EVENT_ID_CONFLICT' AND event_bytes=$1", 1, changed)
	for n := 1; n <= 8; n++ {
		clock.Add(11)
		if worked, err := inbox.ReplayDue(ctx); err != nil || !worked {
			t.Fatalf("retry %d: worked=%t err=%v", n, worked, err)
		}
	}
	assertCount("SELECT count(*) FROM workflow_diagnostics WHERE attempts=8 AND dependency='PAYMENT_PENDING' AND event_bytes=$1", 1, original)
	checkout(repaired, attempt3)
	const claim = "SELECT redrive_workflow($1,$2,$3,$4,'DEPENDENCY_REPAIRED')"
	args := []any{group, rec.Topic, rec.Partition, rec.Offset}
	if _, err := database.Runtime.Exec(ctx, claim, args...); err == nil {
		t.Fatal("runtime role could redrive a case")
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	for range 2 {
		go func() {
			<-start
			var claimed bool
			err := database.Admin.QueryRow(ctx, claim, args...).Scan(&claimed)
			if err == nil && !claimed {
				err = pgx.ErrNoRows
			}
			results <- err
		}()
	}
	close(start)
	claims := 0
	for range 2 {
		if err := <-results; err == nil {
			claims++
		} else if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal(err)
		}
	}
	if claims != 1 {
		t.Fatalf("redrive claims %d", claims)
	}
	if ok, err := inbox.ReplayDue(ctx); !ok || err != nil {
		t.Fatalf("repaired replay %t %v", ok, err)
	}
	publish(repaired.ID, original)
	consume(restarted, 1)
	assertState(repaired.ID, "RESTAURANT_PENDING", 3)
	assertCount("SELECT count(*) FROM pending_events", 0)
	assertCount("SELECT count(*) FROM workflow_diagnostics WHERE disposition='APPLIED' AND event_bytes=$1 AND redrive_actor=current_user::text", 0, original)
	assertCount("SELECT count(*) FROM workflow_diagnostics WHERE disposition='APPLIED' AND event_bytes=$1 AND redrive_actor='admin' AND resolved_at IS NOT NULL", 1, original)
	// The malformed record and the following valid event must share a partition.
	restarted.Close()
	last, attempt4 := create()
	checkout(last, attempt4)
	broken := publish(last.ID, malformed)
	good := publish(last.ID, event(last.ID, attempt4, last.CorrelationID))
	if broken.Partition != good.Partition || broken.Offset+1 != good.Offset {
		t.Fatal("expected adjacent records")
	}
	offset := func() int64 {
		return testutil.CommittedOffset(t, ctx, producer, group, broken.Topic, broken.Partition)
	}
	before := offset()
	if _, err := database.Admin.Exec(ctx, "REVOKE INSERT ON workflow_diagnostics FROM order_runtime"); err != nil {
		t.Fatal(err)
	}
	newReader := func(handle messaging.RecordHandler) *messaging.Consumer {
		t.Helper()
		reader, err := messaging.NewConsumer(brokers, group, []string{events.PaymentTopic}, handle)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(reader.Close)
		return reader
	}
	unavailable := newReader(inbox.Consume)
	if _, err := unavailable.PollOnce(ctx, 32); err == nil {
		t.Fatal("advanced without diagnostic storage")
	}
	unavailable.Close()
	if offset() != before {
		t.Fatal("storage failure advanced partition")
	}
	if _, err := database.Admin.Exec(ctx, "GRANT INSERT ON workflow_diagnostics TO order_runtime"); err != nil {
		t.Fatal(err)
	}
	afterCommit := errors.New("stop after database commit")
	interrupted := newReader(func(ctx context.Context, record domain.BrokerRecord) error {
		if err := inbox.Consume(ctx, record); err != nil {
			return err
		}
		if record.Offset == good.Offset {
			return afterCommit
		}
		return nil
	})
	consume(interrupted, 1)
	if _, err := interrupted.PollOnce(ctx, 1); !errors.Is(err, afterCommit) {
		t.Fatalf("crash boundary: %v", err)
	}
	interrupted.Close()
	if offset() != good.Offset {
		t.Fatal("did not preserve durable prefix")
	}
	assertState(last.ID, "RESTAURANT_PENDING", 3)
	consume(newReader(inbox.Consume), 1)
	if offset() != good.Offset+1 {
		t.Fatal("restart did not commit redelivered input")
	}
	assertCount("SELECT count(*) FROM order_history WHERE order_id=$1", 3, last.ID)
	assertCount("SELECT count(*) FROM workflow_diagnostics WHERE partition=$1 AND offset_no=$2 AND event_bytes=$3", 1, broken.Partition, broken.Offset, malformed)
	t.Logf("storage loss offset=%d, interrupted offset=%d, recovered offset=%d", before, good.Offset, offset())
	t.Log("eight failed attempts, one redrive claim, one applied resolution and unchanged receipt")
	t.Logf("consumer order=%s recovered_version=3 malformed_topic=%s partition=%d offset=%d exhausted_order=%s",
		second.ID, bad.Topic, bad.Partition, bad.Offset, missingOrder)
	t.Log("early duplicate deferred once, prerequisite applied once, failed receipt/effect rolled back and contiguous broker restart retried both offsets; malformed and exhausted inputs retained")
}
