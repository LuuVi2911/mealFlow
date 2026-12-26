package messaging

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestStandbyBackoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db := testutil.NewDatabase(t, ctx)
	leader, err := db.Store.TryOutboxLeadership(ctx)
	if err != nil || leader == nil {
		t.Fatalf("acquire leadership: %v", err)
	}
	defer leader.Close(ctx)
	contender := NewPublisher(db.Store, nil)
	attempts := 0
	contender.onStandby = func() { attempts++ }
	window, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	if err := contender.Run(window); err != nil {
		t.Fatal(err)
	}
	t.Logf("standby sessions in three seconds: %d", attempts)
	if attempts < 1 || attempts > 8 {
		t.Fatalf("unexpected standby session count %d", attempts)
	}
}

func TestIndependentOutboxBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	db := testutil.NewDatabase(t, ctx)
	drafts := application.NewDrafts(db.Store, nil)
	var edited uuid.UUID
	for i := range 3 {
		id := uuid.NewString()
		actor := application.RequestIdentity{CustomerID: uuid.New(), RequestID: id, CorrelationID: id}
		draft, err := drafts.Create(ctx, actor, domain.DraftData{})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			edited = draft.OrderID
			note := "edited"
			actor.RequestID = uuid.NewString()
			if _, err := drafts.Edit(ctx, actor, edited, domain.DraftPatch{ExpectedVersion: 1, RestaurantNote: &note}); err != nil {
				t.Fatal(err)
			}
		}
	}
	session, err := db.Store.TryOutboxLeadership(ctx)
	if err != nil || session == nil {
		t.Fatalf("acquire publisher: %v", err)
	}
	defer session.Close(ctx)
	batch, err := session.NextBatch(ctx)
	if err != nil || len(batch) != 3 {
		t.Fatalf("independent batch length %d: %v", len(batch), err)
	}
	client, err := NewKafkaClient(testutil.KafkaBrokers(t, ctx))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	publisher := NewPublisher(db.Store, client)
	crash := errors.New("stop after first acknowledgement")
	publisher.afterAck = func(context.Context, repository.OutboxRecord) error { return crash }
	if err := publisher.publishBatch(ctx, session, batch); !errors.Is(err, crash) {
		t.Fatalf("unexpected publication result %v", err)
	}
	assertCount(t, ctx, db.Runtime, "SELECT count(*) FROM outbox_events WHERE published_at IS NULL", 4)
	publisher.afterAck = nil
	if err := publisher.publishBatch(ctx, session, batch); err != nil {
		t.Fatal(err)
	}
	next, err := session.NextBatch(ctx)
	if err != nil || len(next) != 1 || next[0].Key != edited.String() {
		t.Fatalf("remaining batch length %d: %v", len(next), err)
	}
	event, _, err := events.Decode(next[0].Bytes)
	if err != nil || event.AggregateVersion != 2 {
		t.Fatalf("unexpected remaining version %d: %v", event.AggregateVersion, err)
	}
	if err := publisher.publishBatch(ctx, session, next); err != nil {
		t.Fatal(err)
	}
	assertCount(t, ctx, db.Runtime, "SELECT count(*) FROM outbox_events WHERE published_at IS NULL", 0)
}

func TestDraftOutboxRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	db := testutil.NewDatabase(t, ctx)
	store := db.Store
	brokers := testutil.KafkaBrokers(t, ctx)
	newClient := func() *kgo.Client {
		t.Helper()
		client, err := NewKafkaClient(brokers)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.Close)
		if err := client.Ping(ctx); err != nil {
			t.Fatalf("real local Kafka required: %v", err)
		}
		return client
	}
	client := newClient()
	draft, err := application.NewDrafts(store, nil).Create(ctx, application.RequestIdentity{CustomerID: uuid.New(), RequestID: "o06-recovery", CorrelationID: "o06-recovery"}, domain.DraftData{})
	if err != nil {
		t.Fatal(err)
	}
	orderID := draft.OrderID

	var eventID uuid.UUID
	var raw []byte
	if err := db.Runtime.QueryRow(ctx, "SELECT event_id,event_bytes FROM outbox_events WHERE aggregate_id=$1", orderID).Scan(&eventID, &raw); err != nil {
		t.Fatal(err)
	}
	crash := errors.New("injected crash after broker acknowledgement")
	first := NewPublisher(store, client)
	first.pollInterval = 20 * time.Millisecond
	first.afterAck = func(_ context.Context, record repository.OutboxRecord) error {
		if record.EventID != eventID {
			t.Error("wrong acknowledged event")
		}
		return crash
	}
	if err := first.Run(ctx); !errors.Is(err, crash) {
		t.Fatalf("expected acknowledged crash: %v", err)
	}
	client.Close()
	assertCount(t, ctx, db.Runtime, "SELECT count(*) FROM outbox_events WHERE published_at IS NULL", 1)

	// Start the restart leader and hold it between ack and mark. While that
	// session owns the advisory lock, an independent worker must stay idle.
	leadAck, release := make(chan struct{}, 1), make(chan struct{})
	leader := NewPublisher(store, newClient())
	leader.pollInterval = 20 * time.Millisecond
	leader.afterAck = func(ctx context.Context, record repository.OutboxRecord) error {
		if record.EventID != eventID {
			t.Error("replayed event ID changed")
		}
		leadAck <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	contender := NewPublisher(store, newClient())
	contender.pollInterval = 20 * time.Millisecond
	standby := make(chan struct{}, 1)
	contender.onStandby = func() {
		select {
		case standby <- struct{}{}:
		default:
		}
	}
	contender.afterAck = func(context.Context, repository.OutboxRecord) error {
		t.Error("standby published while leader held the session lock")
		return errors.New("unexpected standby publication")
	}
	workers, stop := context.WithCancel(ctx)
	var workersDone sync.WaitGroup
	defer func() {
		stop()
		workersDone.Wait()
	}()
	errorsSeen := make(chan error, 2)
	workersDone.Go(func() { errorsSeen <- leader.Run(workers) })
	select {
	case <-leadAck:
	case <-time.After(15 * time.Second):
		t.Fatal("restart did not acknowledge replay")
	}
	workersDone.Go(func() { errorsSeen <- contender.Run(workers) })
	select {
	case <-standby:
	case <-time.After(5 * time.Second):
		t.Fatal("contender did not attempt leadership")
	}
	assertCount(t, ctx, db.Runtime, "SELECT count(*) FROM outbox_events WHERE published_at IS NULL", 1)
	assertCount(t, ctx, db.Runtime, "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted", 1)
	close(release)
	deadline := time.NewTicker(10 * time.Millisecond)
	defer deadline.Stop()
	for {
		var count int
		if err := db.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("no published marker after ack")
		case <-deadline.C:
		}
	}
	stop()
	for range 2 {
		if err := <-errorsSeen; err != nil {
			t.Fatalf("publisher stop: %v", err)
		}
	}
	workersDone.Wait()
	assertCount(t, ctx, db.Runtime, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL", 1)
	// Connection.Close sends Terminate; PostgreSQL releases the session lock
	// when its backend processes the disconnect. Observe that release directly.
	cleanupCtx, cleanupCancel := context.WithTimeout(ctx, 5*time.Second)
	defer cleanupCancel()
	for {
		var count int
		if err := db.Runtime.QueryRow(cleanupCtx, "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted").Scan(&count); err != nil {
			t.Fatalf("observe publisher lock release: %v", err)
		}
		if count == 0 {
			break
		}
		select {
		case <-cleanupCtx.Done():
			t.Fatal("publisher advisory lock was not released")
		case <-deadline.C:
		}
	}

	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(events.OrderTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	readCtx, readCancel := context.WithTimeout(ctx, 25*time.Second)
	defer readCancel()
	offsets := map[int64]bool{}
	var partition int32 = -1
	for len(offsets) < 2 {
		fetches := consumer.PollFetches(readCtx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("read acknowledged events from broker: %v", err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			envelope, _, err := events.Decode(record.Value)
			if err == nil && envelope.EventID == eventID.String() {
				if !bytes.Equal(record.Value, raw) || string(record.Key) != orderID.String() {
					t.Error("broker replay changed event bytes or partition key")
				}
				if partition >= 0 && record.Partition != partition {
					t.Error("same event key was published to different partitions")
				}
				partition = record.Partition
				offsets[record.Offset] = true
			}
		})
	}
	if len(offsets) != 2 {
		t.Fatalf("expected two broker observations, got %d", len(offsets))
	}
	t.Logf("same event ID %s observed at two distinct broker offsets", eventID)
}

func assertCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool, query string, want int) {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, query).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("count %d, want %d", count, want)
	}
}
