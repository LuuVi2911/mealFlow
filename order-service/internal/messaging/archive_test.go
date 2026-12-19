package messaging_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestArchiveRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	archivePool, err := pgxpool.New(ctx, database.RuntimeURL)
	if err != nil {
		t.Fatal(err)
	}
	defer archivePool.Close()
	archive := application.NewArchive(repository.New(archivePool))
	brokers := testutil.KafkaBrokers(t, ctx, events.Topics()...)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	group := "archive-recovery-" + uuid.NewString()
	worker := messaging.NewArchiveConsumer(brokers, group, archive)

	fixture := func(name string) *kgo.Record {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("../../../contracts/events/v1/fixtures", name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		envelope, route, err := events.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		return &kgo.Record{Topic: route.Topic, Partition: 0, Key: []byte(envelope.PartitionKey), Value: raw,
			Headers: []kgo.RecordHeader{{Key: "trace", Value: []byte{0, 255}}, {Key: "trace", Value: nil}}, Timestamp: time.Now().UTC().Truncate(time.Millisecond)}
	}
	publish := func(record *kgo.Record) *kgo.Record {
		t.Helper()
		result := producer.ProduceSync(ctx, record)
		if err := result.FirstErr(); err != nil {
			t.Fatal(err)
		}
		return result[0].Record
	}

	// Existing retained records must be consumed on the group's first install.
	first := publish(fixture("payment.authorized"))
	malformed := publish(&kgo.Record{Topic: first.Topic, Partition: first.Partition, Key: first.Key, Value: []byte{0xff, 0x00, 0x03}, Headers: []kgo.RecordHeader{{Key: "binary", Value: []byte{0xff}}}, Timestamp: first.Timestamp})
	third := publish(fixture("payment.failed"))
	if malformed.Offset != first.Offset+1 || third.Offset != malformed.Offset+1 {
		t.Fatal("payment fixture records are not contiguous")
	}
	expected := []*kgo.Record{first, malformed, third}
	for _, name := range []string{"user.registered", "order.draft-expired", "food-item.created", "delivery.completed", "notification.created"} {
		expected = append(expected, publish(fixture(name)))
	}

	held, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Rollback(ctx)
	if _, err := held.Exec(ctx, "LOCK TABLE event_archive IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	startWorker := func() func() {
		workerCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- worker.Run(workerCtx) }()
		var once sync.Once
		return func() {
			once.Do(func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			})
		}
	}
	stop := startWorker()
	defer stop()
	wait := func(description string, condition func() bool) {
		t.Helper()
		deadline := time.NewTimer(25 * time.Second)
		defer deadline.Stop()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for !condition() {
			select {
			case <-deadline.C:
				t.Fatalf("timed out: %s", description)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-ticker.C:
			}
		}
	}
	var blockedAt time.Time
	wait("archive writer blocked on its table", func() bool {
		err := database.Runtime.QueryRow(ctx, `SELECT query_start FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%InsertArchiveObservation%' ORDER BY query_start LIMIT 1`).Scan(&blockedAt)
		return err == nil
	})
	if offset := testutil.CommittedOffset(t, ctx, producer, group, first.Topic, first.Partition); offset != -1 {
		t.Fatalf("archive committed while blocked: %d", offset)
	}
	// Use the separate business pool to commit normal workflow progress.
	draft, err := application.NewDrafts(database.Store, nil).Create(ctx, application.RequestIdentity{CustomerID: uuid.New(), RequestID: "a02-business", CorrelationID: "a02-business"}, domain.DraftData{})
	if err != nil {
		t.Fatalf("archive outage blocked business: %v", err)
	}
	wait("archive retries after a failed storage attempt", func() bool {
		var retryAt time.Time
		err := database.Runtime.QueryRow(ctx, `SELECT query_start FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%InsertArchiveObservation%' ORDER BY query_start LIMIT 1`).Scan(&retryAt)
		return err == nil && retryAt.After(blockedAt)
	})
	if offset := testutil.CommittedOffset(t, ctx, producer, group, first.Topic, first.Partition); offset != -1 {
		t.Fatalf("archive advanced during failed write: %d", offset)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	wait("all archive observations", func() bool {
		var count int
		err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM event_archive").Scan(&count)
		return err == nil && count == len(expected)
	})
	for _, record := range expected {
		wait("durable partition offset", func() bool {
			return testutil.CommittedOffset(t, ctx, producer, group, record.Topic, record.Partition) >= record.Offset+1
		})
	}
	stop()
	// Reuse the same durable group after restart and republish the first ID.
	duplicate := publish(&kgo.Record{Topic: first.Topic, Partition: first.Partition, Key: first.Key, Value: first.Value, Headers: first.Headers, Timestamp: first.Timestamp})
	expected = append(expected, duplicate)
	stop = startWorker()
	defer stop()
	wait("archive restart committed new coordinate", func() bool {
		return testutil.CommittedOffset(t, ctx, producer, group, duplicate.Topic, duplicate.Partition) == duplicate.Offset+1
	})
	for _, record := range expected {
		entry, err := archive.ByCoordinate(ctx, record.Topic, record.Partition, record.Offset)
		if err != nil {
			t.Fatal(err)
		}
		headers := []domain.BrokerHeader{}
		for _, header := range record.Headers {
			headers = append(headers, domain.BrokerHeader{Key: []byte(header.Key), Value: header.Value})
		}
		if !bytes.Equal(entry.Record.Key, record.Key) || !bytes.Equal(entry.Record.Value, record.Value) || !reflect.DeepEqual(entry.Record.Headers, headers) || !entry.Record.Timestamp.Equal(record.Timestamp) {
			t.Fatalf("archive changed record %s/%d/%d", record.Topic, record.Partition, record.Offset)
		}
		t.Logf("archive topic=%s partition=%d offset=%d event=%s", record.Topic, record.Partition, record.Offset, entry.EventID)
	}
	var observations, logical, history, outbox int
	var status string
	var version int64
	err = database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM event_archive),(SELECT count(*) FROM archive_logical_events),status,version,(SELECT count(*) FROM order_history WHERE order_id=o.id),(SELECT count(*) FROM outbox_events WHERE aggregate_id=o.id) FROM orders o WHERE id=$1`, draft.OrderID).Scan(&observations, &logical, &status, &version, &history, &outbox)
	if err != nil || observations != 9 || logical != 7 || status != "DRAFT" || version != 1 || history != 1 || outbox != 1 {
		t.Fatalf("archive/business evidence: raw=%d logical=%d status=%s version=%d history=%d outbox=%d err=%v", observations, logical, status, version, history, outbox, err)
	}
	t.Log("all six topics archived, offsets held during failed write, business committed independently, restart retained nine raw observations and seven logical events")
}
