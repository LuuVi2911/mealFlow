package main

import (
	"bytes"
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestArchiveWorkerCutover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	_, err := database.Admin.Exec(ctx, `CREATE ROLE archive_fixture LOGIN PASSWORD 'synthetic-archive-password';
		GRANT CONNECT ON DATABASE meal_flow_order_o01 TO archive_fixture;
		GRANT USAGE ON SCHEMA public TO archive_fixture;
		GRANT SELECT, INSERT ON event_archive, archive_logical_events, archive_conflicts TO archive_fixture;`)
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := url.Parse(database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	dsn.User = url.UserPassword("archive_fixture", "synthetic-archive-password")
	restricted, err := pgxpool.New(ctx, dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer restricted.Close()
	if _, err := restricted.Exec(ctx, "SELECT 1 FROM orders LIMIT 1"); err == nil {
		t.Fatal("archive role can read business state")
	}
	brokers := testutil.KafkaBrokers(t, ctx, events.Topics()...)
	t.Setenv("ORDER_KAFKA_BROKERS", strings.Join(brokers, ","))
	t.Setenv("ORDER_ARCHIVE_DATABASE_URL", dsn.String())
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	send := func(raw []byte) *kgo.Record {
		t.Helper()
		rec := &kgo.Record{Topic: events.OrderTopic, Partition: 0, Value: raw}
		if err := producer.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatal(err)
		}
		return rec
	}
	wait := func(rec *kgo.Record) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			var stored bool
			if err := database.Runtime.QueryRow(deadline, "SELECT EXISTS(SELECT FROM event_archive WHERE topic=$1 AND partition=$2 AND offset_no=$3)", rec.Topic, rec.Partition, rec.Offset).Scan(&stored); err != nil {
				t.Fatal(err)
			}
			if stored && testutil.CommittedOffset(t, deadline, producer, messaging.ArchiveGroup, rec.Topic, rec.Partition) == rec.Offset+1 {
				return
			}
			select {
			case <-deadline.Done():
				t.Fatal("archive offset did not advance")
			case <-ticker.C:
			}
		}
	}
	start := func(work func(context.Context) error) func() {
		t.Helper()
		worker, cancel := context.WithCancel(ctx)
		result := make(chan error, 1)
		go func() { result <- work(worker) }()
		return func() {
			cancel()
			if err := <-result; err != nil {
				t.Error(err)
			}
		}
	}
	first := send([]byte{0xff})
	stopEmbedded := start(messaging.NewArchiveConsumer(brokers, messaging.ArchiveGroup, application.NewArchive(database.Store)).Run)
	wait(first)
	stopEmbedded()
	second := send([]byte{0xfe})
	stopExternal := start(func(ctx context.Context) error { return run(ctx, []string{"archive-worker"}) })
	defer stopExternal()
	wait(second)
	var count int
	var raw []byte
	err = database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM event_archive),event_bytes
		FROM event_archive WHERE topic=$1 AND partition=$2 AND offset_no=$3`, second.Topic, second.Partition, second.Offset).Scan(&count, &raw)
	if err != nil || count != 2 || !bytes.Equal(raw, second.Value) {
		t.Fatalf("archive continuity counts=%d: %v", count, err)
	}
}
