package main

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/dbpool/pooltest"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/application"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestPaymentPoolOffset(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	raw, err := os.ReadFile("testdata/payment-request-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	event, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	record := &kgo.Record{Topic: events.OrderTopic, Key: []byte(event.PartitionKey), Value: raw}
	if err := producer.ProduceSync(ctx, record).FirstErr(); err != nil {
		t.Fatal(err)
	}
	fixture, err := loadDecisionFixture("testdata/decision-fixture-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	decisions := application.NewDecisions(database.Store, fixture)
	poll := func() (int, error) {
		consumer, err := messaging.NewConsumer(brokers, messaging.DecisionGroup, []string{events.OrderTopic}, decisions.Consume)
		if err != nil {
			t.Fatal(err)
		}
		defer consumer.Close()
		return consumer.PollOnce(ctx, 1)
	}
	check := func(want int) {
		t.Helper()
		var receipts, payments, outbox int
		err := database.Admin.QueryRow(ctx, "SELECT (SELECT count(*) FROM processed_events),(SELECT count(*) FROM payments),(SELECT count(*) FROM outbox_events)").Scan(&receipts, &payments, &outbox)
		if err != nil || receipts != want || payments != want || outbox != want {
			t.Fatalf("receipts=%d payments=%d outbox=%d err=%v", receipts, payments, outbox, err)
		}
	}
	release := pooltest.Saturate(t, database.Runtime)
	defer release()
	if n, err := poll(); n != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("saturated count=%d err=%v", n, err)
	}
	check(0)
	checkOffset(t, ctx, producer, record, -1)
	release()
	// A fresh consumer must receive the only record again from the broker.
	if n, err := poll(); n != 1 || err != nil {
		t.Fatalf("replay count=%d err=%v", n, err)
	}
	check(1)
	checkOffset(t, ctx, producer, record, record.Offset+1)
	t.Logf("partition=%d replayed offset=%d once", record.Partition, record.Offset)
}

func checkOffset(t *testing.T, ctx context.Context, client *kgo.Client, record *kgo.Record, want int64) {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Groups = []kmsg.OffsetFetchRequestGroup{{Group: messaging.DecisionGroup, MemberEpoch: -1, Topics: []kmsg.OffsetFetchRequestGroupTopic{{Topic: record.Topic, Partitions: []int32{record.Partition}}}}}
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
