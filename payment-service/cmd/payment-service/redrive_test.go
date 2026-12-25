package main

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/application"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestPaymentRedrive(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	fixture, err := loadDecisionFixture("testdata/decision-fixture-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	decisions := application.NewDecisions(database.Store, fixture)
	raw, err := os.ReadFile("testdata/payment-request-v1.json")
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
		c, err := messaging.NewConsumer(brokers, messaging.DecisionGroup, []string{events.OrderTopic}, handle)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_, err = c.PollOnce(ctx, 1)
		return err
	}
	broken := produce([]byte{0xff})
	rec := produce(raw)
	admin("REVOKE INSERT ON payment_diagnostics FROM payment_runtime")
	if err := poll(decisions.Consume); err == nil {
		t.Fatal("missing diagnostic storage accepted")
	}
	checkOffset(t, ctx, producer, broken, -1)
	admin("GRANT INSERT ON payment_diagnostics TO payment_runtime")
	if err := poll(decisions.Consume); err != nil {
		t.Fatal(err)
	}
	checkOffset(t, ctx, producer, broken, broken.Offset+1)
	// Fail after the outbox insert, proving a retry cannot commit the earlier effects.
	admin(`CREATE FUNCTION block_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE lock_not_available; END $$;
 CREATE TRIGGER blocked BEFORE INSERT ON payment_attempts FOR EACH ROW EXECUTE FUNCTION block_attempt();`)
	crash := errors.New("stop before offset commit")
	if err := poll(func(ctx context.Context, r domain.BrokerRecord) error {
		if err := decisions.Consume(ctx, r); err != nil {
			return err
		}
		return crash
	}); !errors.Is(err, crash) {
		t.Fatalf("expected durable deferral before crash: %v", err)
	}
	checkOffset(t, ctx, producer, rec, rec.Offset)
	if err := poll(decisions.Consume); err != nil {
		t.Fatal(err)
	}
	checkOffset(t, ctx, producer, rec, rec.Offset+1)
	for n := 0; n < 8; n++ {
		admin("UPDATE payment_diagnostics SET next_attempt_at=clock_timestamp() WHERE disposition='PENDING'")
		if worked, err := decisions.ReplayDue(ctx); !worked || err != nil {
			t.Fatalf("retry %d: %v %v", n, worked, err)
		}
	}
	var ready bool
	if err := database.Admin.QueryRow(ctx, `SELECT attempts=8 AND disposition='QUARANTINED' AND event_bytes=$1
 AND jsonb_array_length(event_headers)=1 AND NOT EXISTS(SELECT FROM payments)
 AND NOT EXISTS(SELECT FROM outbox_events) FROM payment_diagnostics WHERE event_id=$2`, raw, event.EventID).Scan(&ready); err != nil || !ready {
		t.Fatalf("exhausted %t %v", ready, err)
	}
	if err := database.Admin.QueryRow(ctx, `SELECT disposition='QUARANTINED' AND event_bytes=$4 AND reason='INVALID_EVENT'
 AND NOT redrive_case($1,$2,$3,'INVALID_INPUT') FROM inspect_case($1,$2,$3)`, broken.Topic, broken.Partition, broken.Offset, broken.Value).Scan(&ready); err != nil || !ready {
		t.Fatalf("poison lost or eligible %v %v", ready, err)
	}
	admin("DROP TRIGGER blocked ON payment_attempts")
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
	if worked, err := decisions.ReplayDue(ctx); !worked || err != nil {
		t.Fatalf("redrive %t %v", worked, err)
	}
	produce(raw)
	if err := poll(decisions.Consume); err != nil {
		t.Fatal(err)
	}
	if err := database.Admin.QueryRow(ctx, `SELECT disposition='APPLIED' AND redrive_actor='admin' AND resolved_at IS NOT NULL
 AND consumer_name=$2 AND fingerprint=sha256($3::bytea) AND correlation_id=$4 AND redrive_reason='LOCK_RELEASED'
 AND (SELECT count(*) FROM payments)=1 AND (SELECT count(*) FROM payment_attempts)=1
 AND (SELECT count(*) FROM outbox_events)=1 FROM payment_diagnostics WHERE event_id=$1`, event.EventID, messaging.DecisionGroup, raw, event.CorrelationID).Scan(&ready); err != nil || !ready {
		t.Fatalf("resolved %t %v", ready, err)
	}
	t.Logf("partition %d, poison offset %d, crash offset %d, eight retries, one claim and one outcome", rec.Partition, broken.Offset, rec.Offset)
}
