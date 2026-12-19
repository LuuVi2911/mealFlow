package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/application"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestPaymentDecision(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic, events.PaymentTopic)
	address := testutil.FreeAddress(t)
	fixture, err := filepath.Abs("testdata/decision-fixture-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("PAYMENT_DATABASE_URL", database.RuntimeURL)
	t.Setenv("PAYMENT_KAFKA_BROKERS", brokers[0])
	t.Setenv("PAYMENT_HTTP_ADDR", address)
	t.Setenv("PAYMENT_DECISION_FIXTURE_FILE", fixture)
	t.Setenv("PAYMENT_ORDER_SERVICE_TOKEN", "fixture-order-token")
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(workerCtx, []string{"serve"}) }()
	defer func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(15 * time.Second):
			t.Error("Payment failed to drain")
		}
	}()
	waitFor := func(label string, check func(context.Context) (bool, error)) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			ready, err := check(deadline)
			if err != nil {
				t.Fatal(err)
			}
			if ready {
				return
			}
			select {
			case <-deadline.Done():
				t.Fatalf("timed out %s", label)
			case <-ticker.C:
			}
		}
	}
	httpClient := &http.Client{Timeout: time.Second}
	waitFor("Payment readiness", func(ctx context.Context) (bool, error) {
		req, err := http.NewRequestWithContext(ctx, "GET", "http://"+address+"/readyz", nil)
		if err != nil {
			return false, err
		}
		res, err := httpClient.Do(req)
		if err != nil {
			return false, nil
		}
		res.Body.Close()
		return res.StatusCode == 204, nil
	})
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	raw, err := os.ReadFile("testdata/payment-request-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	approve, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	decline := approve
	decline.EventID = uuid.NewString()
	decline.OrderID = "00000000-0000-4000-8000-000000000902"
	decline.AggregateID = decline.OrderID
	decline.PartitionKey = decline.OrderID
	decline.CorrelationID = "fixture-correlation-decline"
	decline.Payload = json.RawMessage(`{"attemptId":"00000000-0000-4000-8000-000000001002","amountMinor":2850,"currency":"EUR"}`)
	publish := func(e events.Envelope) {
		t.Helper()
		raw, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := events.Decode(raw); err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.OrderTopic, Key: []byte(e.PartitionKey), Value: raw}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	for _, event := range []events.Envelope{approve, decline} {
		publish(event)
		publish(event)
		fresh := event
		fresh.EventID = uuid.NewString()
		publish(fresh)
	}
	inconsistent := approve
	inconsistent.EventID = uuid.NewString()
	inconsistent.Payload = json.RawMessage(`{"attemptId":"00000000-0000-4000-8000-000000001001","amountMinor":2851,"currency":"EUR"}`)
	publish(inconsistent)
	mutated := approve
	mutated.Payload = inconsistent.Payload
	publish(mutated)
	wrongAttempt := approve
	wrongAttempt.EventID = uuid.NewString()
	wrongAttempt.Payload = json.RawMessage(`{"attemptId":"00000000-0000-4000-8000-000000001003","amountMinor":2850,"currency":"EUR"}`)
	publish(wrongAttempt)
	otherOrder := approve
	otherOrder.EventID = uuid.NewString()
	otherOrder.OrderID = uuid.NewString()
	otherOrder.AggregateID = otherOrder.OrderID
	otherOrder.PartitionKey = otherOrder.OrderID
	publish(otherOrder)
	draftID := uuid.NewString()
	draft := approve
	draft.EventID = uuid.NewString()
	draft.EventType = "order.draft-expired"
	draft.OrderID = draftID
	draft.AggregateID = draftID
	draft.PartitionKey = draftID
	draft.Payload = json.RawMessage(`{"reason":"DRAFT_EXPIRED","orderVersion":2}`)
	publish(draft)
	sentinel := approve
	sentinel.EventID = uuid.NewString()
	sentinel.OrderID = draftID
	sentinel.AggregateID = draftID
	sentinel.PartitionKey = draftID
	sentinel.Payload = json.RawMessage(`{"attemptId":"invalid-uuid","amountMinor":2850,"currency":"EUR"}`)
	publish(sentinel)
	waitFor("five diagnostics and two published decisions", func(ctx context.Context) (bool, error) {
		var diagnostics, published int
		err := database.Runtime.QueryRow(ctx, "SELECT (SELECT count(*) FROM payment_diagnostics),(SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL)").Scan(&diagnostics, &published)
		return diagnostics == 5 && published == 2, err
	})
	var payments, attempts, results int
	if err := database.Runtime.QueryRow(ctx, "SELECT (SELECT count(*) FROM payments),(SELECT count(*) FROM payment_attempts),(SELECT count(*) FROM outbox_events)").Scan(&payments, &attempts, &results); err != nil {
		t.Fatal(err)
	}
	if payments != 2 || attempts != 2 || results != 2 {
		t.Fatalf("payment counts %d %d %d", payments, attempts, results)
	}
	expected := map[string][]byte{}
	rows, err := database.Runtime.Query(ctx, `SELECT p.order_id,a.id,a.amount_minor,a.currency,a.decision,o.event_bytes FROM payments p JOIN payment_attempts a ON a.payment_id=p.id JOIN outbox_events o ON o.event_id=a.outcome_event_id`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var orderID, attemptID uuid.UUID
		var amount int64
		var currency, decision string
		var raw []byte
		if err := rows.Scan(&orderID, &attemptID, &amount, &currency, &decision, &raw); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		event, _, err := events.Decode(raw)
		if err != nil {
			rows.Close()
			t.Fatal(err)
		}
		var payload struct {
			AttemptID   uuid.UUID `json:"attemptId"`
			AmountMinor int64     `json:"amountMinor"`
			Currency    string    `json:"currency"`
			ResultCode  string    `json:"resultCode"`
		}
		if err := json.Unmarshal(event.Payload, &payload); err != nil || payload.AttemptID != attemptID || payload.AmountMinor != amount || payload.Currency != currency || event.OrderID != orderID.String() || event.PartitionKey != event.OrderID || event.AggregateVersion != 1 || amount != 2850 || currency != "EUR" {
			rows.Close()
			t.Fatalf("invalid stored outcome %s", raw)
		}
		if orderID.String() == approve.OrderID {
			if decision != "AUTHORIZED" || event.EventType != "payment.authorized" || event.CausationID != approve.EventID || payload.ResultCode != "APPROVED" {
				rows.Close()
				t.Fatal("wrong approval")
			}
		} else if orderID.String() == decline.OrderID {
			if decision != "FAILED" || event.EventType != "payment.failed" || event.CausationID != decline.EventID || payload.ResultCode != "DECLINED" {
				rows.Close()
				t.Fatal("wrong decline")
			}
		} else {
			rows.Close()
			t.Fatal("unexpected payment order")
		}
		expected[event.EventID] = raw
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(expected) != 2 {
		t.Fatal("missing decision events")
	}
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(events.PaymentTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	fetchCtx, cancelFetch := context.WithTimeout(ctx, 15*time.Second)
	defer cancelFetch()
	seen := map[string]bool{}
	for len(seen) < 2 {
		fetches := consumer.PollFetches(fetchCtx)
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			event, _, err := events.Decode(record.Value)
			if err != nil || !bytes.Equal(expected[event.EventID], record.Value) || string(record.Key) != event.OrderID {
				t.Errorf("unexpected broker outcome %s", record.Value)
				return
			}
			seen[event.EventID] = true
		})
	}
	var receiptCount int
	var draftReceipt bool
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*),bool_or(event_id=$1) FROM processed_events", draft.EventID).Scan(&receiptCount, &draftReceipt); err != nil || receiptCount != 8 || draftReceipt {
		t.Fatalf("unexpected receipts %d draft=%t %v", receiptCount, draftReceipt, err)
	}
	// Exercise the same database identity race across independent transactions.
	fixtureFile, err := os.Open(fixture)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := domain.LoadFixture(fixtureFile)
	fixtureFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	decisions := application.NewDecisions(database.Store, loaded)
	competing := approve
	competing.OrderID = uuid.NewString()
	competing.AggregateID = competing.OrderID
	competing.PartitionKey = competing.OrderID
	competing.CorrelationID = "concurrent-payment"
	competingAttempt := uuid.New()
	competing.Payload, err = json.Marshal(domain.PaymentRequest{AttemptID: competingAttempt, AmountMinor: 2850, Currency: "EUR"})
	if err != nil {
		t.Fatal(err)
	}
	held, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Rollback(ctx)
	orderID := uuid.MustParse(competing.OrderID)
	if _, err := held.Exec(ctx, "INSERT INTO payments(id,order_id,attempt_id,correlation_id,created_at) VALUES($1,$2,$3,$4,clock_timestamp())", uuid.New(), orderID, competingAttempt, competing.CorrelationID); err != nil {
		t.Fatal(err)
	}
	raceCtx, cancelRace := context.WithTimeout(ctx, 10*time.Second)
	defer cancelRace()
	raceResults := make(chan error, 2)
	for i := range 2 {
		event := competing
		event.EventID = uuid.NewString()
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			raceResults <- decisions.Consume(raceCtx, domain.BrokerRecord{Topic: events.OrderTopic, Partition: 0, Offset: int64(99000 + i), Key: []byte(event.OrderID), Value: raw})
		}()
	}
	waitFor("two contenders blocked on identity claim", func(ctx context.Context) (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%ClaimPayment%'").Scan(&count)
		return count == 2, err
	})
	if err := held.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-raceResults; err != nil {
			t.Fatal(err)
		}
	}
	waitFor("concurrent decision publication", func(ctx context.Context) (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL").Scan(&count)
		return count == 3, err
	})
	var paymentCount, attemptCount, outcomeCount int
	if err := database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM payments WHERE order_id=$1),(SELECT count(*) FROM payment_attempts WHERE id=$2),(SELECT count(*) FROM outbox_events WHERE order_id=$1)`, orderID, competingAttempt).Scan(&paymentCount, &attemptCount, &outcomeCount); err != nil || paymentCount != 1 || attemptCount != 1 || outcomeCount != 1 {
		t.Fatalf("concurrent payment effects %d %d %d %v", paymentCount, attemptCount, outcomeCount, err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM payment_attempts").Scan(&attempts); err != nil || attempts != 3 {
		t.Fatal("migration repeat changed decisions")
	}
	t.Log("two durable deterministic decisions, duplicate IDs and attempts suppressed, five conflicts quarantined, unrelated draft ignored, two exact initial Kafka outcomes and one concurrent decision")
}
