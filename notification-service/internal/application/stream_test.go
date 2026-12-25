package application_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/api"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestNotificationStreamReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	secondPool, err := pgxpool.New(ctx, database.RuntimeURL)
	if err != nil {
		t.Fatal(err)
	}
	defer secondPool.Close()
	first, second := application.NewNotifications(database.Store, nil), application.NewNotifications(repository.New(secondPool), nil)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	consumer, err := messaging.NewConsumer(brokers, "stream-replica-b", []string{events.OrderTopic}, second.Consume)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	customer, other, order, otherOrder := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	publish := func(recipient, orderID uuid.UUID, version int64, status string) {
		t.Helper()
		payload, err := json.Marshal(map[string]any{"customerId": recipient, "orderVersion": version, "orderStatus": status, "kitchenStatus": "READY", "deliveryStatus": "DRIVER_ASSIGNED"})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(events.Envelope{EventID: uuid.NewString(), EventType: "order.progress-updated", EventVersion: 1, OccurredAt: time.Now().UTC(), Producer: "order-service", AggregateID: orderID.String(), AggregateVersion: version, OrderID: orderID.String(), PartitionKey: orderID.String(), CorrelationID: "fixture", CausationID: "fixture", Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.OrderTopic, Key: []byte(orderID.String()), Value: raw}).FirstErr(); err != nil {
			t.Fatal(err)
		}
		for {
			n, err := consumer.PollOnce(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			if n == 1 {
				break
			}
		}
	}
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	policy := api.StreamPolicy{PollInterval: 10 * time.Millisecond, HeartbeatInterval: 100 * time.Millisecond, WriteTimeout: time.Second}
	firstServer := httptest.NewServer(api.NewRouterWithStreamPolicy(first, verifier, database.Store.Ready, policy))
	defer firstServer.Close()
	batched := application.NewStreamReader(second)
	readerCtx, stopReader := context.WithCancel(ctx)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		batched.Run(readerCtx)
	}()
	defer func() {
		stopReader()
		<-readerDone
	}()
	policy.Reader = batched
	secondServer := httptest.NewServer(api.NewRouterWithStreamPolicy(second, verifier, repository.New(secondPool).Ready, policy))
	defer secondServer.Close()
	gatewayA := testutil.StartGateway(t, ctx, firstServer.URL, tokens.PublicKey)
	gatewayB := testutil.StartGateway(t, ctx, secondServer.URL, tokens.PublicKey)
	customerToken, err := tokens.Issue(customer.String(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	otherToken, err := tokens.Issue(other.String(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	open := func(base, token, last string, want int) (*bufio.Reader, func()) {
		t.Helper()
		streamCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		req, err := http.NewRequestWithContext(streamCtx, "GET", base+"/notifications/stream", nil)
		if err != nil {
			stop()
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if last != "" {
			req.Header.Set("Last-Event-ID", last)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			stop()
			t.Fatal(err)
		}
		closeStream := func() { stop(); res.Body.Close() }
		if res.StatusCode != want {
			closeStream()
			t.Fatalf("stream returned %d want %d", res.StatusCode, want)
		}
		if want == 200 && !strings.HasPrefix(res.Header.Get("Content-Type"), "text/event-stream") {
			closeStream()
			t.Fatal("wrong SSE content type")
		}
		return bufio.NewReader(res.Body), closeStream
	}
	type frame struct {
		id, kind  string
		data      json.RawMessage
		heartbeat bool
	}
	readFrame := func(reader *bufio.Reader) (frame, error) {
		var result frame
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				return result, err
			}
			line = strings.TrimRight(line, "\r\n")
			if line == "" {
				return result, nil
			}
			if strings.HasPrefix(line, ":") {
				result.heartbeat = true
			}
			if value, ok := strings.CutPrefix(line, "id: "); ok {
				result.id = value
			}
			if value, ok := strings.CutPrefix(line, "event: "); ok {
				result.kind = value
			}
			if value, ok := strings.CutPrefix(line, "data: "); ok {
				result.data = json.RawMessage(value)
			}
		}
	}
	next := func(reader *bufio.Reader, wantID, wantKind string, version int64, wantOrder uuid.UUID) {
		t.Helper()
		for {
			f, err := readFrame(reader)
			if err != nil {
				t.Fatal(err)
			}
			if f.heartbeat {
				continue
			}
			if f.id != wantID || f.kind != wantKind {
				t.Fatalf("SSE frame %+v want %s %s", f, wantID, wantKind)
			}
			if version != 0 {
				var payload struct {
					OrderID      uuid.UUID `json:"orderId"`
					OrderVersion int64     `json:"orderVersion"`
					Status       string    `json:"status"`
				}
				if err := json.Unmarshal(f.data, &payload); err != nil || payload.OrderVersion != version || payload.OrderID != wantOrder || payload.Status == "" || version == 8 && payload.Status != "DELIVERED" {
					t.Fatalf("wrong SSE payload %s %v", f.data, err)
				}
			}
			return
		}
	}
	publish(customer, order, 5, "CONFIRMED")
	reader, closeFirst := open(gatewayA, customerToken, "0", 200)
	next(reader, "1", "order.progress-updated", 5, order)
	closeFirst()
	publish(customer, order, 6, "READY_FOR_PICKUP")
	publish(customer, order, 4, "CONFIRMED")
	publish(customer, order, 6, "READY_FOR_PICKUP")
	publish(other, otherOrder, 9, "DELIVERED")
	reader, closeResume := open(gatewayB, customerToken, "1", 200)
	defer closeResume()
	next(reader, "2", "order.progress-updated", 6, order)
	publish(customer, order, 7, "PICKED_UP")
	next(reader, "5", "order.progress-updated", 7, order)
	for {
		f, err := readFrame(reader)
		if err != nil {
			t.Fatal(err)
		}
		if f.heartbeat {
			break
		}
		t.Fatalf("unexpected extra event %+v", f)
	}
	closeResume()
	reader, closeOther := open(gatewayB, otherToken, "0", 200)
	next(reader, "1", "order.progress-updated", 9, otherOrder)
	closeOther()
	_, closeBad := open(gatewayA, customerToken, "wrong", 400)
	closeBad()
	_, closeFuture := open(gatewayA, otherToken, "5", 400)
	closeFuture()
	// Simulate retention on the isolated database, preserving recipient cursor
	// and order version watermark. Delete only the fixture's dependent rows.
	tx, err := database.Runtime.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{`DELETE FROM simulated_send_receipts WHERE delivery_id IN (SELECT d.id FROM notification_deliveries d JOIN notifications n ON n.id=d.notification_id WHERE n.recipient_id=$1 AND n.cursor<=4)`, `DELETE FROM notification_deliveries WHERE notification_id IN (SELECT id FROM notifications WHERE recipient_id=$1 AND cursor<=4)`, `DELETE FROM outbox_events WHERE aggregate_id IN (SELECT id FROM notifications WHERE recipient_id=$1 AND cursor<=4)`, `DELETE FROM notifications WHERE recipient_id=$1 AND cursor<=4`} {
		if _, err := tx.Exec(ctx, query, customer); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	reader, closeGap := open(gatewayA, customerToken, "1", 200)
	defer closeGap()
	next(reader, "5", "resync", 0, uuid.Nil)
	publish(customer, order, 6, "READY_FOR_PICKUP")
	publish(customer, order, 8, "DELIVERED")
	next(reader, "7", "order.progress-updated", 8, order)
	closeGap()
	reader, closeFresh := open(gatewayA, customerToken, "", 200)
	next(reader, "7", "resync", 0, uuid.Nil)
	closeFresh()
	// Short remaining token lifetime, verified in the service as well as Gateway.
	short, err := authfixtures.New(time.Now().Add(-auth.Lifetime + 4*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	shortVerifier, err := auth.NewVerifier(short.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	shortServer := httptest.NewServer(api.NewRouterWithStreamPolicy(second, shortVerifier, repository.New(secondPool).Ready, policy))
	defer shortServer.Close()
	shortToken, err := short.Issue(customer.String(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	reader, closeExpiry := open(shortServer.URL, shortToken, "7", 200)
	defer closeExpiry()
	started := time.Now()
	for {
		_, err := readFrame(reader)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("stream expiry: %v", err)
			}
			break
		}
	}
	if time.Since(started) > 7*time.Second {
		t.Fatal("stream remained open after JWT expiry")
	}
	t.Log("cross-replica resume, stale/equal order versions skipped, heartbeat, recipient isolation, retention resync and JWT expiry")
}
