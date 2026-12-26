package projection_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-query-service/internal/api"
	"github.com/LuuVi2911/mealFlow/order-query-service/internal/projection"
	"github.com/LuuVi2911/mealFlow/order-query-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestProjectionReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	pg, err := postgres.Run(ctx, "postgres:17.6-alpine",
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(time.Minute)))
	if pg != nil {
		testcontainers.CleanupContainer(t, pg)
	}
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := projection.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../../../contracts/events/v1/fixtures/order.view-updated.json")
	if err != nil {
		t.Fatal(err)
	}
	event, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	second := event
	second.EventID = "fixture-view-2"
	second.AggregateVersion = 2
	encode := func(e events.Envelope) []byte {
		t.Helper()
		result, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	apply := func(store *projection.Store, body []byte) {
		t.Helper()
		if err := store.Apply(ctx, body); err != nil {
			t.Fatal(err)
		}
	}
	store := projection.New(pool)
	order := uuid.MustParse(event.OrderID)
	customer := uuid.MustParse("00000000-0000-4000-8000-000000000002")
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic)
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	send := func(body []byte) *kgo.Record {
		t.Helper()
		rec := &kgo.Record{Topic: events.OrderTopic, Key: []byte(event.OrderID), Value: body}
		if err := producer.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatal(err)
		}
		return rec
	}
	before := send([]byte("before-snapshot"))
	captured := fmt.Sprintf("%s:%d:%d\n", events.OrderTopic, before.Partition, before.Offset+1)
	boundary, err := projection.ReadBoundary(strings.NewReader(captured))
	if err != nil {
		t.Fatal(err)
	}
	for i := range int32(3) {
		if i != before.Partition {
			boundary[i] = 0
		}
	}
	poll := func(expected []byte) {
		t.Helper()
		client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(projection.Group),
			kgo.ConsumeTopics(events.OrderTopic), kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.DisableAutoCommit(), kgo.AdjustFetchOffsetsFn(boundary.Adjust))
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		fetch := client.PollRecords(ctx, 1)
		records := fetch.Records()
		if err := fetch.Err(); err != nil || len(records) != 1 || !bytes.Equal(records[0].Value, expected) {
			t.Fatalf("unexpected Kafka offset or contents: %v", err)
		}
		if err := store.Consume(ctx, records[0]); err != nil {
			t.Fatal(err)
		}
		if err := client.CommitRecords(ctx, records[0]); err != nil {
			t.Fatal(err)
		}
	}
	send(encode(second))
	poll(encode(second))
	var version int64
	if err := pool.QueryRow(ctx, "SELECT version FROM order_views WHERE order_id=$1", event.OrderID).Scan(&version); err != nil || version != 0 {
		t.Fatalf("gap became visible at version %d: %v", version, err)
	}
	if _, err := store.History(ctx, customer, order); !errors.Is(err, projection.ErrNotFound) {
		t.Fatalf("gap reached history: %v", err)
	}
	expected := append(append(append([]byte{}, encode(event)...), '\n'), encode(second)...)
	if err := store.VerifySnapshot(ctx, bytes.NewReader(expected)); err == nil {
		t.Fatal("snapshot verification accepted a gap")
	}
	store = projection.New(pool)
	send(raw)
	poll(raw)
	poison := []byte{0xff}
	bad := send(poison)
	poll(poison)
	var saved []byte
	if err := pool.QueryRow(ctx, "SELECT event_bytes FROM order_view_diagnostics").Scan(&saved); err != nil || !bytes.Equal(saved, poison) {
		t.Fatalf("malformed input was not durably isolated: %v", err)
	}
	apply(store, raw)
	second.EventID = "equivalent-view-2"
	apply(store, encode(second))
	if err := pool.QueryRow(ctx, "SELECT version FROM order_views WHERE order_id=$1", event.OrderID).Scan(&version); err != nil || version != 2 {
		t.Fatalf("repaired projection version %d: %v", version, err)
	}
	conflict := bytes.ReplaceAll(encode(second), []byte("00000000-0000-4000-8000-000000000002"), []byte("00000000-0000-4000-8000-000000000003"))
	if err := store.Apply(ctx, conflict); err == nil {
		t.Fatal("accepted conflicting receipt")
	}
	second.EventID = "different-owner"
	second.AggregateVersion = 3
	second.Payload = bytes.ReplaceAll(second.Payload, []byte("00000000-0000-4000-8000-000000000002"), []byte("00000000-0000-4000-8000-000000000003"))
	if err := store.Apply(ctx, encode(second)); err == nil {
		t.Fatal("accepted owner change")
	}
	if err := store.VerifySnapshot(ctx, bytes.NewReader(expected)); err != nil {
		t.Fatalf("replayed snapshot differs: %v", err)
	}
	if err := store.VerifySnapshot(ctx, bytes.NewReader(encode(event))); err == nil {
		t.Fatal("snapshot verification accepted an extra version")
	}
	store = projection.New(pool)
	if err := projection.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	resolve := func(snapshot []byte, offset int64) error {
		return store.ResolveDiagnostic(ctx, bytes.NewReader(snapshot), bad.Partition, offset, "verified against Command")
	}
	if err := resolve(encode(event), bad.Offset); err == nil {
		t.Fatal("resolved a diagnostic against an incomplete snapshot")
	}
	if err := resolve(expected, bad.Offset+1); err == nil {
		t.Fatal("resolved an unknown coordinate")
	}
	if err := resolve(expected, bad.Offset); err != nil {
		t.Fatal(err)
	}
	if err := resolve(expected, bad.Offset); err == nil {
		t.Fatal("overwrote the resolution")
	}
	var reason string
	if err := pool.QueryRow(ctx, "SELECT event_bytes, resolution FROM order_view_diagnostics WHERE partition=$1 AND offset_no=$2", bad.Partition, bad.Offset).Scan(&saved, &reason); err != nil || !bytes.Equal(saved, poison) || reason != "verified against Command" {
		t.Fatalf("diagnostic audit missing: %v", err)
	}
	// A later bad record must still block reads after the first was resolved.
	next := send(poison)
	poll(poison)
	var pending int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM order_view_diagnostics WHERE resolved_at IS NULL").Scan(&pending); err != nil || pending != 1 {
		t.Fatalf("pending diagnostics = %d, err=%v", pending, err)
	}
	if err := resolve(expected, next.Offset); err != nil {
		t.Fatal(err)
	}
	if err := projection.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	history, err := store.History(ctx, customer, order)
	if err != nil || len(history) != 2 || history[0].Version != 1 || history[1].Version != 2 {
		t.Fatalf("history mismatch: %v %v", history, err)
	}
	if _, err := store.History(ctx, uuid.New(), order); !errors.Is(err, projection.ErrNotFound) {
		t.Fatalf("foreign history: %v", err)
	}
	page, err := store.List(ctx, customer, 1, "")
	if err != nil || len(page.Orders) != 1 || page.Orders[0].Version != 2 {
		t.Fatalf("summary mismatch: %v %v", page, err)
	}
	page, err = store.List(ctx, uuid.New(), 1, "")
	if err != nil || len(page.Orders) != 0 {
		t.Fatalf("foreign summary: %v %v", page, err)
	}
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := tokens.Issue(customer.String(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := tokens.Issue(uuid.NewString(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	driver, err := tokens.Issue(customer.String(), auth.Driver)
	if err != nil {
		t.Fatal(err)
	}
	handler := api.NewRouter(store, verifier, nil)
	for _, tc := range []struct {
		path, token string
		want        int
	}{
		{"/orders", owner, 200},
		{"/orders?minVersion=2", owner, 400},
		{"/orders?orderId=" + order.String() + "&minVersion=2", owner, 200},
		{"/orders?orderId=" + order.String() + "&minVersion=3", owner, 503},
		{"/orders?orderId=" + order.String() + "&minVersion=3", foreign, 404},
		{"/orders/" + order.String() + "/history?orderId=" + uuid.NewString() + "&minVersion=2", owner, 400},
		{"/orders?limit=bad", owner, 400},
		{"/orders", driver, 403},
		{"/orders", "invalid", 401},
		{"/orders/" + order.String() + "/history", owner, 200},
		{"/orders/" + order.String() + "/history", foreign, 404},
	} {
		req := httptest.NewRequest("GET", tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+tc.token)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != tc.want {
			t.Fatalf("%s received %d, want %d", tc.path, res.Code, tc.want)
		}
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM order_view_history").Scan(&count); err != nil || count != 2 {
		t.Fatalf("unexpected history length %d: %v", count, err)
	}
}
