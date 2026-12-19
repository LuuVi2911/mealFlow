package application_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"database/sql"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/application"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/testutil"
	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKitchenIntake(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx, "mealflow_restaurant_r04")
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	// Upgrade an existing v2 catalog and outbox fixture, preserving both.
	conn, err := sql.Open("pgx", database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	driver, err := postgres.WithInstance(conn, &postgres.Config{})
	if err != nil {
		t.Fatal(err)
	}
	source, err := iofs.New(os.DirFS("../repository/migrations"), ".")
	if err != nil {
		t.Fatal(err)
	}
	migrator, err := migrate.NewWithInstance("iofs", source, "postgres", driver)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Migrate(2); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		t.Fatal(err)
	}
	if sourceErr, dbErr := migrator.Close(); sourceErr != nil || dbErr != nil {
		t.Fatalf("close migration: %v %v", sourceErr, dbErr)
	}
	if err := repository.SeedCatalog(ctx, database.Runtime); err != nil {
		t.Fatal(err)
	}
	store := repository.New(database.Runtime)
	catalog := application.NewCatalog(store)
	restaurantID := uuid.MustParse("00000000-0000-4000-8000-000000000301")
	ownerID := uuid.MustParse("00000000-0000-4000-8000-000000000101")
	foodID := uuid.MustParse("00000000-0000-4000-8000-000000000601")
	command := application.Command{RestaurantID: restaurantID, OwnerID: ownerID, RequestID: "menu-edit-fixture", CorrelationID: "menu-edit-corr"}
	changedName := "Later catalog name"
	changedPrice := int64(1400)
	if _, err := catalog.Update(ctx, command, foodID, domain.FoodPatch{ExpectedVersion: 1, Name: &changedName, UnitPriceMinor: &changedPrice}); err != nil {
		t.Fatal(err)
	}
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic, events.RestaurantTopic)
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	publicKey, err := x509.MarshalPKIXPublicKey(tokens.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(t.TempDir(), "public.pem")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicKey}), 0o600); err != nil {
		t.Fatal(err)
	}
	url := testutil.StartRestaurant(t, ctx, database, testutil.UserFixture{PublicKeyPath: keyPath}, brokers...)
	req, err := http.NewRequestWithContext(ctx, "POST", url+"/restaurants/"+restaurantID.String()+"/orders", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+tokens.Valid)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("public kitchen intake route %d", resp.StatusCode)
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	raw, err := os.ReadFile("testdata/kitchen-request-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	request, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	publish := func(event events.Envelope, valid bool) {
		t.Helper()
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = events.Decode(raw)
		if (err == nil) != valid {
			t.Fatalf("fixture validation: %v", err)
		}
		if err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.OrderTopic, Key: []byte(event.OrderID), Value: raw}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	publish(request, true)
	publish(request, true)
	repeat := request
	repeat.EventID = uuid.NewString()
	publish(repeat, true)
	var changed map[string]any
	if err := json.Unmarshal(request.Payload, &changed); err != nil {
		t.Fatal(err)
	}
	changed["restaurantNote"] = "conflicting note"
	conflict := request
	conflict.EventID = uuid.NewString()
	conflict.Payload, err = json.Marshal(changed)
	if err != nil {
		t.Fatal(err)
	}
	publish(conflict, true)
	changed["restaurantId"] = uuid.NewString()
	unknown := request
	unknown.EventID = uuid.NewString()
	unknown.OrderID = uuid.NewString()
	unknown.AggregateID = unknown.OrderID
	unknown.PartitionKey = unknown.OrderID
	unknown.Payload, err = json.Marshal(changed)
	if err != nil {
		t.Fatal(err)
	}
	publish(unknown, true)
	changed["restaurantId"] = restaurantID
	changed["destinationId"] = "HOME_02"
	invalid := request
	invalid.EventID = uuid.NewString()
	invalid.Payload, err = json.Marshal(changed)
	if err != nil {
		t.Fatal(err)
	}
	publish(invalid, false)
	unrelated := request
	unrelated.EventID = uuid.NewString()
	unrelated.EventType = "order.payment-requested"
	unrelated.OrderID = uuid.NewString()
	unrelated.AggregateID = unrelated.OrderID
	unrelated.PartitionKey = unrelated.OrderID
	unrelated.Payload = json.RawMessage(`{"attemptId":"fixture-attempt","amountMinor":2850,"currency":"EUR"}`)
	publish(unrelated, true)
	waitFor := func(label string, check func(context.Context) (bool, error)) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		ticker := time.NewTicker(5 * time.Millisecond)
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
				t.Fatalf("timeout waiting for %s", label)
			case <-ticker.C:
			}
		}
	}
	waitFor("ticket and diagnostics", func(ctx context.Context) (bool, error) {
		var tickets, diagnostics, receipts int
		err := database.Runtime.QueryRow(ctx, "SELECT (SELECT count(*) FROM restaurant_orders),(SELECT count(*) FROM kitchen_diagnostics),(SELECT count(*) FROM processed_events)").Scan(&tickets, &diagnostics, &receipts)
		return tickets == 1 && diagnostics == 3 && receipts == 4, err
	})
	// A later catalog archive cannot mutate the stored kitchen line.
	if _, err := catalog.Archive(ctx, command, foodID, 2); err != nil {
		t.Fatal(err)
	}
	var ticketID, storedOwner, storedRestaurant uuid.UUID
	var status, note, correlation, cause string
	var created, deadline time.Time
	var version int64
	if err := database.Runtime.QueryRow(ctx, "SELECT id,owner_user_id,restaurant_id,status,version,restaurant_note,created_at,response_deadline,correlation_id,request_event_id FROM restaurant_orders WHERE order_id=$1", request.OrderID).Scan(&ticketID, &storedOwner, &storedRestaurant, &status, &version, &note, &created, &deadline, &correlation, &cause); err != nil {
		t.Fatal(err)
	}
	if ticketID == uuid.Nil || storedOwner != ownerID || storedRestaurant != restaurantID || status != "PENDING" || version != 1 || note != "Extra sauce" || deadline.Sub(created) != 2*time.Minute || correlation != request.CorrelationID || cause != request.EventID {
		t.Fatalf("incorrect ticket identity or deadline")
	}
	var storedFood uuid.UUID
	var name, lineNote string
	var quantity int32
	var options []byte
	if err := database.Runtime.QueryRow(ctx, "SELECT food_id,name,quantity,options,note FROM restaurant_order_items WHERE ticket_id=$1 AND line_no=1", ticketID).Scan(&storedFood, &name, &quantity, &options, &lineNote); err != nil {
		t.Fatal(err)
	}
	var selected []struct {
		OptionID string `json:"optionId"`
		Name     string `json:"name"`
	}
	if err := json.Unmarshal(options, &selected); err != nil || storedFood != foodID || name != "Veggie Bowl" || quantity != 2 || lineNote != "No onions" || len(selected) != 1 || selected[0].OptionID != "opt-sauce" || selected[0].Name != "Sauce" {
		t.Fatal("kitchen snapshot changed with catalog edits")
	}
	waitFor("ticket outbox publication", func(ctx context.Context) (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE aggregate_kind='ticket' AND published_at IS NOT NULL").Scan(&count)
		return count == 1, err
	})
	var ticketEvents int
	var storedEvent []byte
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE aggregate_kind='ticket'").Scan(&ticketEvents); err != nil || ticketEvents != 1 {
		t.Fatal("duplicate ticket event")
	}
	if err := database.Runtime.QueryRow(ctx, "SELECT event_bytes FROM outbox_events WHERE aggregate_kind='ticket' AND aggregate_id=$1", ticketID).Scan(&storedEvent); err != nil {
		t.Fatal(err)
	}
	envelope, _, err := events.Decode(storedEvent)
	if err != nil {
		t.Fatal(err)
	}
	var payload struct {
		TicketID         uuid.UUID `json:"ticketId"`
		RestaurantID     uuid.UUID `json:"restaurantId"`
		OwnerUserID      uuid.UUID `json:"ownerUserId"`
		ResponseDeadline time.Time `json:"responseDeadline"`
	}
	if err := json.Unmarshal(envelope.Payload, &payload); err != nil || envelope.EventType != "restaurant.ticket-created" || envelope.OrderID != request.OrderID || envelope.PartitionKey != request.OrderID || envelope.CorrelationID != correlation || envelope.CausationID != cause || payload.TicketID != ticketID || payload.OwnerUserID != ownerID || payload.RestaurantID != restaurantID || !payload.ResponseDeadline.Equal(deadline) {
		t.Fatal("incorrect owner notification event")
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(events.RestaurantTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	fetchCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	seen := false
	for !seen {
		fetches := reader.PollFetches(fetchCtx)
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			event, _, err := events.Decode(record.Value)
			if err != nil {
				t.Error(err)
				return
			}
			if event.EventType == "restaurant.ticket-created" {
				if !bytes.Equal(record.Value, storedEvent) || string(record.Key) != request.OrderID {
					t.Error("ticket Kafka bytes changed")
				}
				seen = true
			}
		})
	}
	t.Log("existing v2 catalog preserved, one PENDING ticket and one owner fact, exact two-minute deadline, frozen original food/options/notes despite edit/archive, duplicate and invalid input handling verified")
}
