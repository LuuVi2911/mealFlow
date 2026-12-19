package main

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestNotificationService(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	brokers := testutil.KafkaBrokers(t, ctx, events.OrderTopic, events.RestaurantTopic, events.DeliveryTopic, events.NotificationTopic)
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	public, err := x509.MarshalPKIXPublicKey(tokens.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "public.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: public}), 0o600); err != nil {
		t.Fatal(err)
	}
	address := testutil.FreeAddress(t)
	t.Setenv("NOTIFICATION_HTTP_ADDR", address)
	t.Setenv("NOTIFICATION_DATABASE_URL", database.RuntimeURL)
	t.Setenv("NOTIFICATION_MIGRATION_DATABASE_URL", database.MigrationURL)
	t.Setenv("NOTIFICATION_KAFKA_BROKERS", brokers[0])
	t.Setenv("NOTIFICATION_JWT_PUBLIC_KEY_FILE", path)
	t.Setenv("NOTIFICATION_SENDER_FIXTURE_FILE", "")
	t.Setenv("NOTIFICATION_SENDER_MAX_ATTEMPTS", "3")
	t.Setenv("NOTIFICATION_SENDER_LEASE_DURATION", "10s")
	t.Setenv("NOTIFICATION_SENDER_RETRY_DELAY", "1s")
	if err := run(ctx, []string{"migrate"}); err != nil {
		t.Fatal(err)
	}
	serverCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(serverCtx, []string{"serve"}) }()
	defer func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(15 * time.Second):
			t.Error("notification service did not drain")
		}
	}()
	waitFor := func(label string, check func() (bool, error)) {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			ready, err := check()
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
	waitFor("readiness", func() (bool, error) {
		req, err := http.NewRequestWithContext(ctx, "GET", "http://"+address+"/readyz", nil)
		if err != nil {
			return false, err
		}
		res, err := httpClient.Do(req)
		if err != nil {
			return false, nil
		}
		defer res.Body.Close()
		return res.StatusCode == 204, nil
	})
	customer, order := uuid.New(), uuid.New()
	payload, err := json.Marshal(map[string]any{"customerId": customer, "orderVersion": 1, "orderStatus": "DRAFT"})
	if err != nil {
		t.Fatal(err)
	}
	event := events.Envelope{EventID: uuid.NewString(), EventType: "order.progress-updated", EventVersion: 1, OccurredAt: time.Now().UTC(), Producer: "order-service", AggregateID: order.String(), AggregateVersion: 1, OrderID: order.String(), PartitionKey: order.String(), CorrelationID: "fixture", CausationID: "fixture-create", Payload: payload}
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.OrderTopic, Key: []byte(order.String()), Value: raw}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	waitFor("committed outbox publication", func() (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL AND aggregate_version=1").Scan(&count)
		return count == 1, err
	})
	token, err := tokens.Issue(customer.String(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, "GET", "http://"+address+"/notifications", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := httpClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var inbox []domain.NotificationView
	if err := json.NewDecoder(res.Body).Decode(&inbox); err != nil || res.StatusCode != 200 || len(inbox) != 1 || inbox[0].SourceEventID != event.EventID {
		t.Fatalf("live inbox %d %v %v", res.StatusCode, inbox, err)
	}
	waitFor("simulated sender result", func() (bool, error) {
		var count int
		err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL AND aggregate_version=2").Scan(&count)
		return count == 1, err
	})
	t.Log("normal migrate/serve, readiness, real broker intake and outbox, authenticated list, graceful worker drain")
}

func TestModuleSmoke(t *testing.T) {
	if serviceName != "notification-service" {
		t.Fatalf("unexpected service name: %q", serviceName)
	}
}
