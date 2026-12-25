package application_test

import (
	"encoding/json"
	"os"
	"testing"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/testutil"
	"github.com/google/uuid"
)

func TestDriverStatusStream(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	inbox := application.NewNotifications(database.Store, nil)
	raw, err := os.ReadFile("../../../contracts/events/v1/fixtures/delivery.driver-status-changed.json")
	if err != nil {
		t.Fatal(err)
	}
	event, _, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	driver := uuid.MustParse(event.AggregateID)
	send := func(version, offset int64, status string) {
		t.Helper()
		event.AggregateVersion = version
		event.EventID = uuid.NewString()
		event.Payload, err = json.Marshal(map[string]any{"driverId": driver, "status": status})
		if err != nil {
			t.Fatal(err)
		}
		raw, err = json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		record := domain.BrokerRecord{Topic: events.DeliveryTopic, Key: []byte(driver.String()), Value: raw, Offset: offset}
		if err := inbox.Consume(ctx, record); err != nil {
			t.Fatal(err)
		}
		if err := inbox.Consume(ctx, record); err != nil {
			t.Fatal(err)
		}
	}
	send(4, 0, "BUSY")
	send(2, 1, "AVAILABLE")
	send(4, 2, "BUSY")
	send(5, 3, "AVAILABLE")
	for range 2 {
		replica := application.NewNotifications(database.Store, nil)
		batch, err := replica.ReadStream(ctx, driver, 0, false, 10)
		if err != nil || batch.Resync || batch.HighWater != 2 || len(batch.Entries) != 2 {
			t.Fatalf("driver stream bounds %d %d %v", batch.HighWater, len(batch.Entries), err)
		}
		for i, entry := range batch.Entries {
			data, err := entry.StreamData()
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]any
			if err := json.Unmarshal(data, &fields); err != nil || len(fields) != 2 || fields["version"] != float64(i+4) || fields["status"] != []string{"BUSY", "AVAILABLE"}[i] {
				t.Fatalf("invalid driver snapshot %s %v", data, err)
			}
		}
	}
	other, err := inbox.ReadStream(ctx, uuid.New(), 0, false, 10)
	if err != nil || other.HighWater != 0 || len(other.Entries) != 0 {
		t.Fatal("snapshot leaked across recipients")
	}
	mixed, err := inbox.ReadStreams(ctx, []application.StreamCursor{
		{Recipient: driver, After: 1},
		{Recipient: uuid.New()},
		{Recipient: driver, After: 0, Fresh: true},
		{Recipient: driver, After: 3},
	}, 10)
	if err != nil || len(mixed) != 4 {
		t.Fatalf("read mixed batch: %+v %v", mixed, err)
	}
	if len(mixed[0].Batch.Entries) != 1 || mixed[0].Batch.Entries[0].DriverVersion != 5 ||
		len(mixed[1].Batch.Entries) != 0 || mixed[1].Batch.HighWater != 0 ||
		!mixed[2].Batch.Resync || mixed[2].Batch.HighWater != 2 || mixed[3].Err != application.ErrInvalidCursor {
		t.Fatalf("cross-recipient or cursor mismatch: %+v", mixed)
	}
	var ok bool
	if err := database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM notifications WHERE order_id IS NULL)=2
		AND NOT EXISTS (SELECT FROM notification_deliveries) AND NOT EXISTS (SELECT FROM outbox_events)`).Scan(&ok); err != nil || !ok {
		t.Fatalf("unexpected order effects: %v", err)
	}
}
