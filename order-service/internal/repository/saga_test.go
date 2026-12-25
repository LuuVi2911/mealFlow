package repository_test

import (
	"os"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
)

func TestSagaMigration(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	migrate := func(direction string) {
		t.Helper()
		sql, err := os.ReadFile("migrations/000007_order_saga." + direction + ".sql")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.Admin.Exec(ctx, string(sql)); err != nil {
			t.Fatal(err)
		}
	}
	migrate("down")
	id, ticket, dispatch := uuid.New(), uuid.New(), uuid.New()
	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO orders(id,customer_id,status,version,created_at,expires_at,correlation_id,ticket_id,kitchen_status,delivery_status)
		VALUES($1,$2,'CONFIRMED',4,$3,$4,'fixture',$5,'PREPARING','WAITING_FOR_DRIVER')`, id, uuid.New(), now, now.Add(5*time.Minute), uuid.New()); err != nil {
		t.Fatal(err)
	}
	for i, event := range []struct {
		id   uuid.UUID
		kind string
	}{{ticket, "order.restaurant-requested"}, {dispatch, "order.delivery-requested"}} {
		if _, err := database.Runtime.Exec(ctx, `INSERT INTO outbox_events(event_id,topic,partition_key,aggregate_id,aggregate_version,ordinal,event_bytes)
			VALUES($1,'mealflow.order.events.v1',$2,$3,$4,0,$5)`, event.id, id.String(), id, i+3, []byte(`{"eventType":"`+event.kind+`"}`)); err != nil {
			t.Fatal(err)
		}
	}
	migrate("up")
	var ok bool
	if err := database.Runtime.QueryRow(ctx, `SELECT count(*)=2 AND bool_and(state='WAITING' AND
		((step='READINESS' AND request_event_id=$2) OR (step='DISPATCH' AND request_event_id=$3)))
		FROM order_saga WHERE order_id=$1`, id, ticket, dispatch).Scan(&ok); err != nil || !ok {
		t.Fatalf("outstanding handoffs lost: %v", err)
	}
}
