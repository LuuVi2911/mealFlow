package repository_test

import (
	"testing"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestViewPublication(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	customer := uuid.New()
	create := func(enabled bool) uuid.UUID {
		t.Helper()
		id := uuid.New()
		err := database.Store.WithTransaction(ctx, func(tx pgx.Tx) error {
			if enabled {
				if _, err := tx.Exec(ctx, "SET LOCAL mealflow.publish_order_views='on'"); err != nil {
					return err
				}
			}
			_, err := repository.CreateDraft(ctx, db.New(tx), domain.DraftIdentity{
				ID: id, CustomerID: customer, CorrelationID: uuid.NewString(),
			})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	disabled, enabled := create(false), create(true)
	lookup := func(query string, id uuid.UUID, dest any) {
		t.Helper()
		if err := database.Runtime.QueryRow(ctx, query, id).Scan(dest); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	lookup("SELECT count(*) FROM outbox_events WHERE aggregate_id=$1", disabled, &count)
	if count != 0 {
		t.Fatal("view publication enabled by default")
	}
	var raw []byte
	lookup("SELECT event_bytes FROM outbox_events WHERE aggregate_id=$1", enabled, &raw)
	view, route, err := events.Decode(raw)
	if err != nil || route.Consumer != "order-query-service" || view.OrderID != enabled.String() || view.AggregateVersion != 1 {
		t.Fatalf("invalid draft view: %v", err)
	}
}
