package repository_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestOrderTransitions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	database := testutil.NewDatabase(t, ctx)
	queries := db.New(database.Runtime)
	makeDraft := func(t *testing.T) db.Order {
		t.Helper()
		var result db.Order
		err := database.Store.WithTx(ctx, func(q *db.Queries) error {
			var err error
			result, err = repository.CreateDraft(ctx, q, domain.DraftIdentity{
				ID: uuid.New(), CustomerID: uuid.New(), RestaurantID: uuid.New(), CorrelationID: uuid.NewString(),
			})
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if result.ExpiresAt.Time.Sub(result.CreatedAt.Time) != domain.DraftLifetime {
			t.Fatal("incorrect persisted deadline")
		}
		return result
	}
	apply := func(t *testing.T, id uuid.UUID, input domain.Transition) (repository.AppliedTransition, error) {
		t.Helper()
		var result repository.AppliedTransition
		err := database.Store.WithTx(ctx, func(q *db.Queries) error {
			locked, err := q.LockOrder(ctx, id)
			if err != nil {
				return err
			}
			result, err = repository.ApplyLocked(ctx, q, locked, input)
			return err
		})
		return result, err
	}
	for _, test := range []struct {
		name      string
		foodFirst bool
	}{
		{name: "food first", foodFirst: true},
		{name: "driver first", foodFirst: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			draft := makeDraft(t)
			attempt, ticket, delivery, assignment := uuid.New(), uuid.New(), uuid.New(), uuid.New()
			for _, fact := range []domain.Transition{
				{Kind: domain.Checkout, PaymentAttemptID: attempt},
				{Kind: domain.PaymentAuthorized, PaymentAttemptID: attempt},
				{Kind: domain.RestaurantAccepted, TicketID: ticket},
				{Kind: domain.PreparationStarted, TicketID: ticket},
			} {
				if result, err := apply(t, draft.ID, fact); err != nil || !result.Changed {
					t.Fatalf("%s: %+v %v", fact.Kind, result, err)
				}
			}
			first := domain.Transition{Kind: domain.DriverAssigned, DeliveryID: delivery, AssignmentID: assignment}
			second := domain.Transition{Kind: domain.FoodReady, TicketID: ticket}
			if test.foodFirst {
				first, second = second, first
			}
			result, err := apply(t, draft.ID, first)
			if err != nil || result.State.Status != domain.Confirmed || result.GrantID != uuid.Nil {
				t.Fatalf("one precursor produced grant: %+v %v", result, err)
			}
			grantRows, err := queries.OrderPickupGrants(ctx, draft.ID)
			if err != nil || len(grantRows) != 0 {
				t.Fatalf("early grants: %v %v", grantRows, err)
			}
			// Hold the row until two independent transactions are demonstrably waiting,
			// then release both to race the same second fact.
			held, err := database.Runtime.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer held.Rollback(ctx)
			if _, err := held.Exec(ctx, "SELECT id FROM orders WHERE id=$1 FOR UPDATE", draft.ID); err != nil {
				t.Fatal(err)
			}
			start := make(chan struct{})
			type outcome struct {
				result repository.AppliedTransition
				err    error
			}
			results := make(chan outcome, 2)
			for range 2 {
				go func() {
					<-start
					result, err := apply(t, draft.ID, second)
					results <- outcome{result: result, err: err}
				}()
			}
			close(start)
			barrierCtx, cancelBarrier := context.WithTimeout(ctx, 5*time.Second)
			defer cancelBarrier()
			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			for {
				var waiting int
				if err := database.Runtime.QueryRow(barrierCtx, "SELECT count(*) FROM pg_stat_activity WHERE usename=current_user AND wait_event_type='Lock' AND query LIKE '%LockOrder%'").Scan(&waiting); err != nil {
					t.Fatal(err)
				}
				if waiting == 2 {
					break
				}
				select {
				case <-barrierCtx.Done():
					t.Fatal("both transition transactions did not wait for the order lock")
				case <-ticker.C:
				}
			}
			if err := held.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			var changes int
			for range 2 {
				select {
				case result := <-results:
					if result.err != nil {
						t.Fatal(result.err)
					}
					if result.result.Changed {
						changes++
						if result.result.GrantID == uuid.Nil {
							t.Fatal("missing durable grant decision")
						}
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if changes != 1 {
				t.Fatalf("expected one winning fact, got %d", changes)
			}
			t.Log("two independent sessions waited on the order lock; exactly one pickup grant committed")
			row, err := queries.GetOrder(ctx, draft.ID)
			if err != nil || row.Status != string(domain.ReadyForPickup) || row.Version != 7 {
				t.Fatalf("persisted order %+v %v", row, err)
			}
			history, err := queries.OrderHistory(ctx, draft.ID)
			if err != nil || len(history) != 7 {
				t.Fatalf("history count %d %v", len(history), err)
			}
			grantRows, err = queries.OrderPickupGrants(ctx, draft.ID)
			if err != nil || len(grantRows) != 1 || grantRows[0].AssignmentID != assignment || grantRows[0].OrderVersion != 7 {
				t.Fatalf("grant rows %+v %v", grantRows, err)
			}
			// Independent database constraint, not just application protection.
			duplicate := grantRows[0]
			err = queries.InsertPickupGrant(ctx, db.InsertPickupGrantParams{
				ID: uuid.New(), OrderID: duplicate.OrderID, DeliveryID: duplicate.DeliveryID,
				AssignmentID: duplicate.AssignmentID, OrderVersion: duplicate.OrderVersion, AuthorizedAt: duplicate.AuthorizedAt,
			})
			assertConstraint(t, err, "23505")

			before := len(history)
			err = queries.InsertHistory(ctx, db.InsertHistoryParams{
				OrderID: draft.ID, Version: row.Version, OrderStatus: row.Status, Cause: "duplicate", OccurredAt: row.CreatedAt,
			})
			assertConstraint(t, err, "23505")
			history, err = queries.OrderHistory(ctx, draft.ID)
			if err != nil || len(history) != before {
				t.Fatalf("invalid history mutation %v %v", history, err)
			}
		})
	}
	t.Run("expired and cancelled terminal", func(t *testing.T) {
		draft := makeDraft(t)
		first, err := apply(t, draft.ID, domain.Transition{Kind: domain.Cancel})
		if err != nil || first.State.Status != domain.Cancelled {
			t.Fatalf("cancel: %+v %v", first, err)
		}
		// Expired initial fixture uses historical DB creation/expiry timestamps;
		// the repository, not a direct state edit, applies the terminal transition.
		created := time.Now().UTC().Truncate(time.Microsecond).Add(-domain.DraftLifetime - time.Minute)
		old, err := queries.CreateOrder(ctx, db.CreateOrderParams{
			ID: uuid.New(), CustomerID: uuid.New(), CorrelationID: uuid.NewString(),
			CreatedAt: pgtype.Timestamptz{Time: created, Valid: true}, ExpiresAt: pgtype.Timestamptz{Time: created.Add(domain.DraftLifetime), Valid: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		expired, err := apply(t, old.ID, domain.Transition{Kind: domain.Checkout, PaymentAttemptID: uuid.New()})
		if err != nil || expired.State.Status != domain.Expired {
			t.Fatalf("expiry: %+v %v", expired, err)
		}
		for _, id := range []uuid.UUID{draft.ID, old.ID} {
			result, err := apply(t, id, domain.Transition{Kind: domain.PaymentAuthorized, PaymentAttemptID: uuid.New()})
			if err != nil || result.Changed || !result.State.Status.Terminal() {
				t.Fatalf("terminal changed: %+v %v", result, err)
			}
			grants, err := queries.OrderPickupGrants(ctx, id)
			if err != nil || len(grants) != 0 {
				t.Fatalf("terminal grants: %+v %v", grants, err)
			}
		}
	})
	t.Run("database constraints and migration rerun", func(t *testing.T) {
		draft := makeDraft(t)
		_, err := database.Runtime.Exec(ctx, "UPDATE orders SET expires_at=created_at+interval '6 minutes' WHERE id=$1", draft.ID)
		assertConstraint(t, err, "23514")
		_, err = database.Runtime.Exec(ctx, "INSERT INTO draft_items (order_id,line_no,food_id,quantity) VALUES ($1,1,$2,0)", draft.ID, uuid.New())
		assertConstraint(t, err, "23514")
		_, err = database.Runtime.Exec(ctx, "UPDATE orders SET status='READY_FOR_PICKUP' WHERE id=$1", draft.ID)
		assertConstraint(t, err, "23514")
		_, err = database.Runtime.Exec(ctx, "INSERT INTO command_results (actor_id,operation,idempotency_key,order_id,fingerprint,response_status,response_bytes) VALUES ($1,'checkout','one',$2,$3,200,$4)", draft.CustomerID, draft.ID, make([]byte, 32), []byte("{}"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = database.Runtime.Exec(ctx, "INSERT INTO command_results (actor_id,operation,idempotency_key,order_id,fingerprint,response_status,response_bytes) VALUES ($1,'checkout','one',$2,$3,200,$4)", draft.CustomerID, draft.ID, make([]byte, 32), []byte("{}"))
		assertConstraint(t, err, "23505")
		_, err = database.Runtime.Exec(ctx, "INSERT INTO processed_events (consumer_name,event_id) VALUES ('workflow','one')")
		if err != nil {
			t.Fatal(err)
		}
		_, err = database.Runtime.Exec(ctx, "INSERT INTO processed_events (consumer_name,event_id) VALUES ('workflow','one')")
		assertConstraint(t, err, "23505")
		_, err = database.Runtime.Exec(ctx, "INSERT INTO outbox_events (event_id,topic,partition_key,aggregate_id,aggregate_version,ordinal,event_bytes) VALUES ($1,'mealflow.order.events.v1',$2,$3,1,0,$4)", uuid.New(), draft.ID.String(), draft.ID, []byte("{}"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = database.Runtime.Exec(ctx, "INSERT INTO outbox_events (event_id,topic,partition_key,aggregate_id,aggregate_version,ordinal,event_bytes) VALUES ($1,'mealflow.order.events.v1',$2,$3,1,0,$4)", uuid.New(), draft.ID.String(), draft.ID, []byte("{}"))
		assertConstraint(t, err, "23505")
		if err := migrations.Up(database.MigrationURL); err != nil {
			t.Fatal(err)
		}
		got, err := queries.GetOrder(ctx, draft.ID)
		if err != nil || got.Version != 1 {
			t.Fatalf("migration rerun disturbed fixture: %+v %v", got, err)
		}
	})
}

func assertConstraint(t *testing.T, err error, want string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != want {
		t.Fatalf("expected PostgreSQL constraint %s, got %v", want, err)
	}
}
