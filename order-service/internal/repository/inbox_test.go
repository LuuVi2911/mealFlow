package repository_test

import (
	"database/sql"
	"os"
	"testing"

	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
)

func TestInboxMigration(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	// Disposable database only: return to the predecessor schema, populate its
	// durable receipt/pending fixture, then apply the forward migration normally.
	conn, err := sql.Open("pgx", database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	driver, err := postgres.WithInstance(conn, &postgres.Config{})
	if err != nil {
		t.Fatal(err)
	}
	source, err := iofs.New(os.DirFS("migrations"), ".")
	if err != nil {
		t.Fatal(err)
	}
	migrator, err := migrate.NewWithInstance("iofs", source, "postgres", driver)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Migrate(1); err != nil {
		t.Fatal(err)
	}
	if sourceErr, dbErr := migrator.Close(); sourceErr != nil || dbErr != nil {
		t.Fatalf("close migration: %v %v", sourceErr, dbErr)
	}
	const eventID = "existing-pending"
	orderID := uuid.New()
	raw := []byte(`{"fixture":"prior raw input"}`)
	if _, err := database.Runtime.Exec(ctx, "INSERT INTO processed_events(consumer_name,event_id) VALUES('workflow',$1)", eventID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO pending_events(consumer_name,event_id,order_id,dependency,event_bytes,topic,partition,offset_no,attempts) VALUES('workflow',$1,$2,'SOME_PREDECESSOR',$3,'mealflow.payment.events.v1',0,7,3)`, eventID, orderID, raw); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := database.Runtime.QueryRow(ctx, `SELECT count(*) FROM pending_events p JOIN processed_events r USING(consumer_name,event_id) WHERE p.event_id=$1 AND p.event_bytes=$2 AND p.attempts=3 AND p.event_key IS NULL AND p.event_headers='[]'::jsonb`, eventID, raw).Scan(&count); err != nil || count != 1 {
		t.Fatalf("existing pending input lost during migration: %d %v", count, err)
	}
	t.Log("existing receipt, raw pending bytes, coordinates and attempts retained across upgrade and rerun")
}
