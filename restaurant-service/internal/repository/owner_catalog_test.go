package repository_test

import (
	"database/sql"
	"os"
	"testing"

	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/testutil"
	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

func TestOwnerCatalogMigration(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx, "mealflow_restaurant")
	// Apply the original R01 migration through the migration runner and populate
	// its fixture before upgrading, as an existing deployment would.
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
	if err := migrator.Steps(1); err != nil {
		t.Fatal(err)
	}
	if sourceErr, dbErr := migrator.Close(); sourceErr != nil || dbErr != nil {
		t.Fatalf("close migration: %v %v", sourceErr, dbErr)
	}
	if err := repository.SeedCatalog(ctx, database.Runtime); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	var restaurants, foods, replayRows, outbox int
	err = database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM restaurants WHERE version=1),
        (SELECT count(*) FROM food_items WHERE version=1),
        (SELECT count(*) FROM food_items WHERE create_fingerprint IS NOT NULL OR create_response IS NOT NULL),
        (SELECT count(*) FROM outbox_events)`).Scan(&restaurants, &foods, &replayRows, &outbox)
	if err != nil {
		t.Fatal(err)
	}
	if restaurants != 2 || foods != 5 || replayRows != 0 || outbox != 0 {
		t.Fatalf("migration changed fixture: %d %d %d %d", restaurants, foods, replayRows, outbox)
	}
	t.Log("R01 fixture survived migration 2 and its replay")
}
