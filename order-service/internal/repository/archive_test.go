package repository_test

import (
	"database/sql"
	"os"
	"testing"

	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
)

func TestArchiveMigration(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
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
	if err := migrator.Migrate(2); err != nil {
		t.Fatal(err)
	}
	if sourceErr, dbErr := migrator.Close(); sourceErr != nil || dbErr != nil {
		t.Fatalf("close migration: %v %v", sourceErr, dbErr)
	}
	orderID := uuid.New()
	if err := database.Store.WithTx(ctx, func(q *db.Queries) error {
		_, err := repository.CreateDraft(ctx, q, domain.DraftIdentity{ID: orderID, CustomerID: uuid.New(), CorrelationID: uuid.NewString()})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	var orders, history, archive int
	err = database.Runtime.QueryRow(ctx, `SELECT (SELECT count(*) FROM orders WHERE id=$1 AND status='DRAFT' AND version=1),(SELECT count(*) FROM order_history WHERE order_id=$1),(SELECT count(*) FROM event_archive)`, orderID).Scan(&orders, &history, &archive)
	if err != nil || orders != 1 || history != 1 || archive != 0 {
		t.Fatalf("archive migration changed existing Order data: %d %d %d %v", orders, history, archive, err)
	}
	t.Log("existing Order draft and history preserved across archive migration and replay")
}
