package migrations_test

import (
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/testutil"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/google/uuid"
)

func TestDispatchMigration(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	// The disposable v2 schema is empty. Bring it to v1 to simulate upgrading
	// a previously deployed D01 database with existing waiting delivery data.
	migrator, err := migrate.New("file://.", database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Steps(-1); err != nil {
		t.Fatal(err)
	}
	sourceErr, dbErr := migrator.Close()
	if sourceErr != nil || dbErr != nil {
		t.Fatalf("close migrator: %v %v", sourceErr, dbErr)
	}
	id, order, ref, driver := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	created := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO drivers(id) VALUES($1);`, driver); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO driver_availability(driver_id,zone_id,status,version,available_since,updated_at) VALUES($1,'A','AVAILABLE',2,$2,$2)`, driver, created); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO deliveries(id,order_id,delivery_ref,pickup_id,pickup_zone,destination_zone,route_version,status,version,created_at,dispatch_deadline,correlation_id,request_event_id,terms_fingerprint) VALUES($1,$2,$3,'REST_01','A','B',1,'WAITING_FOR_DRIVER',1,$4,$5,'fixture','fixture', $6)`, id, order, ref, created, created.Add(5*time.Minute), make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	var next, deadline time.Time
	var round int32
	var status string
	if err := database.Runtime.QueryRow(ctx, `SELECT next_match_at,dispatch_deadline,round_no,status FROM deliveries WHERE id=$1`, id).Scan(&next, &deadline, &round, &status); err != nil {
		t.Fatal(err)
	}
	if !next.Equal(created) || !deadline.Equal(created.Add(5*time.Minute)) || round != 1 || status != "WAITING_FOR_DRIVER" {
		t.Fatalf("migration changed fixture %s %s %d %s", next, deadline, round, status)
	}
	var current string
	if err := database.Runtime.QueryRow(ctx, `SELECT status FROM driver_availability WHERE driver_id=$1 AND current_offer_id IS NULL`, driver).Scan(&current); err != nil || current != "AVAILABLE" {
		t.Fatalf("migration changed availability %s %v", current, err)
	}
	t.Log("existing v1 driver and waiting delivery upgraded with round 1, original deadline and initial due time")
}
