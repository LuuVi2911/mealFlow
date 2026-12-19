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
	// The disposable latest schema is empty. Bring it to v1 to simulate upgrading
	// a previously deployed D01 database with existing waiting delivery data.
	migrator, err := migrate.New("file://.", database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Migrate(1); err != nil {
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

func TestConsentMigration(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	migrator, err := migrate.New("file://.", database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Migrate(2); err != nil {
		t.Fatal(err)
	}
	sourceErr, dbErr := migrator.Close()
	if sourceErr != nil || dbErr != nil {
		t.Fatalf("close migrator: %v %v", sourceErr, dbErr)
	}
	delivery, driver, offer := uuid.New(), uuid.New(), uuid.New()
	created := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO drivers(id) VALUES($1)`, driver); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO deliveries(id,order_id,delivery_ref,pickup_id,pickup_zone,destination_zone,route_version,status,version,created_at,dispatch_deadline,correlation_id,request_event_id,terms_fingerprint,round_no,next_match_at) VALUES($1,$2,$3,'REST_01','A','B',1,'WAITING_FOR_DRIVER',1,$4,$5,'fixture','fixture',$6,1,$4)`, delivery, uuid.New(), uuid.New(), created, created.Add(5*time.Minute), make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO delivery_offers(id,delivery_id,driver_id,round_no,status,version,reserved_at,expires_at) VALUES($1,$2,$3,1,'PENDING',1,$4,$5)`, offer, delivery, driver, created, created.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO driver_availability(driver_id,zone_id,status,version,available_since,updated_at,current_offer_id) VALUES($1,'A','OFFERED',2,$2,$2,$3)`, driver, created, offer); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	var availability, offerStatus string
	var current uuid.UUID
	var expiry time.Time
	if err := database.Runtime.QueryRow(ctx, `SELECT a.status,a.current_offer_id,o.status,o.expires_at FROM driver_availability a JOIN delivery_offers o ON o.id=a.current_offer_id WHERE a.driver_id=$1`, driver).Scan(&availability, &current, &offerStatus, &expiry); err != nil {
		t.Fatal(err)
	}
	if availability != "OFFERED" || current != offer || offerStatus != "PENDING" || !expiry.Equal(created.Add(30*time.Second)) {
		t.Fatal("migration changed pending reservation")
	}
	t.Log("existing v2 pending reservation preserved by v3 migration")
}

func TestFulfilmentMigration(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	migrator, err := migrate.New("file://.", database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Migrate(3); err != nil {
		t.Fatal(err)
	}
	sourceErr, dbErr := migrator.Close()
	if sourceErr != nil || dbErr != nil {
		t.Fatalf("close migrator: %v %v", sourceErr, dbErr)
	}
	driver, delivery, offer, assignment := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	created := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO drivers(id) VALUES($1)`, driver); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO deliveries(id,order_id,delivery_ref,pickup_id,pickup_zone,destination_zone,route_version,status,version,created_at,dispatch_deadline,correlation_id,request_event_id,terms_fingerprint,round_no,next_match_at) VALUES($1,$2,$3,'REST_01','A','B',1,'DRIVER_ASSIGNED',2,$4,$5,'fixture','fixture',$6,1,$4)`, delivery, uuid.New(), uuid.New(), created, created.Add(5*time.Minute), make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO delivery_offers(id,delivery_id,driver_id,round_no,status,version,reserved_at,expires_at) VALUES($1,$2,$3,1,'ACCEPTED',2,$4,$5)`, offer, delivery, driver, created, created.Add(30*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO driver_availability(driver_id,zone_id,status,version,updated_at) VALUES($1,'A','BUSY',3,$2)`, driver, created); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO assignments(id,delivery_id,driver_id,offer_id,accepted_at) VALUES($1,$2,$3,$4,$5)`, assignment, delivery, driver, offer, created); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Runtime.Exec(ctx, `INSERT INTO command_results(actor_id,idempotency_key,target_kind,target_id,action,response_bytes) VALUES($1,'provided:accept','offer',$2,'accept',$3)`, driver, offer, []byte(`{"status":"ACCEPTED"}`)); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	var status, reason string
	var saved []byte
	var grants int
	if err := database.Runtime.QueryRow(ctx, `SELECT a.status,c.request_reason,c.response_bytes,(SELECT count(*) FROM pickup_permissions WHERE assignment_id=s.id) FROM assignments s JOIN driver_availability a ON a.driver_id=s.driver_id JOIN command_results c ON c.actor_id=s.driver_id WHERE s.id=$1 AND s.released_at IS NULL`, assignment).Scan(&status, &reason, &saved, &grants); err != nil {
		t.Fatal(err)
	}
	if status != "BUSY" || reason != "" || string(saved) != `{"status":"ACCEPTED"}` || grants != 0 {
		t.Fatal("v4 migration altered previous assignment or result")
	}
	t.Log("existing v3 assignment and offer command replay preserved without premature grant")
}
