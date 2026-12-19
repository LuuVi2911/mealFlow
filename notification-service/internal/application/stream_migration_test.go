package application_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/testutil"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/google/uuid"
)

func TestStreamVersionMigration(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	migrator, err := migrate.New("file://../repository/migrations", database.MigrationURL)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrator.Migrate(2); err != nil {
		t.Fatal(err)
	}
	sourceErr, dbErr := migrator.Close()
	if sourceErr != nil || dbErr != nil {
		t.Fatalf("close migration %v %v", sourceErr, dbErr)
	}
	recipient, order := uuid.New(), uuid.New()
	now := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := database.Runtime.Exec(ctx, "INSERT INTO recipient_cursors(recipient_id,last_cursor) VALUES($1,4)", recipient); err != nil {
		t.Fatal(err)
	}
	for i, version := range []int64{5, 7, 6, 7} {
		raw, err := json.Marshal(map[string]any{"customerId": recipient, "orderVersion": version, "orderStatus": "CONFIRMED"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.Runtime.Exec(ctx, `INSERT INTO notifications(id,source_event_id,recipient_id,channel,cursor,order_id,source_type,correlation_id,payload,created_at,read_at) VALUES($1,$2,$3,'IN_APP',$4,$5,'order.progress-updated','fixture',$6,$7,$7)`, uuid.New(), uuid.NewString(), recipient, i+1, order, raw, now); err != nil {
			t.Fatal(err)
		}
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	inbox := application.NewNotifications(database.Store, nil)
	batch, err := inbox.ReadStream(ctx, recipient, 0, false, 10)
	if err != nil || batch.Resync || batch.HighWater != 4 || len(batch.Entries) != 4 {
		t.Fatalf("upgraded batch %+v %v", batch, err)
	}
	for i, row := range batch.Entries {
		if row.StreamVisible != (i < 2) || row.ReadAt == nil || !row.ReadAt.Equal(now) || row.Cursor != int64(i+1) {
			t.Fatalf("upgraded notification %+v", row)
		}
	}
	var version int64
	if err := database.Runtime.QueryRow(ctx, "SELECT last_version FROM recipient_order_versions WHERE recipient_id=$1 AND order_id=$2", recipient, order).Scan(&version); err != nil || version != 7 {
		t.Fatalf("watermark %d %v", version, err)
	}
	t.Log("v2 existing out-of-order rows preserved, stale/equal progress marked and watermark backfilled")
}
