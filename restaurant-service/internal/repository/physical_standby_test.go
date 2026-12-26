//go:build standby

package repository

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// This test runs only on the two synthetic instances created by verify_standby.py.
func TestPhysicalStandby(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	open := func(key, owner string) *pgxpool.Pool {
		t.Helper()
		dsn := os.Getenv(key)
		if dsn == "" {
			t.Fatalf("missing fixture %s", key)
		}
		p, err := dbpool.Open(ctx, dsn, owner)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Close)
		return p
	}
	primary := open("X06_WRITER", "RESTAURANT")
	reader := open("X06_READER", "RESTAURANT_STANDBY")
	admin := open("X06_ADMIN", "RESTAURANT_STANDBY")
	store := New(primary)
	if err := store.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	if err := New(reader).Ready(ctx); err == nil {
		t.Fatal("writer accepted standby")
	}
	if err := store.ConfigureBrowse(ctx, reader); err != nil {
		t.Fatal(err)
	}
	restaurant := uuid.MustParse("00000000-0000-4000-8000-000000000301")
	food := uuid.MustParse("00000000-0000-4000-8000-000000000601")
	menu := func(want int64) {
		t.Helper()
		result, err := store.PublicMenu(ctx, restaurant, domain.Page{Limit: 10})
		if err != nil || len(result.Items) == 0 || result.Items[0].UnitPriceMinor != want {
			t.Fatalf("menu wanted %d: %+v %v", want, result, err)
		}
	}
	wait := func(condition func() bool) {
		t.Helper()
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for !condition() {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-ticker.C:
			}
		}
	}
	wait(func() bool {
		age, err := db.New(reader).BrowseLag(ctx, store.source)
		if err != nil {
			t.Fatal(err)
		}
		return age >= 0 && age <= 2000000
	})
	menu(1200)
	if _, err := store.PublicRestaurant(ctx, restaurant); err != nil || store.replicaReads.Load() != 2 {
		t.Fatalf("fresh reads: %v count=%d", err, store.replicaReads.Load())
	}
	// Even a different healthy database must not satisfy this source's freshness check.
	source := store.source
	store.source = uuid.New()
	menu(1200)
	store.source = source
	if store.fallbacks.Load() != 1 {
		t.Fatal("missing telemetry did not use primary")
	}
	// Cross the freshness limit during a read while the probe still has time left.
	wait(func() bool {
		age, err := db.New(reader).BrowseLag(ctx, store.source)
		if err != nil {
			t.Fatal(err)
		}
		return age >= 1900000 && age < 1980000
	})
	reads := 0
	_, err := browse(ctx, store, func(probe context.Context, q *db.Queries) (db.GetPublicRestaurantRow, error) {
		reads++
		row, err := q.GetPublicRestaurant(probe, restaurant)
		if reads == 1 && err == nil {
			timer := time.NewTimer(120 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-probe.Done():
				return row, probe.Err()
			}
		}
		return row, err
	})
	if err != nil || reads != 2 || store.fallbacks.Load() != 2 {
		t.Fatalf("read crossed freshness limit: reads=%d fallbacks=%d err=%v", reads, store.fallbacks.Load(), err)
	}
	wait(func() bool {
		age, err := db.New(reader).BrowseLag(ctx, store.source)
		if err != nil {
			t.Fatal(err)
		}
		return age > 2000000
	})
	menu(1200)
	if store.fallbacks.Load() != 3 {
		t.Fatal("stale telemetry did not use primary")
	}
	if _, err := store.heartbeat(ctx); err != nil {
		t.Fatal(err)
	}
	wait(func() bool {
		age, err := db.New(reader).BrowseLag(ctx, store.source)
		if err != nil {
			t.Fatal(err)
		}
		return age >= 0 && age <= 2000000
	})
	if _, err := reader.Exec(ctx, "UPDATE food_items SET unit_price_minor=1 WHERE id=$1", food); err == nil {
		t.Fatal("standby accepted write")
	}
	if _, err := admin.Exec(ctx, "SELECT pg_wal_replay_pause()"); err != nil {
		t.Fatal(err)
	}
	wait(func() bool {
		var paused bool
		if err := admin.QueryRow(ctx, "SELECT pg_get_wal_replay_pause_state()='paused'").Scan(&paused); err != nil {
			t.Fatal(err)
		}
		return paused
	})
	if _, err := primary.Exec(ctx, "UPDATE food_items SET unit_price_minor=1500,version=version+1 WHERE id=$1", food); err != nil {
		t.Fatal(err)
	}
	var stale int64
	if err := reader.QueryRow(ctx, "SELECT unit_price_minor FROM food_items WHERE id=$1", food).Scan(&stale); err != nil || stale != 1200 {
		t.Fatal("fixture did not lag", err)
	}
	menu(1500)
	quote, err := store.QuoteSnapshot(ctx, restaurant, []uuid.UUID{food}, time.Now())
	if err != nil || len(quote.Foods) != 1 || quote.Foods[0].UnitPriceMinor != 1500 || store.fallbacks.Load() != 4 {
		t.Fatalf("stale quote %+v %v", quote, err)
	}
	t.Log("two fresh replica reads, paused price 1200, primary fallback and quote 1500")
}
