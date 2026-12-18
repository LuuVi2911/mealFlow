package repository_test

import (
	"context"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/user-service/internal/application"
	"github.com/LuuVi2911/mealFlow/user-service/internal/testutil"
)

func TestOutboxLeadershipLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	db := testutil.NewDatabase(t, ctx)
	_, err := application.NewRegistration(db.Store).Register(ctx, application.RegisterInput{
		Email:    "leader-loss@example.test",
		Password: "demo-password",
	})
	if err != nil {
		t.Fatal(err)
	}
	session, err := db.Store.TryOutboxLeadership(ctx)
	if err != nil || session == nil {
		t.Fatalf("outbox leader unavailable: %v", err)
	}
	t.Cleanup(func() {
		if err := session.Close(ctx); err != nil {
			// The test deliberately terminates this connection.
			t.Log("terminated leader connection was already closed")
		}
	})
	record, err := session.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	contender, err := db.Store.TryOutboxLeadership(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if contender != nil {
		if err := contender.Close(ctx); err != nil {
			t.Error(err)
		}
		t.Fatal("second session acquired leadership")
	}
	// The test database is disposable. Simulate the leader losing its
	// connection while a broker send could be in flight.
	var terminated bool
	err = db.Admin.QueryRow(ctx, `SELECT pg_terminate_backend(l.pid, 5000)
        FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid
        WHERE l.locktype='advisory' AND l.granted AND a.datname=current_database() AND a.usename='user_runtime'`).Scan(&terminated)
	if err != nil || !terminated {
		t.Fatalf("failed to terminate test leader: %v", err)
	}
	if err := session.MarkPublished(ctx, record.EventID); err == nil {
		t.Fatal("lost leadership session was able to mark event")
	}
	db.AssertCount(t, ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NULL", 1)
	replacement, err := db.Store.TryOutboxLeadership(ctx)
	if err != nil || replacement == nil {
		t.Fatalf("replacement could not acquire lock: %v", err)
	}
	defer func() {
		if err := replacement.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	next, err := replacement.Next(ctx)
	if err != nil || next.EventID != record.EventID {
		t.Fatalf("replacement did not see original event: %v", err)
	}
}
