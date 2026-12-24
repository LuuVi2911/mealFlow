package api_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	"github.com/LuuVi2911/mealFlow/order-service/internal/api"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
)

func TestOrderPoolSaturation(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	router := api.NewRouter(application.NewDrafts(database.Store, nil), verifier, database.Store.Ready, nil)
	post := func(ctx context.Context) int {
		request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/orders", strings.NewReader("{}"))
		request.Header.Set("Authorization", "Bearer "+tokens.Valid)
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		return response.Code
	}
	pool := database.Runtime
	var release []func()
	for range pool.Config().MaxConns {
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		release = append(release, conn.Release)
		t.Cleanup(conn.Release)
	}
	deadline, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
	defer cancel()
	start := time.Now()
	status := post(deadline)
	elapsed := time.Since(start)
	t.Logf("held=%d status=%d elapsed=%s", pool.Stat().AcquiredConns(), status, elapsed)
	if status != http.StatusServiceUnavailable || elapsed > 150*time.Millisecond {
		t.Fatalf("saturated pool returned HTTP %d after %s", status, elapsed)
	}
	short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	if err := database.Store.Ready(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shorter parent deadline: %v", err)
	}
	aborted, abort := context.WithCancel(ctx)
	abort()
	if err := database.Store.Ready(aborted); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled acquisition: %v", err)
	}
	err = database.Store.ReadSnapshot(ctx, func(*db.Queries) error {
		t.Fatal("snapshot started on saturated pool")
		return nil
	})
	if !errors.Is(err, repository.ErrPoolUnavailable) {
		t.Fatalf("snapshot acquisition: %v", err)
	}
	session, err := database.Store.TryOutboxLeadership(ctx)
	if err != nil || session == nil {
		t.Fatalf("dedicated publisher unavailable: %v", err)
	}
	t.Cleanup(func() {
		if err := session.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	for _, free := range release {
		free()
	}
	var orders, events int
	err = database.Admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM orders),
        (SELECT count(*) FROM outbox_events)`).Scan(&orders, &events)
	if err != nil || orders != 0 || events != 0 {
		t.Fatalf("unexpected effects: orders=%d events=%d err=%v", orders, events, err)
	}
	if status := post(ctx); status != http.StatusCreated || pool.Stat().AcquiredConns() != 0 {
		t.Fatalf("after release: status=%d acquired=%d", status, pool.Stat().AcquiredConns())
	}
	if _, err := session.Next(ctx); err != nil {
		t.Fatalf("publisher could not read committed event after release: %v", err)
	}
	if pool.Stat().CanceledAcquireCount() < 4 {
		t.Fatal("missing cancelled pool acquisitions")
	}
}
