package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/dbpool/pooltest"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Each process holds eight business and two archive slots. Only one can lead.
func holdProcess(t *testing.T, dsn string, leader bool) *pgxpool.Pool {
	t.Helper()
	ctx := t.Context()
	cfg, err := orderPoolConfig(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	open := func() *pgxpool.Pool {
		pool, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		return pool
	}
	pool := open()
	cfg.MaxConns = archiveLimit
	archive := open()
	// Establish a session before testing rollback so a cold dial cannot preempt the transaction.
	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	rollback := errors.New("force rollback")
	err = repository.New(pool).WithTransaction(ctx, func(pgx.Tx) error { return rollback })
	if !errors.Is(err, rollback) || pool.Stat().AcquiredConns() != 0 {
		t.Fatalf("rollback: %v acquired=%d", err, pool.Stat().AcquiredConns())
	}
	pooltest.Saturate(t, pool)
	pooltest.Saturate(t, archive)
	session, err := repository.New(pool).TryOutboxLeadership(ctx)
	if err != nil || (session != nil) != leader {
		t.Fatalf("publisher leader=%t err=%v", session != nil, err)
	}
	if session != nil {
		t.Cleanup(func() {
			if err := session.Close(context.WithoutCancel(ctx)); err != nil {
				t.Error(err)
			}
		})
	}
	return pool
}

func TestOrderPoolOverlap(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	t.Setenv("ORDER_PEAK_PROCESSES", "2")
	t.Setenv("ORDER_JOB_CONNECTIONS", "4")
	// Count only this disposable database's runtime sessions, including idle ones.
	const count = "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename='order_runtime'"
	if dsn := os.Getenv("X05_CHILD_DSN"); dsn != "" {
		pool := holdProcess(t, dsn, false)
		// Observe through the standby publisher's dedicated slot.
		probe, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
		if err != nil {
			t.Fatal(err)
		}
		defer probe.Close(ctx)
		var n int
		if err := probe.QueryRow(ctx, count).Scan(&n); err != nil || n != 26 {
			t.Fatalf("overlap sessions=%d want 26 err=%v", n, err)
		}
		return
	}
	database := testutil.NewDatabase(t, ctx)
	database.Runtime.Close()
	dsn := database.RuntimeURL + "&pool_max_conns=8"
	sessions := func(want int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for {
			var n int
			if err := database.Admin.QueryRow(ctx, count).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n == want {
				t.Logf("runtime sessions=%d", n)
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("sessions=%d want %d", n, want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	sessions(0)
	t.Run("restart", func(t *testing.T) {
		holdProcess(t, dsn, true)
		for range 4 {
			job, err := dbpool.OpenJob(ctx, dsn, "ORDER")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(job.Close)
			pooltest.Saturate(t, job)
		}
		sessions(15)
		for range 3 {
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOrderPoolOverlap$")
			cmd.Env = append(os.Environ(), "X05_CHILD_DSN="+dsn)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("restart: %v %s", err, out)
			}
			t.Log("peak sessions=26")
			sessions(15)
		}
	})
	sessions(0)
	t.Setenv("ORDER_JOB_CONNECTIONS", "59")
	if _, err := orderPoolConfig(ctx, dsn); err == nil {
		t.Fatal("accepted oversized worker budget")
	}
}
