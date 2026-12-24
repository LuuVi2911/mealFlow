// Package pooltest exercises the same admission contract in each owning module.
package pooltest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Saturate(t *testing.T, pool *pgxpool.Pool) func() {
	t.Helper()
	var held []*pgxpool.Conn
	for range pool.Config().MaxConns {
		c, err := pool.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
		t.Cleanup(c.Release)
	}
	return func() {
		for _, c := range held {
			c.Release()
		}
	}
}

func Check(t *testing.T, pool *pgxpool.Pool, ready func(context.Context) error) {
	release := Saturate(t, pool)
	ctx, cancel := context.WithTimeout(t.Context(), 600*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := ready(ctx)
	elapsed := time.Since(start)
	stats := pool.Stat()
	t.Logf("held=%d idle=%d wait=%s cancellations=%d", stats.AcquiredConns(), stats.IdleConns(), elapsed, stats.CanceledAcquireCount())
	if !errors.Is(err, dbpool.ErrUnavailable) || !errors.Is(err, context.DeadlineExceeded) || elapsed > 150*time.Millisecond {
		t.Fatalf("saturated pool wait %s: %v", elapsed, err)
	}
	release()
	if err := ready(t.Context()); err != nil || pool.Stat().AcquiredConns() != 0 {
		t.Fatalf("recovery: acquired=%d err=%v", pool.Stat().AcquiredConns(), err)
	}
}
