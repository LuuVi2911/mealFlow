// Package dbpool bounds PostgreSQL sessions independently for each service.
package dbpool

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const ArchiveLimit = 2
const minimumJobs = 4

var ErrUnavailable = errors.New("database pool unavailable")

func setting(name string, fallback int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("invalid %s", name)
	}
	return n, nil
}

func checkBudget(owner string, limit, peak, jobs, maximum, reserved int) error {
	perProcess := limit
	if owner != "SEARCH" {
		perProcess++ // Dedicated outbox publisher.
	}
	if owner == "ORDER" {
		perProcess += min(limit, ArchiveLimit)
	}
	headroom := max(reserved, 20)
	if peak < 1 || jobs < minimumJobs || jobs > maximum-headroom || peak > (maximum-headroom-jobs)/perProcess {
		return fmt.Errorf("%s database budget exceeded: peak=%d per_process=%d maximum=%d reserved=%d jobs=%d", owner, peak, perProcess, maximum, headroom, jobs)
	}
	return nil
}

// Config validates the declared restart overlap against the owning primary.
func Config(ctx context.Context, dsn, owner string) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse %s database config: %w", owner, err)
	}
	// Limit server work even when an inbound HTTP request has no deadline.
	params := cfg.ConnConfig.RuntimeParams
	if params["statement_timeout"] == "" {
		params["statement_timeout"] = "5s"
	}
	if params["lock_timeout"] == "" {
		params["lock_timeout"] = "1s"
	}
	cfg.MaxConns = min(cfg.MaxConns, 8)
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnLifetimeJitter = time.Minute
	peak, err := setting(owner+"_PEAK_PROCESSES", 2)
	if err != nil {
		return nil, err
	}
	jobs, err := setting(owner+"_JOB_CONNECTIONS", minimumJobs)
	if err != nil {
		return nil, err
	}
	// Close the startup probe before opening runtime pools.
	probe, err := pgx.ConnectConfig(ctx, cfg.ConnConfig.Copy())
	if err != nil {
		return nil, fmt.Errorf("connect for %s pool budget: %w", owner, err)
	}
	var maximum, reserved int
	err = probe.QueryRow(ctx, `SELECT current_setting('max_connections')::int,
        current_setting('superuser_reserved_connections')::int + current_setting('reserved_connections')::int`).Scan(&maximum, &reserved)
	if err := errors.Join(err, probe.Close(ctx)); err != nil {
		return nil, fmt.Errorf("read %s pool budget: %w", owner, err)
	}
	// Reserve room for operations, migrations, maintenance and archive inspection.
	if err := checkBudget(owner, int(cfg.MaxConns), peak, jobs, maximum, reserved); err != nil {
		return nil, err
	}
	return cfg, nil
}

func Open(ctx context.Context, dsn, owner string) (*pgxpool.Pool, error) {
	cfg, err := Config(ctx, dsn, owner)
	if err != nil {
		return nil, err
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

// OpenJob uses one of the slots reserved for operator commands.
func OpenJob(ctx context.Context, dsn, owner string) (*pgxpool.Pool, error) {
	cfg, err := Config(ctx, dsn, owner)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 1
	return pgxpool.NewWithConfig(ctx, cfg)
}

// Bound only acquisition. The caller's context still controls statements and commit.
func Acquire(ctx context.Context, pool *pgxpool.Pool) (*pgxpool.Conn, error) {
	wait, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	conn, err := pool.Acquire(wait)
	if errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if err != nil {
		return nil, fmt.Errorf("acquire connection: %w", err)
	}
	return conn, nil
}

func WithTx(ctx context.Context, pool *pgxpool.Pool, opts pgx.TxOptions, apply func(pgx.Tx) error) error {
	conn, err := Acquire(ctx, pool)
	if err != nil {
		return err
	}
	defer conn.Release()
	return pgx.BeginTxFunc(ctx, conn, opts, apply)
}

func Ready(ctx context.Context, pool *pgxpool.Pool, query string) error {
	conn, err := Acquire(ctx, pool)
	if err != nil {
		return err
	}
	defer conn.Release()
	_, err = conn.Exec(ctx, query)
	return err
}
