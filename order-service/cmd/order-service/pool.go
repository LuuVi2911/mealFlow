package main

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

const archiveLimit = 2

func orderPoolConfig(ctx context.Context, dsn string) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse order database config: %w", err)
	}
	cfg.MaxConns = min(cfg.MaxConns, 8)
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnLifetimeJitter = time.Minute

	peak := 2
	if value := os.Getenv("ORDER_PEAK_PROCESSES"); value != "" {
		peak, err = strconv.Atoi(value)
		if err != nil || peak < 1 {
			return nil, errors.New("invalid order peak process count")
		}
	}

	// Close the startup probe before opening the two runtime pools.
	probe, err := pgx.ConnectConfig(ctx, cfg.ConnConfig.Copy())
	if err != nil {
		return nil, fmt.Errorf("connect for order pool budget: %w", err)
	}
	var maximum, reserved int
	err = probe.QueryRow(ctx, `SELECT current_setting('max_connections')::int,
        current_setting('superuser_reserved_connections')::int + current_setting('reserved_connections')::int`).
		Scan(&maximum, &reserved)
	if err := errors.Join(err, probe.Close(ctx)); err != nil {
		return nil, fmt.Errorf("read order pool budget: %w", err)
	}
	// Reserve room for operations, migrations, maintenance and archive inspection.
	headroom := max(reserved, 20)
	const jobs = 4
	perProcess := int(cfg.MaxConns) + min(int(cfg.MaxConns), archiveLimit) + 1
	if peak > (maximum-headroom-jobs)/perProcess {
		return nil, fmt.Errorf("order database budget exceeded: peak=%d per_process=%d maximum=%d reserved=%d jobs=%d",
			peak, perProcess, maximum, headroom, jobs)
	}
	return cfg, nil
}
