package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/jackc/pgx/v5/pgxpool"
)

func openArchivePool(ctx context.Context, cfg *pgxpool.Config) (*pgxpool.Pool, error) {
	cfg.MaxConns = min(cfg.MaxConns, archiveLimit)
	cfg.MinConns = 0
	return pgxpool.NewWithConfig(ctx, cfg)
}

func consumeArchive(ctx context.Context, brokers string, pool *pgxpool.Pool) error {
	archive := application.NewArchive(repository.New(pool))
	return messaging.NewArchiveConsumer(strings.Split(brokers, ","), messaging.ArchiveGroup, archive).Run(ctx)
}

func runArchiveWorker(ctx context.Context) error {
	dsn := os.Getenv("ORDER_ARCHIVE_DATABASE_URL")
	brokers := os.Getenv("ORDER_KAFKA_BROKERS")
	if dsn == "" || brokers == "" {
		return errors.New("archive worker requires ORDER_ARCHIVE_DATABASE_URL and ORDER_KAFKA_BROKERS")
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cfg, err := orderPoolConfig(startup, dsn)
	if err != nil {
		return err
	}
	pool, err := openArchivePool(startup, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := dbpool.Ready(startup, pool, "SELECT 1 FROM event_archive, archive_logical_events, archive_conflicts WHERE false"); err != nil {
		return err
	}
	return consumeArchive(ctx, brokers, pool)
}
