package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strconv"
	"time"

	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/jackc/pgx/v5/pgxpool"
)

// inspectArchive is an operator-only command requiring direct Order database
// access. Raw bytes are encoded as base64 in JSON, never exposed by HTTP.
func inspectArchive(ctx context.Context, args []string, output io.Writer) error {
	if len(args) < 2 || len(args) > 3 || args[1] == "" {
		return errors.New("usage: archive order|correlation|causation|event <id> [limit]")
	}
	limit := int32(100)
	if len(args) == 3 {
		n, err := strconv.ParseInt(args[2], 10, 32)
		if err != nil || n < 1 || n > 1000 {
			return errors.New("archive limit must be between 1 and 1000")
		}
		limit = int32(n)
	}
	dsn := os.Getenv("ORDER_DATABASE_URL")
	if dsn == "" {
		return errors.New("missing ORDER_DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return err
	}
	config.MaxConns = 1
	config.MinConns = 0
	config.MinIdleConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return err
	}
	defer pool.Close()
	archive := application.NewArchive(repository.New(pool))
	var rows []domain.ArchiveEntry
	switch args[0] {
	case "order":
		rows, err = archive.ByOrder(ctx, args[1], limit)
	case "correlation":
		rows, err = archive.ByCorrelation(ctx, args[1], limit)
	case "causation":
		rows, err = archive.ByCausation(ctx, args[1], limit)
	case "event":
		rows, err = archive.ByEventID(ctx, args[1], limit)
	default:
		return errors.New("unknown archive query")
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(rows)
}
