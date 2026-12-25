package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/migrations"
)

const serviceName = "order-service"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("order command failed", "service", serviceName)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || (len(args) == 1 && args[0] == "serve") {
		return serve(ctx)
	}
	if len(args) == 1 && args[0] == "archive-worker" {
		return runArchiveWorker(ctx)
	}
	if len(args) > 0 && args[0] == "archive" {
		return inspectArchive(ctx, args[1:], os.Stdout)
	}
	if len(args) != 1 || args[0] != "migrate" {
		return errors.New("expected serve, migrate, archive or archive-worker command")
	}
	dsn := os.Getenv("ORDER_MIGRATION_DATABASE_URL")
	if dsn == "" {
		return errors.New("missing ORDER_MIGRATION_DATABASE_URL")
	}
	return migrations.Up(dsn)
}
