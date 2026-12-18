package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/LuuVi2911/mealFlow/payment-service/internal/repository/migrations"
)

const serviceName = "payment-service"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("payment command failed", "service", serviceName)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || (len(args) == 1 && args[0] == "serve") {
		return serve(ctx)
	}
	if len(args) != 1 || args[0] != "migrate" {
		return errors.New("expected serve or migrate command")
	}
	dsn := os.Getenv("PAYMENT_MIGRATION_DATABASE_URL")
	if dsn == "" {
		return errors.New("missing PAYMENT_MIGRATION_DATABASE_URL")
	}
	return migrations.Up(dsn)
}
