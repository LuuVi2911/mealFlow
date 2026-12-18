package main

import (
	"errors"
	"log/slog"
	"os"

	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/migrations"
)

const serviceName = "order-service"

func main() {
	if err := run(os.Args[1:]); err != nil {
		// Avoid printing a driver error containing connection settings.
		slog.Error("order command failed", "service", serviceName)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		slog.Info("service module scaffold", "service", serviceName)
		return nil
	}
	if len(args) != 1 || args[0] != "migrate" {
		return errors.New("expected migrate command")
	}
	dsn := os.Getenv("ORDER_MIGRATION_DATABASE_URL")
	if dsn == "" {
		return errors.New("missing ORDER_MIGRATION_DATABASE_URL")
	}
	return migrations.Up(dsn)
}
