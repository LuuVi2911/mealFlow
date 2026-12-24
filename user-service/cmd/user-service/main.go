package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/user-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/user-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/user-service/internal/repository/migrations"
	"github.com/google/uuid"
)

const serviceName = "user-service"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		// Avoid emitting a driver error containing connection settings.
		slog.Error("user command failed", "service", serviceName)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || (len(args) == 1 && args[0] == "serve") {
		return serve(ctx)
	}
	if len(args) != 1 {
		return errors.New("expected serve, migrate or seed-invitations")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	switch args[0] {
	case "migrate":
		dsn := os.Getenv("USER_MIGRATION_DATABASE_URL")
		if dsn == "" {
			return errors.New("missing USER_MIGRATION_DATABASE_URL")
		}
		return migrations.Up(dsn)
	case "seed-invitations":
		dsn := os.Getenv("USER_DATABASE_URL")
		if dsn == "" {
			return errors.New("missing USER_DATABASE_URL")
		}
		pool, err := dbpool.OpenJob(ctx, dsn, "USER")
		if err != nil {
			return err
		}
		defer pool.Close()
		return seedInvitations(ctx, repository.New(pool))
	default:
		return errors.New("unknown user command")
	}
}

func seedInvitations(ctx context.Context, store *repository.Store) error {
	mappings := []struct {
		env  string
		id   string
		role domain.Role
	}{
		{"USER_OWNER_INVITATION_TOKEN", "00000000-0000-4000-8000-000000000101", domain.RestaurantOwner},
		{"USER_OWNER_2_INVITATION_TOKEN", "00000000-0000-4000-8000-000000000102", domain.RestaurantOwner},
		{"USER_DRIVER_A_INVITATION_TOKEN", "00000000-0000-4000-8000-000000000201", domain.Driver},
		{"USER_DRIVER_B_INVITATION_TOKEN", "00000000-0000-4000-8000-000000000202", domain.Driver},
	}
	for _, mapping := range mappings {
		if len(os.Getenv(mapping.env)) < 32 {
			return errors.New("synthetic invitation tokens must have at least 32 bytes")
		}
	}
	expiry := time.Now().UTC().Add(24 * time.Hour)
	for _, mapping := range mappings {
		if err := store.SeedInvitation(ctx, uuid.MustParse(mapping.id), mapping.role, os.Getenv(mapping.env), expiry); err != nil {
			return err
		}
	}
	slog.Info("synthetic invitation mappings configured", "count", len(mappings))
	return nil
}
