// Package testutil provisions disposable PostgreSQL databases for Delivery adapter tests.
package testutil

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

type Database struct {
	Store        *repository.Store
	Admin        *pgxpool.Pool
	Runtime      *pgxpool.Pool
	MigrationURL string
	RuntimeURL   string
}

func NewDatabase(t *testing.T, ctx context.Context) *Database {
	t.Helper()
	container, err := postgres.Run(ctx, "postgres:17.6-alpine",
		postgres.WithDatabase("mealflow_delivery_d01"),
		postgres.WithUsername("admin"),
		postgres.WithPassword("synthetic-admin-password"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(60*time.Second)),
	)
	if container != nil {
		testcontainers.CleanupContainer(t, container)
	}
	if err != nil {
		t.Fatalf("start disposable PostgreSQL: %v", err)
	}
	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	if err := migrations.Up(dsn); err != nil {
		t.Fatal(err)
	}
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	_, err = admin.Exec(ctx, `CREATE ROLE delivery_runtime LOGIN PASSWORD 'synthetic-runtime-password';
        GRANT CONNECT ON DATABASE mealflow_delivery_d01 TO delivery_runtime;
        GRANT USAGE ON SCHEMA public TO delivery_runtime;
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO delivery_runtime;
        ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO delivery_runtime;`)
	if err != nil {
		t.Fatal(err)
	}
	runtimeURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	runtimeURL.User = url.UserPassword("delivery_runtime", "synthetic-runtime-password")
	runtime, err := pgxpool.New(ctx, runtimeURL.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtime.Close)
	if err := runtime.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	return &Database{Store: repository.New(runtime), Admin: admin, Runtime: runtime, MigrationURL: dsn, RuntimeURL: runtimeURL.String()}
}
