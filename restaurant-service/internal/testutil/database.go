// Package testutil provisions disposable PostgreSQL databases for catalog tests.
package testutil

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

type Database struct {
	Runtime      *pgxpool.Pool
	MigrationURL string
	RuntimeURL   string
}

func NewDatabase(t *testing.T, ctx context.Context, name string) *Database {
	t.Helper()
	container, err := postgres.Run(ctx, "postgres:17.6-alpine",
		postgres.WithDatabase(name), postgres.WithUsername("admin"), postgres.WithPassword("synthetic-admin-password"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(60*time.Second)))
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
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	// Grant the isolated runtime role access to future migration-owned objects.
	_, err = admin.Exec(ctx, `CREATE ROLE app_runtime LOGIN PASSWORD 'synthetic-runtime-password';
		GRANT USAGE ON SCHEMA public TO app_runtime;
		ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO app_runtime;
		ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO app_runtime;`)
	if err != nil {
		t.Fatal(err)
	}
	runtimeURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	runtimeURL.User = url.UserPassword("app_runtime", "synthetic-runtime-password")
	runtime, err := pgxpool.New(ctx, runtimeURL.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtime.Close)
	if err := runtime.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	return &Database{Runtime: runtime, MigrationURL: dsn, RuntimeURL: runtimeURL.String()}
}
