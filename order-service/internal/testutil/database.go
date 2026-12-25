// Package testutil provisions disposable PostgreSQL databases for Order adapter tests.
package testutil

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/migrations"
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
		postgres.WithDatabase("meal_flow_order_o01"),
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
	_, err = admin.Exec(ctx, `CREATE ROLE order_runtime LOGIN PASSWORD 'synthetic-runtime-password';
        GRANT CONNECT ON DATABASE meal_flow_order_o01 TO order_runtime;
        GRANT USAGE ON SCHEMA public TO order_runtime;
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO order_runtime;
        ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO order_runtime;`)
	if err != nil {
		t.Fatal(err)
	}
	runtimeURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	runtimeURL.User = url.UserPassword("order_runtime", "synthetic-runtime-password")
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

// WarmRuntime establishes independent sessions before a fixture begins its lock race.
func (d *Database) WarmRuntime(t *testing.T, ctx context.Context, count int) {
	t.Helper()
	connections := make([]*pgxpool.Conn, 0, count)
	defer func() {
		for _, conn := range connections {
			conn.Release()
		}
	}()
	for range count {
		conn, err := d.Runtime.Acquire(ctx)
		if err != nil {
			t.Fatalf("warm runtime session: %v", err)
		}
		connections = append(connections, conn)
	}
}
