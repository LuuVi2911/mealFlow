// Package testutil provisions disposable PostgreSQL databases for adapter tests.
package testutil

import (
	"context"
	"encoding/json"
	"net/url"
	"testing"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/user-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/user-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/user-service/internal/repository/migrations"
	"github.com/google/uuid"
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
}

func NewDatabase(t *testing.T, ctx context.Context) *Database {
	t.Helper()
	container, err := postgres.Run(ctx, "postgres:17.6-alpine",
		postgres.WithDatabase("mealflow_user"), postgres.WithUsername("admin"), postgres.WithPassword("synthetic-admin-password"),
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
	if err := migrations.Up(dsn); err != nil {
		t.Fatal(err)
	}
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	_, err = admin.Exec(ctx, `CREATE ROLE user_runtime LOGIN PASSWORD 'synthetic-runtime-password';
        GRANT CONNECT ON DATABASE mealflow_user TO user_runtime;
        GRANT USAGE ON SCHEMA public TO user_runtime;
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO user_runtime;
        GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO user_runtime;
        ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO user_runtime;
        ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public GRANT USAGE, SELECT ON SEQUENCES TO user_runtime;`)
	if err != nil {
		t.Fatal(err)
	}
	runtimeURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	runtimeURL.User = url.UserPassword("user_runtime", "synthetic-runtime-password")
	runtime, err := pgxpool.New(ctx, runtimeURL.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtime.Close)
	if err := runtime.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	return &Database{Store: repository.New(runtime), Admin: admin, Runtime: runtime, MigrationURL: dsn}
}

func (d *Database) SeedInvitation(t *testing.T, ctx context.Context, token string, id uuid.UUID, role domain.Role, expiresAt time.Time) {
	t.Helper()
	if err := d.Store.SeedInvitation(ctx, id, role, token, expiresAt); err != nil {
		t.Fatal(err)
	}
}

func (d *Database) AssertCount(t *testing.T, ctx context.Context, query string, want int) {
	t.Helper()
	var got int
	if err := d.Admin.QueryRow(ctx, query).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("%s: expected %d, got %d", query, want, got)
	}
}

func (d *Database) AssertRegisteredEvent(t *testing.T, ctx context.Context, userID uuid.UUID, role domain.Role) {
	t.Helper()
	var raw []byte
	if err := d.Admin.QueryRow(ctx, "SELECT event_bytes FROM outbox_events WHERE aggregate_id=$1", userID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	envelope, route, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]string
	if err := json.Unmarshal(envelope.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if route.Topic != events.UserTopic || envelope.PartitionKey != userID.String() || len(payload) != 2 || payload["userId"] != userID.String() || payload["role"] != string(role) {
		t.Fatal("registration event differs from contract")
	}
}

func (d *Database) WaitForLockWaiters(t *testing.T, ctx context.Context, want int) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var count int
		err := d.Admin.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE usename='user_runtime' AND wait_event_type='Lock' AND query LIKE '%LockInvitation%'`).Scan(&count)
		if err != nil {
			t.Fatal(err)
		}
		if count >= want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("contenders did not reach independent database locks")
		case <-ticker.C:
		}
	}
}
