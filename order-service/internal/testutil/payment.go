package testutil

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// PaymentFixture runs the real Payment process with a disposable owning database.
type PaymentFixture struct {
	URL              string
	Runtime          *pgxpool.Pool
	stop             func()
	releasePublisher func()
}

func (p *PaymentFixture) Stop()             { p.stop() }
func (p *PaymentFixture) ReleasePublisher() { p.releasePublisher() }

func StartPayment(t *testing.T, ctx context.Context, brokers []string, token string) *PaymentFixture {
	t.Helper()
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for filepath.Base(root) != "order-service" {
		parent := filepath.Dir(root)
		if parent == root {
			t.Fatal("Order module not found")
		}
		root = parent
	}
	module := filepath.Join(filepath.Dir(root), "payment-service")
	binary := filepath.Join(t.TempDir(), "payment-service")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/payment-service")
	build.Dir = module
	build.Env = append(os.Environ(), "GOWORK=off")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build Payment: %v\n%s", err, output)
	}
	container, err := postgres.Run(ctx, "postgres:17.6-alpine", postgres.WithDatabase("mealflow_payment_p02"), postgres.WithUsername("admin"), postgres.WithPassword("synthetic-admin-password"), testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(60*time.Second)))
	if container != nil {
		testcontainers.CleanupContainer(t, container)
	}
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	env := make([]string, 0, len(os.Environ()))
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, "PAYMENT_") && !strings.HasPrefix(value, "ORDER_") {
			env = append(env, value)
		}
	}
	migrate := exec.CommandContext(ctx, binary, "migrate")
	migrate.Env = append(env, "PAYMENT_MIGRATION_DATABASE_URL="+dsn)
	if output, err := migrate.CombinedOutput(); err != nil {
		t.Fatalf("migrate Payment: %v\n%s", err, output)
	}
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	_, err = admin.Exec(ctx, `CREATE ROLE payment_runtime LOGIN PASSWORD 'synthetic-runtime-password'; GRANT CONNECT ON DATABASE mealflow_payment_p02 TO payment_runtime; GRANT USAGE ON SCHEMA public TO payment_runtime; GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO payment_runtime; ALTER DEFAULT PRIVILEGES FOR ROLE admin IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO payment_runtime;`)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	parsed.User = url.UserPassword("payment_runtime", "synthetic-runtime-password")
	runtime, err := pgxpool.New(ctx, parsed.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtime.Close)
	// The service's B01 publisher leadership key is held by this separate
	// session, allowing the consumer to commit decisions without publication.
	lock, err := runtime.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const publisherLock int64 = 0x4d465041594d4f42
	if _, err := lock.Exec(ctx, "SELECT pg_advisory_lock($1)", publisherLock); err != nil {
		lock.Release()
		t.Fatal(err)
	}
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			if _, err := lock.Exec(cleanup, "SELECT pg_advisory_unlock($1)", publisherLock); err != nil {
				t.Errorf("release Payment publisher lock: %v", err)
			}
			lock.Release()
		})
	}
	t.Cleanup(release)
	address := freeAddress(t)
	process := exec.Command(binary, "serve")
	process.Env = append(env, "PAYMENT_DATABASE_URL="+parsed.String(), "PAYMENT_KAFKA_BROKERS="+strings.Join(brokers, ","), "PAYMENT_HTTP_ADDR="+address, "PAYMENT_ORDER_SERVICE_TOKEN="+token)
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- process.Wait() }()
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			_ = process.Process.Signal(os.Interrupt)
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Payment shutdown: %v", err)
				}
			case <-time.After(15 * time.Second):
				_ = process.Process.Kill()
				<-done
				t.Error("Payment did not shut down")
			}
		})
	}
	t.Cleanup(stop)
	ready, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	client := &http.Client{Timeout: time.Second}
	for {
		req, err := http.NewRequestWithContext(ready, "GET", "http://"+address+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(req)
		if err == nil {
			response.Body.Close()
			if response.StatusCode == 204 {
				break
			}
		}
		select {
		case <-ready.Done():
			t.Fatal("Payment did not become ready")
		case <-ticker.C:
		}
	}
	return &PaymentFixture{URL: "http://" + address, Runtime: runtime, stop: stop, releasePublisher: release}
}
