package main

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/api"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/application"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

const serviceName = "delivery-service"

//go:embed route-fixture-v1.json
var defaultRouteFixture []byte

//go:embed driver-fixture-v1.json
var defaultDriverFixture []byte

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("delivery command failed", "service", serviceName)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || (len(args) == 1 && args[0] == "serve") {
		return serve(ctx)
	}
	if len(args) != 1 {
		return errors.New("expected serve, migrate or seed-drivers")
	}
	switch args[0] {
	case "migrate":
		dsn := os.Getenv("DELIVERY_MIGRATION_DATABASE_URL")
		if dsn == "" {
			return errors.New("missing DELIVERY_MIGRATION_DATABASE_URL")
		}
		return migrations.Up(dsn)
	case "seed-drivers":
		return seedDrivers(ctx)
	default:
		return errors.New("unknown delivery command")
	}
}

func loadRoutes(fixturePath string) (*domain.RouteTable, error) {
	contents := defaultRouteFixture
	if fixturePath != "" {
		override, err := os.ReadFile(fixturePath)
		if err != nil {
			return nil, fmt.Errorf("load route fixture: %w", err)
		}
		contents = override
	}
	return domain.ParseRouteTable(bytes.NewReader(contents))
}

// The standalone route harness exercises the same offline fixture and router
// without requiring a database or any external network access.
func newHandler(fixturePath, orderToken string) (http.Handler, error) {
	routes, err := loadRoutes(fixturePath)
	if err != nil {
		return nil, err
	}
	return api.NewRouter(routes, orderToken, nil, nil)
}

func runtimePool(ctx context.Context, job bool) (*pgxpool.Pool, error) {
	dsn := os.Getenv("DELIVERY_DATABASE_URL")
	if dsn == "" {
		return nil, errors.New("missing DELIVERY_DATABASE_URL")
	}
	if job {
		return dbpool.OpenJob(ctx, dsn, "DELIVERY")
	}
	return dbpool.Open(ctx, dsn, "DELIVERY")
}

func seedDrivers(ctx context.Context) error {
	routes, err := loadRoutes(os.Getenv("DELIVERY_ROUTE_FIXTURE_FILE"))
	if err != nil {
		return err
	}
	contents := defaultDriverFixture
	if path := os.Getenv("DELIVERY_DRIVER_FIXTURE_FILE"); path != "" {
		contents, err = os.ReadFile(path)
		if err != nil {
			return err
		}
	}
	drivers, err := domain.ParseDriverFixture(bytes.NewReader(contents), routes)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	pool, err := runtimePool(ctx, true)
	if err != nil {
		return err
	}
	defer pool.Close()
	return application.NewAvailability(repository.New(pool), nil).Seed(ctx, drivers)
}

func serve(ctx context.Context) error {
	routes, err := loadRoutes(os.Getenv("DELIVERY_ROUTE_FIXTURE_FILE"))
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := runtimePool(startup, false)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := repository.New(pool)
	if err := store.Ready(startup); err != nil {
		return err
	}
	publicKey, err := auth.LoadPublicKey(os.Getenv("DELIVERY_JWT_PUBLIC_KEY_FILE"))
	if err != nil {
		return err
	}
	verifier, err := auth.NewVerifier(publicKey, time.Now)
	if err != nil {
		return err
	}
	intake := application.NewIntake(store, nil)
	router, err := api.NewRouter(routes, os.Getenv("DELIVERY_ORDER_SERVICE_TOKEN"), store.Ready, intake)
	if err != nil {
		return err
	}
	api.RegisterAvailability(router, application.NewAvailability(store, nil), verifier)
	consent := application.NewConsent(store, nil)
	api.RegisterOffers(router, consent, verifier)
	orderURL := os.Getenv("DELIVERY_ORDER_URL")
	if orderURL == "" {
		orderURL = "http://127.0.0.1:8082"
	}
	details, err := application.NewDetailsClient(orderURL, os.Getenv("ORDER_DELIVERY_SERVICE_TOKEN"))
	if err != nil {
		return err
	}
	fulfilment := application.NewFulfilment(store, details, nil)
	api.RegisterFulfilment(router, fulfilment, verifier)
	stallTarget := domain.DefaultStallTarget
	if raw := os.Getenv("DELIVERY_STALL_TARGET"); raw != "" {
		stallTarget, err = time.ParseDuration(raw)
		if err != nil || stallTarget <= 0 {
			return errors.New("invalid DELIVERY_STALL_TARGET")
		}
	}
	brokerConfig := os.Getenv("DELIVERY_KAFKA_BROKERS")
	if brokerConfig == "" {
		brokerConfig = "127.0.0.1:9092"
	}
	brokers := strings.Split(brokerConfig, ",")
	producer, err := messaging.NewKafkaClient(brokers)
	if err != nil {
		return err
	}
	defer producer.Close()
	address := os.Getenv("DELIVERY_HTTP_ADDR")
	if address == "" {
		address = "127.0.0.1:8084"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()
	server := &http.Server{Handler: router, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024}
	workerCtx, stopWorkers := context.WithCancel(ctx)
	workersDone := make(chan error, 6)
	go func() {
		workersDone <- messaging.RunDelivery(workerCtx, brokers, []string{events.OrderTopic}, intake.Consume)
	}()
	go func() { workersDone <- intake.RunRecovery(workerCtx) }()
	go func() { workersDone <- messaging.NewPublisher(store, producer).Run(workerCtx) }()
	go func() { workersDone <- application.NewMatcher(store, nil).Run(workerCtx) }()
	go func() { workersDone <- consent.Run(workerCtx) }()
	go func() { workersDone <- fulfilment.RunAlerts(workerCtx, stallTarget) }()
	defer func() {
		stopWorkers()
		for range 6 {
			if err := <-workersDone; err != nil {
				slog.Error("delivery worker stopped")
			}
		}
	}()
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("delivery HTTP server listening", "service", serviceName, "address", listener.Addr().String())
	select {
	case err := <-done:
		return serveError(err)
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(err, server.Close(), serveError(<-done))
		}
		return serveError(<-done)
	}
}

func serveError(err error) error {
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
