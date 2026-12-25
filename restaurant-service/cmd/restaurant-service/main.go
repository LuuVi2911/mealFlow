package main

import (
	"context"
	"errors"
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
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/api"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/application"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

const serviceName = "restaurant-service"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		// Avoid logging driver errors that might include a connection string.
		slog.Error("restaurant command failed", "service", serviceName)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || (len(args) == 1 && args[0] == "serve") {
		return serve(ctx)
	}
	if len(args) != 1 {
		return errors.New("expected serve, migrate or seed-catalog")
	}
	switch args[0] {
	case "migrate":
		dsn := os.Getenv("RESTAURANT_MIGRATION_DATABASE_URL")
		if dsn == "" {
			return errors.New("missing RESTAURANT_MIGRATION_DATABASE_URL")
		}
		return migrations.Up(dsn)
	case "seed-catalog":
		seedCtx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		pool, err := runtimePool(seedCtx, true)
		if err != nil {
			return err
		}
		defer pool.Close()
		if err := repository.SeedCatalog(seedCtx, pool); err != nil {
			return err
		}
		slog.Info("restaurant catalog fixture configured", "service", serviceName)
		return nil
	default:
		return errors.New("unknown restaurant command")
	}
}

func runtimePool(ctx context.Context, job bool) (*pgxpool.Pool, error) {
	dsn := os.Getenv("RESTAURANT_DATABASE_URL")
	if dsn == "" {
		return nil, errors.New("missing RESTAURANT_DATABASE_URL")
	}
	if job {
		return dbpool.OpenJob(ctx, dsn, "RESTAURANT")
	}
	return dbpool.Open(ctx, dsn, "RESTAURANT")
}

func serve(ctx context.Context) error {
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
	publicKey, err := auth.LoadPublicKey(os.Getenv("RESTAURANT_JWT_PUBLIC_KEY_FILE"))
	if err != nil {
		return err
	}
	verifier, err := auth.NewVerifier(publicKey, time.Now)
	if err != nil {
		return err
	}
	kitchen := application.NewKitchen(store, nil)
	router, err := api.NewRouter(store, verifier, os.Getenv("RESTAURANT_ORDER_SERVICE_TOKEN"), nil, kitchen)
	if err != nil {
		return err
	}
	brokerConfig := os.Getenv("RESTAURANT_KAFKA_BROKERS")
	if brokerConfig == "" {
		brokerConfig = "127.0.0.1:9092"
	}
	client, err := messaging.NewKafkaClient(strings.Split(brokerConfig, ","))
	if err != nil {
		return err
	}
	defer client.Close()
	address := os.Getenv("RESTAURANT_HTTP_ADDR")
	if address == "" {
		address = "127.0.0.1:8083"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := &http.Server{
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 * 1024,
	}
	workerCtx, stopWorker := context.WithCancel(ctx)
	workers := 4
	workerDone := make(chan error, 5)
	if dsn := os.Getenv("RESTAURANT_STANDBY_DATABASE_URL"); dsn != "" {
		reader, err := dbpool.Open(startup, dsn, "RESTAURANT_STANDBY")
		if err != nil {
			slog.Warn("restaurant standby unavailable at startup, using primary")
		} else {
			defer reader.Close()
			if err := store.ConfigureBrowse(startup, reader); err != nil {
				stopWorker()
				return err
			}
			workers++
			go func() { workerDone <- store.RunHeartbeat(workerCtx) }()
		}
	}
	go func() { workerDone <- kitchen.RunRecovery(workerCtx) }()
	go func() { workerDone <- kitchen.RunExpiry(workerCtx, 250*time.Millisecond) }()
	go func() {
		workerDone <- messaging.RunKitchen(workerCtx, strings.Split(brokerConfig, ","), []string{events.OrderTopic}, kitchen.Consume)
	}()
	go func() { workerDone <- messaging.NewPublisher(store, client).Run(workerCtx) }()
	defer func() {
		stopWorker()
		for range workers {
			if err := <-workerDone; err != nil {
				slog.Error("restaurant worker stopped")
			}
		}
	}()
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("restaurant HTTP server listening", "service", serviceName, "address", listener.Addr().String())
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			closeErr := server.Close()
			<-done
			return errors.Join(err, closeErr)
		}
		err := <-done
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
