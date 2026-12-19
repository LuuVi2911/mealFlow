package main

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/api"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/application"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/repository"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed decision-fixture-v1.json
var defaultFixture []byte

func loadDecisionFixture(path string) (domain.Fixture, error) {
	if path == "" {
		return domain.LoadFixture(bytes.NewReader(defaultFixture))
	}
	file, err := os.Open(path)
	if err != nil {
		return domain.Fixture{}, err
	}
	defer file.Close()
	return domain.LoadFixture(file)
}

func serve(ctx context.Context) error {
	fixture, err := loadDecisionFixture(os.Getenv("PAYMENT_DECISION_FIXTURE_FILE"))
	if err != nil {
		return err
	}
	dsn := os.Getenv("PAYMENT_DATABASE_URL")
	if dsn == "" {
		return errors.New("missing PAYMENT_DATABASE_URL")
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return err
	}
	config.MaxConns = min(config.MaxConns, 8)
	config.MinConns = min(config.MinConns, config.MaxConns)
	pool, err := pgxpool.NewWithConfig(startup, config)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := repository.New(pool)
	if err := store.Ready(startup); err != nil {
		return err
	}
	brokers := os.Getenv("PAYMENT_KAFKA_BROKERS")
	if brokers == "" {
		brokers = "127.0.0.1:9092"
	}
	endpoints := strings.Split(brokers, ",")
	producer, err := messaging.NewKafkaClient(endpoints)
	if err != nil {
		return err
	}
	defer producer.Close()
	address := os.Getenv("PAYMENT_HTTP_ADDR")
	if address == "" {
		address = "127.0.0.1:8085"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()
	lookup, err := api.NewLookup(store, os.Getenv("PAYMENT_ORDER_SERVICE_TOKEN"))
	if err != nil {
		return err
	}
	router := http.NewServeMux()
	router.Handle("GET /internal/payments/by-order/{id}", lookup)
	router.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	router.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ready, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := store.Ready(ready); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	server := &http.Server{Handler: router, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024}
	workerCtx, stopWorkers := context.WithCancel(ctx)
	workersDone := make(chan error, 2)
	decisions := application.NewDecisions(store, fixture)
	go func() {
		workersDone <- messaging.RunDecisions(workerCtx, endpoints, []string{events.OrderTopic}, decisions.Consume)
	}()
	go func() { workersDone <- messaging.NewPublisher(store, producer).Run(workerCtx) }()
	defer func() {
		stopWorkers()
		for range 2 {
			if err := <-workersDone; err != nil {
				slog.Error("payment worker stopped")
			}
		}
	}()
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("payment HTTP server listening", "service", serviceName, "address", listener.Addr().String())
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
