package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/user-service/internal/api"
	"github.com/LuuVi2911/mealFlow/user-service/internal/application"
	"github.com/LuuVi2911/mealFlow/user-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/user-service/internal/repository"
)

func serve(ctx context.Context) error {
	dsn := os.Getenv("USER_DATABASE_URL")
	if dsn == "" {
		return errors.New("missing USER_DATABASE_URL")
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := dbpool.Open(startup, dsn, "USER")
	if err != nil {
		return err
	}
	defer pool.Close()
	store := repository.New(pool)
	if err := store.Ready(startup); err != nil {
		return err
	}
	address := os.Getenv("USER_HTTP_ADDR")
	if address == "" {
		address = "127.0.0.1:8081"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()
	registration := application.NewRegistration(store)
	key, err := application.LoadPrivateKey(os.Getenv("USER_JWT_PRIVATE_KEY_FILE"))
	if err != nil {
		return err
	}
	login, err := application.NewLogin(store, key, time.Now)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           api.NewRouter(registration, login, store.Ready),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second,
		IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024,
	}
	brokers := os.Getenv("USER_KAFKA_BROKERS")
	if brokers == "" {
		brokers = "127.0.0.1:9092"
	}
	kafka, err := messaging.NewKafkaClient(strings.Split(brokers, ","))
	if err != nil {
		return err
	}
	defer kafka.Close()
	publisher := messaging.NewPublisher(store, kafka)
	workerCtx, stopPublisher := context.WithCancel(ctx)
	publisherDone := make(chan error, 1)
	go func() { publisherDone <- publisher.Run(workerCtx) }()
	defer func() {
		stopPublisher()
		if err := <-publisherDone; err != nil {
			slog.Error("user outbox publisher stopped")
		}
	}()
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("user HTTP server listening", "service", serviceName, "address", listener.Addr().String())
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			<-done
			return err
		}
		err := <-done
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
