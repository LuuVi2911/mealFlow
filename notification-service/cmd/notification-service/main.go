package main

import (
	"context"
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
	"github.com/LuuVi2911/mealFlow/notification-service/internal/api"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository/migrations"
)

const serviceName = "notification-service"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("notification command failed", "service", serviceName)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || (len(args) == 1 && args[0] == "serve") {
		return serve(ctx)
	}
	if len(args) == 1 && args[0] == "migrate" {
		dsn := os.Getenv("NOTIFICATION_MIGRATION_DATABASE_URL")
		if dsn == "" {
			return errors.New("missing NOTIFICATION_MIGRATION_DATABASE_URL")
		}
		return migrations.Up(dsn)
	}
	return errors.New("expected serve or migrate")
}

func serve(ctx context.Context) error {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	dsn := os.Getenv("NOTIFICATION_DATABASE_URL")
	if dsn == "" {
		return errors.New("missing NOTIFICATION_DATABASE_URL")
	}
	pool, err := dbpool.Open(startup, dsn, "NOTIFICATION")
	if err != nil {
		return err
	}
	defer pool.Close()
	store := repository.New(pool)
	if err := store.Ready(startup); err != nil {
		return err
	}
	key, err := auth.LoadPublicKey(os.Getenv("NOTIFICATION_JWT_PUBLIC_KEY_FILE"))
	if err != nil {
		return err
	}
	verifier, err := auth.NewVerifier(key, time.Now)
	if err != nil {
		return err
	}
	inbox := application.NewNotifications(store, nil)
	sender, err := senderFromEnv(store)
	if err != nil {
		return err
	}
	streamReader := application.NewStreamReader(inbox)
	streamPolicy := api.DefaultStreamPolicy()
	streamPolicy.Reader = streamReader
	router := api.NewRouterWithStreamPolicy(inbox, verifier, store.Ready, streamPolicy)
	brokerConfig := os.Getenv("NOTIFICATION_KAFKA_BROKERS")
	if brokerConfig == "" {
		brokerConfig = "127.0.0.1:9092"
	}
	brokers := strings.Split(brokerConfig, ",")
	producer, err := messaging.NewKafkaClient(brokers)
	if err != nil {
		return err
	}
	defer producer.Close()
	address := os.Getenv("NOTIFICATION_HTTP_ADDR")
	if address == "" {
		address = "127.0.0.1:8086"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()
	server := &http.Server{Handler: router, BaseContext: func(net.Listener) context.Context { return ctx }, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024}
	workerCtx, stop := context.WithCancel(ctx)
	workers := make(chan error, 5)
	go func() {
		streamReader.Run(workerCtx)
		workers <- nil
	}()
	go func() {
		workers <- messaging.RunNotification(workerCtx, brokers, []string{events.OrderTopic, events.RestaurantTopic, events.DeliveryTopic}, inbox.Consume)
	}()
	go func() { workers <- inbox.RunRecovery(workerCtx) }()
	go func() { workers <- messaging.NewPublisher(store, producer).Run(workerCtx) }()
	go func() { workers <- sender.Run(workerCtx) }()
	defer func() {
		stop()
		for range cap(workers) {
			if err := <-workers; err != nil {
				slog.Error("notification worker stopped")
			}
		}
	}()
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("notification HTTP server listening", "service", serviceName, "address", listener.Addr().String())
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
