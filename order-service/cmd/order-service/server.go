package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/api"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/jackc/pgx/v5/pgxpool"
)

func serve(ctx context.Context) error {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	dsn := os.Getenv("ORDER_DATABASE_URL")
	if dsn == "" {
		return errors.New("missing ORDER_DATABASE_URL")
	}
	cfg, err := orderPoolConfig(startup, dsn)
	if err != nil {
		return err
	}
	pool, err := pgxpool.NewWithConfig(startup, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	// During rollback the embedded worker can rejoin the same archive group.
	var archivePool *pgxpool.Pool
	switch os.Getenv("ORDER_ARCHIVE_MODE") {
	case "", "embedded":
		archivePool, err = openArchivePool(startup, cfg.Copy())
		if err != nil {
			return err
		}
		defer archivePool.Close()
	case "external":
	default:
		return errors.New("invalid ORDER_ARCHIVE_MODE")
	}
	store := repository.New(pool)
	if err := store.Ready(startup); err != nil {
		return err
	}
	publicKey, err := auth.LoadPublicKey(os.Getenv("ORDER_JWT_PUBLIC_KEY_FILE"))
	if err != nil {
		return err
	}
	verifier, err := auth.NewVerifier(publicKey, time.Now)
	if err != nil {
		return err
	}
	brokers := os.Getenv("ORDER_KAFKA_BROKERS")
	if brokers == "" {
		brokers = "127.0.0.1:9092"
	}
	kafka, err := messaging.NewKafkaClient(strings.Split(brokers, ","))
	if err != nil {
		return err
	}
	defer kafka.Close()
	address := os.Getenv("ORDER_HTTP_ADDR")
	if address == "" {
		address = "127.0.0.1:8082"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()
	restaurantURL := os.Getenv("ORDER_RESTAURANT_URL")
	if restaurantURL == "" {
		restaurantURL = "http://127.0.0.1:8083"
	}
	deliveryURL := os.Getenv("ORDER_DELIVERY_URL")
	if deliveryURL == "" {
		deliveryURL = "http://127.0.0.1:8084"
	}
	quoteClient, err := application.NewQuoteClient(restaurantURL, os.Getenv("RESTAURANT_ORDER_SERVICE_TOKEN"), deliveryURL, os.Getenv("DELIVERY_ORDER_SERVICE_TOKEN"))
	if err != nil {
		return err
	}
	drafts := application.NewDrafts(store, nil)
	router := api.NewRouter(drafts, verifier, store.Ready, application.NewQuotes(drafts, quoteClient))
	if err := api.RegisterDeliveryDetails(router, store, os.Getenv("ORDER_DELIVERY_SERVICE_TOKEN")); err != nil {
		return err
	}
	if err := api.RegisterQueryFreshness(router, store, os.Getenv("ORDER_QUERY_SERVICE_TOKEN")); err != nil {
		return err
	}
	server := &http.Server{Handler: router, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024}
	workflow := application.NewWorkflow(drafts)
	inbox, err := application.NewInbox(store, messaging.WorkflowGroup, workflow.Handle, application.DefaultReplayPolicy(), nil)
	if err != nil {
		return err
	}
	paymentURL := os.Getenv("ORDER_PAYMENT_URL")
	if paymentURL == "" {
		paymentURL = "http://127.0.0.1:8085"
	}
	paymentLookup, err := application.NewPaymentLookup(paymentURL, os.Getenv("PAYMENT_ORDER_SERVICE_TOKEN"))
	if err != nil {
		return err
	}
	policy := application.DefaultReconcilePolicy()
	if value := os.Getenv("ORDER_PAYMENT_RECONCILE_WAIT"); value != "" {
		policy.InitialWait, err = time.ParseDuration(value)
		if err != nil {
			return err
		}
	}
	reconciler, err := application.NewReconciler(drafts, inbox, paymentLookup, policy)
	if err != nil {
		return err
	}
	stallTarget := application.DefaultKitchenStallTarget
	if raw := os.Getenv("ORDER_KITCHEN_STALL_TARGET"); raw != "" {
		stallTarget, err = time.ParseDuration(raw)
		if err != nil || stallTarget <= 0 {
			return errors.New("invalid ORDER_KITCHEN_STALL_TARGET")
		}
	}
	workerCtx, stopWorkers := context.WithCancel(ctx)
	workers := 7
	if archivePool != nil {
		workers++
	}
	workersDone := make(chan error, workers)
	go func() { workersDone <- application.NewSagaWorker(drafts, inbox, quoteClient).Run(workerCtx) }()
	go func() { workersDone <- reconciler.Run(workerCtx, 250*time.Millisecond) }()
	go func() {
		workersDone <- messaging.RunWorkflow(workerCtx, strings.Split(brokers, ","), []string{events.PaymentTopic, events.RestaurantTopic, events.DeliveryTopic}, inbox.Consume)
	}()
	go func() { workersDone <- inbox.RunReplay(workerCtx, 250*time.Millisecond) }()
	go func() { workersDone <- drafts.RunExpiry(workerCtx, 250*time.Millisecond) }()
	go func() { workersDone <- workflow.RunKitchenAlerts(workerCtx, store, stallTarget) }()
	go func() { workersDone <- messaging.NewPublisher(store, kafka).Run(workerCtx) }()
	if archivePool != nil {
		go func() { workersDone <- consumeArchive(workerCtx, brokers, archivePool) }()
	}
	return supervise(ctx, server, listener, stopWorkers, workersDone, workers)
}

func supervise(ctx context.Context, server *http.Server, listener net.Listener, stopWorkers context.CancelFunc, workersDone <-chan error, workers int) error {
	defer func() {
		stopWorkers()
		for range workers {
			if err := <-workersDone; err != nil {
				slog.Error("order worker stopped")
			}
		}
	}()
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("order HTTP server listening", "service", serviceName, "address", listener.Addr().String())
	var workerFailure error
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case err := <-workersDone:
		workers--
		if ctx.Err() == nil {
			workerFailure = errors.New("order worker exited unexpectedly")
			if err != nil {
				workerFailure = fmt.Errorf("order worker stopped: %w", err)
			}
		}
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		closeErr := server.Close()
		<-done
		return errors.Join(workerFailure, err, closeErr)
	}
	err := <-done
	if errors.Is(err, http.ErrServerClosed) {
		return workerFailure
	}
	return errors.Join(workerFailure, err)
}
