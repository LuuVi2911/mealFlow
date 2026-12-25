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

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/search-service/internal/api"
	"github.com/LuuVi2911/mealFlow/search-service/internal/application"
	"github.com/LuuVi2911/mealFlow/search-service/internal/elasticsearch"
	"github.com/LuuVi2911/mealFlow/search-service/internal/messaging"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

const serviceName = "search-service"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("search command failed", "service", serviceName)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || (len(args) == 1 && args[0] == "serve") {
		return serve(ctx)
	}
	if len(args) == 1 && args[0] == "migrate" {
		dsn := os.Getenv("SEARCH_MIGRATION_DATABASE_URL")
		if dsn == "" {
			return errors.New("missing SEARCH_MIGRATION_DATABASE_URL")
		}
		return migrations.Up(dsn)
	}
	if len(args) == 1 && args[0] == "reindex" {
		return reindex(ctx)
	}
	return errors.New("expected serve, migrate or reindex")
}

func runtimePool(ctx context.Context, job bool) (*pgxpool.Pool, error) {
	dsn := os.Getenv("SEARCH_DATABASE_URL")
	if dsn == "" {
		return nil, errors.New("missing SEARCH_DATABASE_URL")
	}
	if job {
		return dbpool.OpenJob(ctx, dsn, "SEARCH")
	}
	return dbpool.Open(ctx, dsn, "SEARCH")
}

func indexClient() (*elasticsearch.Client, error) {
	endpoint := os.Getenv("SEARCH_ELASTICSEARCH_URL")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:9200"
	}
	return elasticsearch.New(endpoint)
}

func reindex(ctx context.Context) error {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := runtimePool(startup, true)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := repository.New(pool)
	if err := store.Ready(startup); err != nil {
		return err
	}
	index, err := indexClient()
	if err != nil {
		return err
	}
	result, err := application.NewRebuilder(store, index).Run(ctx)
	if err != nil {
		return err
	}
	slog.Info("search rebuild completed", "runId", result.RunID, "index", result.TargetIndex, "watermark", result.Watermark, "documents", result.Documents)
	return nil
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
	catalog := application.NewCatalog(store)
	index, err := indexClient()
	if err != nil {
		return err
	}
	indexer := application.NewIndexer(store, index)
	router := http.NewServeMux()
	router.Handle("GET /search", api.NewSearch(index))
	router.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	router.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		check, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := store.Ready(check); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	brokers := os.Getenv("SEARCH_KAFKA_BROKERS")
	if brokers == "" {
		brokers = "127.0.0.1:9092"
	}
	address := os.Getenv("SEARCH_HTTP_ADDR")
	if address == "" {
		address = "127.0.0.1:8087"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()
	server := &http.Server{Handler: router, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024}
	workerCtx, stop := context.WithCancel(ctx)
	workers := make(chan error, 2)
	go func() { workers <- catalog.RunRecovery(workerCtx) }()
	indexingDone := make(chan struct{})
	go func() { defer close(indexingDone); indexer.Run(workerCtx) }()
	go func() {
		workers <- messaging.RunSearch(workerCtx, strings.Split(brokers, ","), []string{events.RestaurantTopic, events.OrderTopic}, catalog.Consume)
	}()
	defer func() {
		stop()
		<-indexingDone
		for range 2 {
			if err := <-workers; err != nil {
				slog.Error("search worker stopped")
			}
		}
	}()
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("search HTTP server listening", "service", serviceName, "address", listener.Addr().String())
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
