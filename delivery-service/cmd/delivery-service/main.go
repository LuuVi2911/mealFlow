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
	"syscall"
	"time"

	"github.com/LuuVi2911/mealFlow/delivery-service/internal/api"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
)

const serviceName = "delivery-service"

//go:embed route-fixture-v1.json
var defaultRouteFixture string

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := serve(ctx); err != nil {
		slog.Error("delivery startup or shutdown failed", "service", serviceName, "error", err)
		os.Exit(1)
	}
}

func newHandler(fixturePath, orderToken string) (http.Handler, error) {
	contents := []byte(defaultRouteFixture)
	if fixturePath != "" {
		override, err := os.ReadFile(fixturePath)
		if err != nil {
			return nil, fmt.Errorf("load route fixture: %w", err)
		}
		contents = override
	}
	routes, err := domain.ParseRouteTable(bytes.NewReader(contents))
	if err != nil {
		return nil, err
	}
	return api.NewRouter(routes, orderToken)
}

func serve(ctx context.Context) error {
	// Invalid configured fixtures and absent service credentials fail before
	// opening a listening socket. Readiness cannot succeed with defaulted terms.
	handler, err := newHandler(
		os.Getenv("DELIVERY_ROUTE_FIXTURE_FILE"),
		os.Getenv("DELIVERY_ORDER_SERVICE_TOKEN"),
	)
	if err != nil {
		return err
	}
	address := os.Getenv("DELIVERY_HTTP_ADDR")
	if address == "" {
		address = "127.0.0.1:8084"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 * 1024,
	}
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
