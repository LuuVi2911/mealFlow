package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/LuuVi2911/mealFlow/api-gateway/internal/api"
	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
)

const serviceName = "api-gateway"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := serve(ctx); err != nil {
		slog.Error("gateway startup or shutdown failed", "service", serviceName)
		os.Exit(1)
	}
}

func serve(ctx context.Context) error {
	public, err := auth.LoadPublicKey(os.Getenv("GATEWAY_JWT_PUBLIC_KEY_FILE"))
	if err != nil {
		return err
	}
	verifier, err := auth.NewVerifier(public, time.Now)
	if err != nil {
		return err
	}
	defaults := map[api.Service]string{
		api.User: "http://127.0.0.1:8081", api.Order: "http://127.0.0.1:8082", api.Restaurant: "http://127.0.0.1:8083",
		api.Delivery: "http://127.0.0.1:8084", api.Notification: "http://127.0.0.1:8086", api.Search: "http://127.0.0.1:8087",
	}
	upstreams := make(map[api.Service]*url.URL)
	for service, fallback := range defaults {
		value := os.Getenv("GATEWAY_" + strings.ToUpper(string(service)) + "_URL")
		if value == "" {
			value = fallback
		}
		upstream, err := url.Parse(value)
		if err != nil {
			return err
		}
		upstreams[service] = upstream
	}
	traffic := api.DefaultTrafficConfig()
	if raw := os.Getenv("GATEWAY_TRAFFIC_CONFIG"); raw != "" {
		decoder := json.NewDecoder(strings.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&traffic); err != nil {
			return errors.New("invalid gateway traffic configuration")
		}
		if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
			return errors.New("unexpected gateway configuration data")
		}
	}
	if value := os.Getenv("GATEWAY_TRUSTED_PROXIES"); value != "" {
		for _, raw := range strings.Split(value, ",") {
			prefix, err := netip.ParsePrefix(strings.TrimSpace(raw))
			if err != nil {
				return err
			}
			traffic.TrustedProxies = append(traffic.TrustedProxies, prefix)
		}
	}
	var orderQuery *url.URL
	if value := os.Getenv("GATEWAY_ORDER_QUERY_URL"); value != "" {
		orderQuery, err = url.Parse(value)
		if err != nil {
			return fmt.Errorf("invalid Order Query URL: %w", err)
		}
	}
	gateway, err := api.NewGateway(api.Config{Verifier: verifier, Upstreams: upstreams, Traffic: &traffic, OrderQuery: orderQuery})
	if err != nil {
		return err
	}
	defer gateway.BeginDrain()
	address := os.Getenv("GATEWAY_HTTP_ADDR")
	if address == "" {
		address = "127.0.0.1:8080"
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := &http.Server{Handler: gateway, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("gateway HTTP server listening", "service", serviceName, "address", listener.Addr().String())
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		gateway.BeginDrain()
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
