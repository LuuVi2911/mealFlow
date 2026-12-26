package main

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	authfixtures "github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	"github.com/LuuVi2911/mealFlow/order-service/internal/testutil"
)

func TestWorkerExitStopsServer(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failure error
	}{
		{"error", errors.New("worker failed")},
		{"unexpected return", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			workerCtx, stop := context.WithCancel(ctx)
			defer stop()
			workers := make(chan error, 2)
			go func() {
				<-workerCtx.Done()
				workers <- nil
			}()
			workers <- tc.failure
			err = supervise(ctx, &http.Server{}, listener, stop, workers, 2)
			if ctx.Err() != nil || err == nil || tc.failure != nil && !errors.Is(err, tc.failure) {
				t.Fatalf("worker exit returned %v with parent context %v", err, ctx.Err())
			}
			if len(workers) != 0 {
				t.Fatal("worker results were not drained")
			}
		})
	}
}

func TestOrderHTTPStartup(t *testing.T) {
	ctx := t.Context()
	database := testutil.NewDatabase(t, ctx)
	tokens, err := authfixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	publicKey, err := x509.MarshalPKIXPublicKey(tokens.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(t.TempDir(), "public.pem")
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicKey}), 0o600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ORDER_DATABASE_URL", database.RuntimeURL)
	t.Setenv("ORDER_JWT_PUBLIC_KEY_FILE", keyFile)
	t.Setenv("ORDER_HTTP_ADDR", address)
	t.Setenv("ORDER_KAFKA_BROKERS", "127.0.0.1:1")
	t.Setenv("RESTAURANT_ORDER_SERVICE_TOKEN", "fixture-restaurant")
	t.Setenv("DELIVERY_ORDER_SERVICE_TOKEN", "fixture-delivery")
	t.Setenv("PAYMENT_ORDER_SERVICE_TOKEN", "fixture-payment")
	t.Setenv("ORDER_DELIVERY_SERVICE_TOKEN", "fixture-delivery-details")
	t.Setenv("ORDER_PAYMENT_URL", "http://127.0.0.1:1")
	t.Setenv("ORDER_RESTAURANT_URL", "http://127.0.0.1:1")
	t.Setenv("ORDER_DELIVERY_URL", "http://127.0.0.1:1")
	serverCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(serverCtx, []string{"serve"}) }()
	t.Cleanup(func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Order shutdown: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Error("Order did not drain")
		}
	})
	ready, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	client := &http.Client{Timeout: time.Second}
	for {
		req, err := http.NewRequestWithContext(ready, http.MethodGet, "http://"+address+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 204 {
				break
			}
		}
		select {
		case err := <-done:
			done <- err
			t.Fatal("Order exited before readiness")
		case <-ready.Done():
			t.Fatal("Order did not become ready")
		case <-ticker.C:
		}
	}
	gateway := testutil.StartGateway(t, ctx, "http://"+address, tokens.PublicKey)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, gateway+"/orders", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+tokens.Valid)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 201 {
		t.Fatalf("create through real entry point: %d", resp.StatusCode)
	}
	var result struct {
		ID        string    `json:"orderId"`
		CreatedAt time.Time `json:"createdAt"`
		ExpiresAt time.Time `json:"expiresAt"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if result.ID == "" || result.ExpiresAt.Sub(result.CreatedAt) != 5*time.Minute {
		t.Fatal("wrong created deadline")
	}
	var count int
	if err := database.Runtime.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND published_at IS NULL", result.ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("broker outage lost durable progress: %d %v", count, err)
	}
	t.Log("normal Order startup, real database clock, Gateway create and durable outbox during broker outage passed")
}
