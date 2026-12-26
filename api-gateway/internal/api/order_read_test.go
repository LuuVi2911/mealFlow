package api_test

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/api-gateway/internal/api"
	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
)

func TestOrderQueryCanary(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	defer slog.SetDefault(previous)
	now := time.Now()
	tokens, err := fixtures.New(now)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	var commandStatus, queryStatus atomic.Int32
	var fresh atomic.Bool
	checkToken := func(r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+tokens.Valid {
			t.Error("did not preserve the customer token")
		}
	}
	command := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkToken(r)
		w.Header().Set("X-Fixture-Read", "command")
		w.WriteHeader(int(commandStatus.Load()))
	}))
	defer command.Close()
	query := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkToken(r)
		if r.Header.Get("X-Order-Query-Fresh") != "" {
			t.Error("forwarded caller-provided freshness header")
		}
		if fresh.Load() {
			w.Header().Set("X-Order-Query-Fresh", "true")
			w.Header().Set("X-Order-Query-Source", "standby")
		}
		w.Header().Set("X-Fixture-Read", "query")
		w.WriteHeader(int(queryStatus.Load()))
	}))
	defer query.Close()
	c, err := url.Parse(command.URL)
	if err != nil {
		t.Fatal(err)
	}
	q, err := url.Parse(query.URL)
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := api.NewGateway(api.Config{Verifier: verifier, Upstreams: allUpstreams(c), OrderQuery: q})
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.BeginDrain()
	send := func(method, path, owner string, status int) {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		req.Header.Set("Authorization", "Bearer "+tokens.Valid)
		req.Header.Set("X-Order-Query-Fresh", "true")
		res := httptest.NewRecorder()
		gateway.ServeHTTP(res, req)
		if res.Code != status || res.Header().Get("X-Fixture-Read") != owner || res.Header().Get("X-Order-Query-Fresh") != "" || res.Header().Get("X-Order-Query-Source") != "" {
			t.Fatalf("read got status=%d owner=%s, want status=%d owner=%s", res.Code, res.Header().Get("X-Fixture-Read"), status, owner)
		}
	}
	queryStatus.Store(200)
	commandStatus.Store(200)
	fresh.Store(true)
	send("GET", "/orders", "query", 200)
	send("GET", "/orders/fixture-order", "command", 200)
	send("POST", "/orders", "command", 200)
	fresh.Store(false)
	send("GET", "/orders", "command", 200)
	queryStatus.Store(404)
	commandStatus.Store(404)
	send("GET", "/orders/fixture-order/history", "command", 404)
	query.Close()
	commandStatus.Store(200)
	send("GET", "/orders", "command", 200)
	for _, field := range []string{`"source":"standby"`, `"reason":"unconfirmed"`, `"reason":"query_status"`, `"reason":"transport"`} {
		if !strings.Contains(logs.String(), field) {
			t.Errorf("missing route telemetry %s", field)
		}
	}
	if strings.Contains(logs.String(), tokens.Valid) {
		t.Fatal("logged customer token")
	}
}
