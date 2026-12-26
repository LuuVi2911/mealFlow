package api_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/api-gateway/internal/api"
	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
)

func TestGatewayReadConnections(t *testing.T) {
	tokens, err := fixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	peers := make(chan string, 16)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peers <- r.RemoteAddr
		if calls.Add(1) > 8 {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := api.NewGateway(api.Config{Verifier: verifier, Upstreams: allUpstreams(target)})
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.BeginDrain()
	read := func() int {
		req := httptest.NewRequest(http.MethodGet, "/search", nil)
		rec := httptest.NewRecorder()
		gateway.ServeHTTP(rec, req)
		return rec.Code
	}
	connections := map[string]bool{}
	for range 8 {
		if status := read(); status != http.StatusOK {
			t.Fatalf("read returned %d", status)
		}
		connections[<-peers] = true
	}
	if status := read(); status != http.StatusBadGateway || calls.Load() != 10 {
		t.Fatalf("reset returned %d after %d calls", status, calls.Load())
	}
	if len(connections) != 1 {
		t.Fatalf("eight reads used %d connections", len(connections))
	}
}
