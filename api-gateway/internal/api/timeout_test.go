package api_test

import (
	"bytes"
	"io"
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

func TestBoundedBodyAdmission(t *testing.T) {
	tokens, err := fixtures.New(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/notifications/stream" {
			w.Header().Set("Content-Type", "text/event-stream")
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	traffic := api.DefaultTrafficConfig()
	traffic.OrdinaryConcurrency = 1
	gateway, err := api.NewGateway(api.Config{Verifier: verifier, Upstreams: allUpstreams(target), Traffic: &traffic, MaxBodyBytes: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.BeginDrain()
	send := func(method, path string, body io.Reader) int {
		req := httptest.NewRequest(method, path, body)
		req.Header.Set("Authorization", "Bearer "+tokens.Valid)
		rec := httptest.NewRecorder()
		gateway.ServeHTTP(rec, req)
		return rec.Code
	}
	reader, writer := io.Pipe()
	defer writer.Close()
	defer reader.Close()
	done := make(chan int, 1)
	go func() { done <- send(http.MethodPost, "/auth/login", reader) }()
	if _, err := writer.Write([]byte("{")); err != nil {
		t.Fatal(err)
	}
	if got := send(http.MethodPost, "/auth/register", strings.NewReader("{}")); got != http.StatusServiceUnavailable {
		t.Fatalf("overlapping upload status = %d", got)
	}
	if got := send(http.MethodGet, "/notifications/stream", nil); got != http.StatusOK {
		t.Fatalf("stream status = %d", got)
	}
	if err := writer.CloseWithError(io.ErrUnexpectedEOF); err != nil {
		t.Fatal(err)
	}
	if got := <-done; got != http.StatusBadRequest {
		t.Fatalf("interrupted upload status = %d", got)
	}
	if got := send(http.MethodPost, "/auth/login", io.LimitReader(strings.NewReader("123456789"), 9)); got != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized upload status = %d", got)
	}
	if got := send(http.MethodPost, "/auth/login", strings.NewReader("{}")); got != http.StatusOK {
		t.Fatalf("subsequent upload status = %d", got)
	}
}

func TestGatewayTimeout(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	defer slog.SetDefault(previous)
	now := time.Now().UTC()
	tokens, err := fixtures.New(now)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	var checkoutCalls, resetCalls, getCalls atomic.Int64
	keySeen := make(chan string, 2)
	cancelled := make(chan struct{}, 1)
	streamRelease := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/orders/slow/checkout":
			checkoutCalls.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			keySeen <- r.Header.Get("Idempotency-Key") + "|" + r.Header.Get("X-Correlation-ID")
			<-r.Context().Done()
			cancelled <- struct{}{}
		case "/orders/reset/checkout":
			resetCalls.Add(1)
			conn, _, e := w.(http.Hijacker).Hijack()
			if e == nil {
				_ = conn.Close()
			}
		case "/search":
			if getCalls.Add(1) == 1 {
				conn, _, e := w.(http.Hijacker).Hijack()
				if e == nil {
					_ = conn.Close()
				}
				return
			}
			w.WriteHeader(http.StatusOK)
		case "/notifications/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: first\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-streamRelease:
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, "data: second\n\n")
			w.(http.Flusher).Flush()
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	budget := 150 * time.Millisecond
	gateway, err := api.NewGateway(api.Config{Verifier: verifier, Upstreams: allUpstreams(target), RequestTimeout: budget, MaxBodyBytes: 128, MaxHeaderBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	send := func(method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+tokens.Valid)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		response := httptest.NewRecorder()
		gateway.ServeHTTP(response, req)
		return response
	}
	got := send("POST", "/orders/slow/checkout", `{"private":"secret-body"}`, map[string]string{"Idempotency-Key": "retry-key", "X-Correlation-ID": "corr-test"})
	if got.Code != 504 || checkoutCalls.Load() != 1 {
		t.Fatalf("expected one checkout and 504, got %d calls=%d", got.Code, checkoutCalls.Load())
	}
	select {
	case key := <-keySeen:
		if key != "retry-key|corr-test" {
			t.Fatal("request identities changed")
		}
	case <-time.After(time.Second):
		t.Fatal("missing upstream request")
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("upstream context was not cancelled")
	}
	if got := send("POST", "/orders/reset/checkout", "{}", map[string]string{"Idempotency-Key": "reset-key"}); got.Code != 502 || resetCalls.Load() != 1 {
		t.Fatalf("reset status %d, calls %d", got.Code, resetCalls.Load())
	}
	if got := send("GET", "/search", "", nil); got.Code != 200 || getCalls.Load() != 2 {
		t.Fatalf("GET retry status %d calls %d", got.Code, getCalls.Load())
	}
	if got := send("POST", "http://forged.example/orders/slow/checkout", "{}", nil); got.Code != 400 {
		t.Fatalf("forged target status %d", got.Code)
	}
	if got := send("POST", "/orders/slow/checkout", strings.Repeat("x", 129), nil); got.Code != 413 {
		t.Fatalf("large body status %d", got.Code)
	}
	if got := send("POST", "/orders/slow/checkout", "{}", map[string]string{"X-Big": strings.Repeat("x", 4097)}); got.Code != 431 {
		t.Fatalf("large headers status %d", got.Code)
	}
	if checkoutCalls.Load() != 1 {
		t.Fatal("rejected requests reached checkout")
	}
	server := httptest.NewServer(gateway)
	defer server.Close()
	req, _ := http.NewRequest("GET", server.URL+"/notifications/stream", nil)
	req.Header.Set("Authorization", "Bearer "+tokens.Valid)
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	content := make([]byte, len("data: first\n\n"))
	if _, err := io.ReadFull(response.Body, content); err != nil {
		t.Fatal(err)
	}
	timer := time.NewTimer(2 * budget)
	<-timer.C
	// A stream still connected after ordinary deadline must close only on client disconnect here.
	if response.StatusCode != 200 || string(content) != "data: first\n\n" {
		t.Fatal("stream handshake failed")
	}
	close(streamRelease)
	second, err := io.ReadAll(response.Body)
	if err != nil || string(second) != "data: second\n\n" {
		t.Fatal("stream ended before its second event")
	}
	response.Body.Close()
	server.Close()
	if strings.Contains(logs.String(), tokens.Valid) || strings.Contains(logs.String(), "secret-body") {
		t.Fatal("gateway logs leaked request contents")
	}
	if !strings.Contains(logs.String(), "UPSTREAM_TIMEOUT") || !strings.Contains(logs.String(), "UPSTREAM_ERROR") {
		t.Fatal("missing safe failure classes")
	}
	t.Logf("actor=%s timeout=504 reset=502 checkout_calls=%d reset_calls=%d read_calls=%d",
		tokens.Subject, checkoutCalls.Load(), resetCalls.Load(), getCalls.Load())
	t.Logf("safe upstream diagnostic observations: %s", logs.String())
}
