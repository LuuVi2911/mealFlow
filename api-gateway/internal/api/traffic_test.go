package api_test

import (
	"io"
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
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

func TestStreamFailuresLeaveInboxAvailable(t *testing.T) {
	now := time.Now()
	tokens, err := fixtures.New(now)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/notifications/stream" {
			attempts.Add(1)
			w.Header().Set("Retry-After", "1")
			http.Error(w, "STREAM_UNAVAILABLE", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := api.NewGateway(api.Config{Verifier: verifier, Upstreams: allUpstreams(target), Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.BeginDrain()
	send := func(path string) int {
		t.Helper()
		token, err := tokens.Issue(uuid.NewString(), auth.Customer)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		response := httptest.NewRecorder()
		gateway.ServeHTTP(response, req)
		return response.Code
	}
	for range 5 {
		if got := send("/notifications/stream"); got != http.StatusServiceUnavailable {
			t.Fatalf("stream status = %d", got)
		}
	}
	if got := send("/notifications"); got != http.StatusOK {
		t.Fatalf("inbox status = %d after stream failures", got)
	}
	if got := send("/notifications/stream"); got != http.StatusServiceUnavailable || attempts.Load() != 5 {
		t.Fatalf("open stream circuit returned %d after %d upstream calls", got, attempts.Load())
	}
}

func TestGatewayTrafficControls(t *testing.T) {
	var clock atomic.Int64
	clock.Store(time.Now().Truncate(time.Second).UnixNano())
	now := func() time.Time { return time.Unix(0, clock.Load()).UTC() }
	tokens, err := fixtures.New(now())
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, now)
	if err != nil {
		t.Fatal(err)
	}
	other, err := tokens.Issue(uuid.NewString(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	var checkoutCalls, orderCalls, streamCalls atomic.Int64
	var failOrders atomic.Bool
	var holdProbe atomic.Bool
	probeStarted := make(chan struct{}, 1)
	probeRelease := make(chan struct{})
	streamNext := make(chan struct{})
	streamCancelled := make(chan struct{}, 8)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/checkout"):
			checkoutCalls.Add(1)
			w.WriteHeader(200)
		case r.URL.Path == "/orders":
			orderCalls.Add(1)
			if failOrders.Load() {
				<-r.Context().Done()
				return
			}
			if holdProbe.Load() {
				probeStarted <- struct{}{}
				select {
				case <-probeRelease:
				case <-r.Context().Done():
					return
				}
			}
			w.WriteHeader(200)
		case r.URL.Path == "/notifications/stream":
			if r.Header.Get("Last-Event-ID") != "9" {
				w.WriteHeader(400)
				return
			}
			streamCalls.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: first\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-streamNext:
			case <-r.Context().Done():
				streamCancelled <- struct{}{}
				return
			}
			_, _ = io.WriteString(w, "data: second\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			streamCancelled <- struct{}{}
		default:
			w.WriteHeader(200)
		}
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	budget := 250 * time.Millisecond
	gateway, err := api.NewGateway(api.Config{Verifier: verifier, Upstreams: allUpstreams(target), Now: now, RequestTimeout: budget})
	if err != nil {
		t.Fatal(err)
	}
	send := func(method, path, token string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		response := httptest.NewRecorder()
		gateway.ServeHTTP(response, req)
		return response
	}
	for i, want := range []int{200, 200, 429} {
		got := send("POST", "/orders/ord-1/checkout", tokens.Valid)
		if got.Code != want {
			t.Fatalf("checkout %d status %d want %d", i, got.Code, want)
		}
		if want == 429 && got.Header().Get("Retry-After") == "" {
			t.Fatal("missing Retry-After")
		}
	}
	if got := send("POST", "/orders/ord-2/checkout", other); got.Code != 200 {
		t.Fatal("second customer's quota was affected")
	}
	if checkoutCalls.Load() != 3 {
		t.Fatalf("checkout upstream count %d", checkoutCalls.Load())
	}

	failOrders.Store(true)
	for i := range 5 {
		if got := send("GET", "/orders", tokens.Valid); got.Code != 504 {
			t.Fatalf("failure %d status %d", i, got.Code)
		}
	}
	if got := send("GET", "/orders", tokens.Valid); got.Code != 503 || got.Header().Get("Retry-After") != "10" || orderCalls.Load() != 5 {
		t.Fatalf("breaker did not isolate upstream: %d calls %d", got.Code, orderCalls.Load())
	}
	if got := send("GET", "/restaurants/r1", ""); got.Code != 200 {
		t.Fatal("unrelated upstream unavailable")
	}
	clock.Add(int64(10 * time.Second))
	failOrders.Store(false)
	holdProbe.Store(true)
	probeDone := make(chan int, 1)
	go func() { probeDone <- send("GET", "/orders", tokens.Valid).Code }()
	select {
	case <-probeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("missing recovery probe")
	}
	if got := send("GET", "/orders", other); got.Code != 503 || got.Header().Get("Retry-After") != "1" {
		t.Fatal("second probe admitted")
	}
	holdProbe.Store(false)
	close(probeRelease)
	if got := <-probeDone; got != 200 {
		t.Fatal("probe did not recover")
	}
	if got := send("GET", "/orders", tokens.Valid); got.Code != 200 {
		t.Fatal("circuit did not close")
	}
	if orderCalls.Load() != 7 {
		t.Fatalf("unexpected order upstream calls %d", orderCalls.Load())
	}

	malformedStream := httptest.NewRequest(http.MethodGet, "/notifications/stream", strings.NewReader("invalid body"))
	malformedStream.Header.Set("Authorization", "Bearer "+tokens.Valid)
	malformedResponse := httptest.NewRecorder()
	gateway.ServeHTTP(malformedResponse, malformedStream)
	if malformedResponse.Code != 400 || streamCalls.Load() != 0 {
		t.Fatal("stream request body was forwarded")
	}
	server := httptest.NewServer(gateway)
	defer server.Close()
	streamToken, err := tokens.Sign(auth.Claims{Role: auth.Customer, RegisteredClaims: jwt.RegisteredClaims{
		Subject: uuid.NewString(), Issuer: auth.Issuer, Audience: jwt.ClaimStrings{auth.Audience},
		IssuedAt: jwt.NewNumericDate(now()), ExpiresAt: jwt.NewNumericDate(now().Add(2 * time.Second)),
	}})
	if err != nil {
		t.Fatal(err)
	}
	open := func(token string, want int) *http.Response {
		t.Helper()
		req, _ := http.NewRequest("GET", server.URL+"/notifications/stream", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Last-Event-ID", "9")
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if response.StatusCode != want {
			response.Body.Close()
			t.Fatalf("stream status %d want %d", response.StatusCode, want)
		}
		return response
	}
	first := open(streamToken, 200)
	defer first.Body.Close()
	second := open(streamToken, 200)
	defer second.Body.Close()
	denied := open(streamToken, 429)
	denied.Body.Close()
	independent := open(other, 200)
	defer independent.Body.Close()
	if streamCalls.Load() != 3 {
		t.Fatalf("stream cap failed, calls %d", streamCalls.Load())
	}
	data := make([]byte, len("data: first\n\n"))
	if _, err := io.ReadFull(first.Body, data); err != nil {
		t.Fatal(err)
	}
	<-time.After(2 * budget)
	close(streamNext)
	secondData := make([]byte, len("data: second\n\n"))
	if _, err := io.ReadFull(first.Body, secondData); err != nil || string(secondData) != "data: second\n\n" {
		t.Fatal("ordinary timeout affected SSE")
	}
	ended := make(chan error, 1)
	go func() { _, err := io.ReadAll(first.Body); ended <- err }()
	select {
	case <-ended:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not close at token expiry")
	}
	select {
	case <-streamCancelled:
	case <-time.After(time.Second):
		t.Fatal("upstream stream not cancelled")
	}
	gateway.BeginDrain()
	if got := send("GET", "/readyz", ""); got.Code != 503 || got.Header().Get("Retry-After") != "1" {
		t.Fatal("draining gateway remains ready")
	}
	independent.Body.Close()
	t.Logf("actor=%s checkout_http=200,200,429 independent=200 checkout_upstream_calls=%d order_upstream_calls=%d stream_upstream_calls=%d",
		tokens.Subject, checkoutCalls.Load(), orderCalls.Load(), streamCalls.Load())
}

func TestGatewayIndependentConcurrencyCaps(t *testing.T) {
	now := time.Now()
	tokens, err := fixtures.New(now)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	other, err := tokens.Issue(uuid.NewString(), auth.Customer)
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/notifications":
			entered <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			w.WriteHeader(200)
		case "/notifications/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: hello\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			w.WriteHeader(200)
		}
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	settings := api.DefaultTrafficConfig()
	settings.OrdinaryConcurrency = 1
	settings.StreamConcurrency = 1
	gateway, err := api.NewGateway(api.Config{Verifier: verifier, Upstreams: allUpstreams(target), Traffic: &settings})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(gateway)
	defer server.Close()
	call := func(path, token string) (*http.Response, error) {
		request, _ := http.NewRequest("GET", server.URL+path, nil)
		if token != "" {
			request.Header.Set("Authorization", "Bearer "+token)
		}
		return http.DefaultClient.Do(request)
	}
	normalDone := make(chan int, 1)
	go func() {
		response, err := call("/notifications", tokens.Valid)
		if err != nil {
			normalDone <- 0
			return
		}
		defer response.Body.Close()
		normalDone <- response.StatusCode
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("ordinary request did not enter upstream")
	}
	response, err := call("/notifications", other)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 503 || response.Header.Get("Retry-After") != "1" {
		response.Body.Close()
		t.Fatal("ordinary cap failed")
	}
	response.Body.Close()
	stream, err := call("/notifications/stream", tokens.Valid)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()
	if stream.StatusCode != 200 {
		t.Fatal("ordinary cap blocked independent stream slot")
	}
	denied, err := call("/notifications/stream", other)
	if err != nil {
		t.Fatal(err)
	}
	if denied.StatusCode != 503 || denied.Header.Get("Retry-After") != "1" {
		denied.Body.Close()
		t.Fatal("stream upstream cap failed")
	}
	denied.Body.Close()
	public, err := call("/search", "")
	if err != nil {
		t.Fatal(err)
	}
	if public.StatusCode != 200 {
		public.Body.Close()
		t.Fatal("unrelated route affected by cap")
	}
	public.Body.Close()
	close(release)
	if got := <-normalDone; got != 200 {
		t.Fatal("ordinary request did not finish")
	}
	gateway.BeginDrain()
}

func TestGatewayKnownUnavailableRetryHint(t *testing.T) {
	now := time.Now()
	tokens, err := fixtures.New(now)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("hint") == "true" {
			w.Header().Set("Retry-After", "7")
		}
		w.WriteHeader(http.StatusServiceUnavailable)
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
	cases := []struct{ name, path, hint string }{
		{name: "default hint", path: "/search", hint: "1"},
		{name: "upstream hint", path: "/search?hint=true", hint: "7"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, tc.path, nil)
			response := httptest.NewRecorder()
			gateway.ServeHTTP(response, request)
			if response.Code != http.StatusServiceUnavailable || response.Header().Get("Retry-After") != tc.hint {
				t.Fatalf("unexpected unavailable response: %d retry hint %q", response.Code, response.Header().Get("Retry-After"))
			}
		})
	}
}
