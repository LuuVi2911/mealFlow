package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type Config struct {
	Verifier               *auth.Verifier
	Upstreams              map[Service]*url.URL
	OrderQuery             *url.URL
	RequestTimeout         time.Duration
	StreamHandshakeTimeout time.Duration
	MaxBodyBytes           int64
	MaxHeaderBytes         int
	Now                    func() time.Time
	Traffic                *TrafficConfig
}
type Gateway struct {
	verifier       *auth.Verifier
	router         http.Handler
	proxies        map[Service]*httputil.ReverseProxy
	streamProxies  map[Service]*httputil.ReverseProxy
	queryProxy     *httputil.ReverseProxy
	queryGate      *upstreamGate
	requestTimeout time.Duration
	maxBodyBytes   int64
	bodySlots      chan struct{}
	maxHeaderBytes int
	traffic        *traffic
	draining       atomic.Bool
	streamContext  context.Context
	stopStreams    context.CancelFunc
}
type requestKey struct{}
type requestInfo struct {
	id, correlationID, subject, role, token, clientIP string
	expiresAt                                         time.Time
}

func info(r *http.Request) requestInfo { return r.Context().Value(requestKey{}).(requestInfo) }

func NewGateway(config Config) (*Gateway, error) {
	if config.Verifier == nil {
		return nil, errors.New("JWT public verifier is required")
	}
	if config.RequestTimeout == 0 {
		config.RequestTimeout = 3 * time.Second
	}
	if config.StreamHandshakeTimeout == 0 {
		config.StreamHandshakeTimeout = 3 * time.Second
	}
	if config.MaxBodyBytes == 0 {
		config.MaxBodyBytes = 1 << 20
	}
	if config.MaxHeaderBytes == 0 {
		config.MaxHeaderBytes = 16 << 10
	}
	if config.RequestTimeout < 0 || config.StreamHandshakeTimeout < 0 || config.MaxBodyBytes < 0 || config.MaxHeaderBytes < 0 {
		return nil, errors.New("invalid request or transport limits")
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	trafficConfig := DefaultTrafficConfig()
	if config.Traffic != nil {
		trafficConfig = *config.Traffic
		trafficConfig.TrustedProxies = append([]netip.Prefix(nil), config.Traffic.TrustedProxies...)
	}
	if err := trafficConfig.validate(); err != nil {
		return nil, err
	}
	streamContext, stopStreams := context.WithCancel(context.Background())
	g := &Gateway{verifier: config.Verifier, proxies: make(map[Service]*httputil.ReverseProxy),
		bodySlots:     make(chan struct{}, trafficConfig.OrdinaryConcurrency),
		streamProxies: make(map[Service]*httputil.ReverseProxy), requestTimeout: config.RequestTimeout,
		maxBodyBytes: config.MaxBodyBytes, maxHeaderBytes: config.MaxHeaderBytes, traffic: newTraffic(trafficConfig, config.Now), streamContext: streamContext, stopStreams: stopStreams}
	for _, service := range Services() {
		target := config.Upstreams[service]
		if !validUpstream(target) {
			stopStreams()
			return nil, fmt.Errorf("invalid fixed upstream for %s", service)
		}
		copyURL := *target
		g.proxies[service] = newProxy(service, &copyURL, &circuitTransport{service: service, base: newRetryTransport(config.RequestTimeout, trafficConfig.OrdinaryConcurrency)}, false)
		g.streamProxies[service] = newProxy(service, &copyURL, &circuitTransport{service: service, base: newTransport(config.StreamHandshakeTimeout, trafficConfig.StreamConcurrency)}, true)
	}
	if config.OrderQuery != nil {
		if !validUpstream(config.OrderQuery) {
			stopStreams()
			return nil, errors.New("invalid fixed upstream for order-query")
		}
		g.configureOrderQuery(config.OrderQuery)
	}
	router := chi.NewRouter()
	router.Use(g.requestBoundary)
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	router.Get("/readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	router.NotFound(func(w http.ResponseWriter, r *http.Request) { writeError(w, r, http.StatusNotFound, "ROUTE_NOT_FOUND") })
	router.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED")
	})
	for _, route := range routePolicies() {
		router.MethodFunc(route.method, route.path, g.forward(route))
	}
	g.router = router
	return g, nil
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) { g.router.ServeHTTP(w, r) }

// BeginDrain rejects new traffic and cancels existing SSE connections, allowing
// ordinary in-flight requests to finish within their own budget.
func (g *Gateway) BeginDrain() { g.draining.Store(true); g.stopStreams() }

func (g *Gateway) requestBoundary(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := uuid.NewString()
		correlationID := safeID(r.Header.Get("X-Correlation-ID"))
		if correlationID == "" {
			correlationID = id
		}
		w.Header().Set("X-Request-ID", id)
		r = r.WithContext(context.WithValue(r.Context(), requestKey{}, requestInfo{id: id, correlationID: correlationID, clientIP: clientIP(r, g.traffic.config.TrustedProxies)}))
		if headerSize(r) > g.maxHeaderBytes {
			writeError(w, r, http.StatusRequestHeaderFieldsTooLarge, "HEADERS_TOO_LARGE")
			return
		}
		if g.draining.Load() && r.URL.Path != "/healthz" {
			writeUnavailable(w, r, "GATEWAY_DRAINING", 1)
			return
		}
		if r.ContentLength > g.maxBodyBytes {
			writeError(w, r, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE")
			return
		}
		// Reject non-canonical and absolute-form targets before any routing decision.
		if r.URL.IsAbs() || r.URL.Host != "" || r.URL.RawPath != "" || strings.Contains(r.URL.Path, "\\") || path.Clean(r.URL.Path) != r.URL.Path {
			writeError(w, r, http.StatusBadRequest, "INVALID_ROUTE")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func safeID(value string) string {
	if len(value) == 0 || len(value) > 128 {
		return ""
	}
	for _, c := range value {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == ':') {
			return ""
		}
	}
	return value
}

func bearer(r *http.Request) string {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		return ""
	}
	fields := strings.Fields(headers[0])
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return ""
	}
	return fields[1]
}

func (g *Gateway) forward(route policy) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !route.stream {
			ctx, cancel := context.WithTimeout(r.Context(), g.requestTimeout)
			defer cancel()
			r = r.WithContext(ctx)
		} else if r.ContentLength != 0 {
			writeError(w, r, http.StatusBadRequest, "INVALID_STREAM_REQUEST")
			return
		}
		if len(route.roles) == 0 {
			if !g.traffic.limit(w, r, route.group, info(r).clientIP) {
				return
			}
		} else {
			if !g.traffic.limit(w, r, "protected-ip", info(r).clientIP) {
				return
			}
			token := bearer(r)
			claims, err := g.verifier.Verify(token)
			if err != nil {
				writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
				return
			}
			if !slices.Contains(route.roles, claims.Role) {
				writeError(w, r, http.StatusForbidden, "ROLE_DENIED")
				return
			}
			identity := info(r)
			identity.token = token
			identity.subject = claims.Subject
			identity.role = claims.Role
			identity.expiresAt = claims.ExpiresAt.Time
			r = r.WithContext(context.WithValue(r.Context(), requestKey{}, identity))
			if !g.traffic.limit(w, r, route.group, identity.subject) {
				return
			}
			if route.stream {
				duration := identity.expiresAt.Sub(g.traffic.now())
				if duration <= 0 {
					writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
					return
				}
				ctx, cancel := context.WithTimeout(r.Context(), duration)
				stop := context.AfterFunc(g.streamContext, cancel)
				defer func() { stop(); cancel() }()
				r = r.WithContext(ctx)
			}
		}
		if r.Body != nil && r.Body != http.NoBody {
			// Keep the slot until the proxy releases the buffered request.
			select {
			case g.bodySlots <- struct{}{}:
				defer func() { <-g.bodySlots }()
			default:
				writeUnavailable(w, r, "UPSTREAM_BUSY", 1)
				return
			}
			if !g.prepareBody(w, r) {
				return
			}
		}
		if route.service == Order && route.method == http.MethodGet &&
			(route.path == "/orders" || route.path == "/orders/{id}/history") &&
			r.ContentLength == 0 && g.tryOrderQuery(w, r) {
			return
		}
		release, admitted := g.traffic.reserve(w, r, route)
		if !admitted {
			return
		}
		defer release()
		gate := g.traffic.upstreams[route.service]
		breaker := gate.circuit
		if route.stream {
			breaker = gate.streamCircuit
		}
		permit, allowed := breaker.admit(g.traffic.now())
		if !allowed {
			writeUnavailable(w, r, "CIRCUIT_OPEN", breaker.retryAfter(g.traffic.now()))
			return
		}
		attempt := &proxyAttempt{gate: gate, breaker: breaker, permit: permit, stream: route.stream, now: g.traffic.now}
		defer attempt.finish(neutral)
		if r.Method == http.MethodGet && !route.stream && (r.Body == nil || r.Body == http.NoBody) {
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			r = r.WithContext(attempt.limitReadAttempts(ctx, cancel))
		}
		r = r.WithContext(context.WithValue(r.Context(), attemptKey{}, attempt))
		proxy := g.proxies[route.service]
		if route.stream {
			proxy = g.streamProxies[route.service]
			w = &streamWriter{ResponseWriter: w, ctx: r.Context(), timeout: g.traffic.config.StreamWriteTimeout}
		}
		proxy.ServeHTTP(w, r)
	}
}

func headerSize(r *http.Request) int {
	size := len(r.Method) + len(r.URL.RequestURI()) + len(r.Host) + 16
	for name, values := range r.Header {
		for _, value := range values {
			size += len(name) + len(value) + 4
		}
	}
	return size
}

func (g *Gateway) prepareBody(w http.ResponseWriter, r *http.Request) bool {
	if r.ContentLength > g.maxBodyBytes {
		writeError(w, r, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE")
		return false
	}
	if deadline, ok := r.Context().Deadline(); ok {
		controller := http.NewResponseController(w)
		if err := controller.SetReadDeadline(deadline); err == nil {
			defer controller.SetReadDeadline(time.Time{})
		}
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, g.maxBodyBytes+1))
	_ = r.Body.Close()
	if err != nil {
		if errors.Is(r.Context().Err(), context.DeadlineExceeded) || isTimeout(err) {
			writeError(w, r, http.StatusGatewayTimeout, "REQUEST_TIMEOUT")
		} else {
			writeError(w, r, http.StatusBadRequest, "INVALID_BODY")
		}
		return false
	}
	if int64(len(raw)) > g.maxBodyBytes {
		writeError(w, r, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE")
		return false
	}
	if len(raw) == 0 {
		r.Body = http.NoBody
	} else {
		r.Body = io.NopCloser(bytes.NewReader(raw))
	}
	r.ContentLength = int64(len(raw))
	r.GetBody = nil
	r.TransferEncoding = nil
	return true
}

func stripIdentity(headers http.Header) {
	for name := range headers {
		key := strings.ToLower(name)
		if key == "authorization" || key == "forwarded" || key == "remote-user" || key == "x-role" || key == "x-real-ip" ||
			strings.HasPrefix(key, "x-user-") || strings.HasPrefix(key, "x-authenticated-") ||
			strings.HasPrefix(key, "x-identity-") || strings.HasPrefix(key, "x-forwarded-") ||
			strings.HasPrefix(key, "x-internal-") || strings.HasPrefix(key, "x-service-") ||
			strings.HasPrefix(key, "x-remote-") {
			headers.Del(name)
		}
	}
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": code, "requestId": info(r).id}}); err != nil {
		slog.Warn("gateway response write failed", "requestId", info(r).id)
	}
}
