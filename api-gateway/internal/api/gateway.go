package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type Config struct {
	Verifier  *auth.Verifier
	Upstreams map[Service]*url.URL
}
type Gateway struct {
	verifier *auth.Verifier
	router   http.Handler
	proxies  map[Service]*httputil.ReverseProxy
}
type requestKey struct{}
type requestInfo struct {
	id, correlationID, subject, role, token string
	expiresAt                               time.Time
}

func info(r *http.Request) requestInfo { return r.Context().Value(requestKey{}).(requestInfo) }

func NewGateway(config Config) (*Gateway, error) {
	if config.Verifier == nil {
		return nil, errors.New("JWT public verifier is required")
	}
	g := &Gateway{verifier: config.Verifier, proxies: make(map[Service]*httputil.ReverseProxy)}
	for _, service := range Services() {
		target := config.Upstreams[service]
		if target == nil || (target.Scheme != "http" && target.Scheme != "https") || target.Hostname() == "" || target.User != nil ||
			(target.Path != "" && target.Path != "/") || target.RawQuery != "" || target.Fragment != "" || target.Opaque != "" {
			return nil, fmt.Errorf("invalid fixed upstream for %s", service)
		}
		copyURL := *target
		g.proxies[service] = newProxy(&copyURL)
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

func (g *Gateway) requestBoundary(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := uuid.NewString()
		correlationID := safeID(r.Header.Get("X-Correlation-ID"))
		if correlationID == "" {
			correlationID = id
		}
		w.Header().Set("X-Request-ID", id)
		r = r.WithContext(context.WithValue(r.Context(), requestKey{}, requestInfo{id: id, correlationID: correlationID}))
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
		if len(route.roles) > 0 {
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
		}
		g.proxies[route.service].ServeHTTP(w, r)
	}
}

func newProxy(target *url.URL) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(request *httputil.ProxyRequest) {
			request.SetURL(target)
			stripIdentity(request.Out.Header)
			request.SetXForwarded()
			identity := info(request.In)
			request.Out.Header.Set("X-Request-ID", identity.id)
			request.Out.Header.Set("X-Correlation-ID", identity.correlationID)
			if identity.token != "" {
				request.Out.Header.Set("Authorization", "Bearer "+identity.token)
			}
		},
		ModifyResponse: func(response *http.Response) error {
			response.Header.Del("X-Request-ID")
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, _ error) {
			slog.Warn("gateway upstream failure", "requestId", info(r).id)
			writeError(w, r, http.StatusBadGateway, "UPSTREAM_ERROR")
		},
	}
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
