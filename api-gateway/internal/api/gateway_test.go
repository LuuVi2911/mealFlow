package api_test

import (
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

func TestGatewayPolicy(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	tokens, err := fixtures.New(now)
	if err != nil {
		t.Fatal(err)
	}
	ownerToken, err := tokens.Issue(tokens.Subject, auth.RestaurantOwner)
	if err != nil {
		t.Fatal(err)
	}
	driverToken, err := tokens.Issue(tokens.Subject, auth.Driver)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(tokens.PublicKey, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	captured := make(chan *http.Request, 32)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		captured <- r.Clone(r.Context())
		w.WriteHeader(http.StatusAccepted)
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
	for _, tc := range []struct {
		name, method, path, token string
		want                      int
	}{
		{"missing token", "GET", "/owner/restaurants", "", 401},
		{"wrong role", "GET", "/owner/restaurants", tokens.Valid, 403},
		{"owner", "GET", "/owner/restaurants", ownerToken, 202},
		{"customer", "POST", "/orders/ord-1/checkout", tokens.Valid, 202},
		{"own availability", "GET", "/driver/availability", driverToken, 202},
		{"customer availability denied", "GET", "/driver/availability", tokens.Valid, 403},
		{"driver", "POST", "/driver/offers/offer-1/accept", driverToken, 202},
		{"recipient", "GET", "/notifications/stream", driverToken, 202},
		{"public login", "POST", "/auth/login", "", 202},
		{"public registration", "POST", "/auth/register", "", 202},
		{"public search", "GET", "/search?query=soup", "", 202},
		{"expired token", "GET", "/orders", tokens.Expired, 401},
		{"wrong audience", "GET", "/orders", tokens.WrongAudience, 401},
		{"wrong issuer", "GET", "/orders", tokens.WrongIssuer, 401},
		{"internal delivery quote", "POST", "/internal/delivery/quote", ownerToken, 404},
		{"internal restaurant quote", "POST", "/internal/restaurants/r1/quote", tokens.Valid, 404},
		{"archive", "GET", "/archive", ownerToken, 404},
		{"unlisted kitchen action", "POST", "/owner/restaurants/r1/orders/o1/force", ownerToken, 404},
		{"unlisted method", "DELETE", "/orders/ord-1", tokens.Valid, 405},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := calls.Load()
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(""))
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			req.Header.Set("X-User-ID", "forged")
			req.Header.Set("X-User-Role", "DRIVER")
			req.Header.Set("X-Authenticated-User", "forged")
			req.Header.Set("X-Forwarded-User", "forged")
			req.Header.Set("X-Internal-Token", "forged")
			response := httptest.NewRecorder()
			gateway.ServeHTTP(response, req)
			if response.Code != tc.want {
				t.Fatalf("status %d want %d", response.Code, tc.want)
			}
			if tc.want != 202 {
				if calls.Load() != before {
					t.Fatal("denied request was forwarded")
				}
				return
			}
			select {
			case got := <-captured:
				if got.URL.RequestURI() != req.URL.RequestURI() || got.Method != tc.method {
					t.Fatal("method or path drift")
				}
				if got.Header.Get("Authorization") != "" && got.Header.Get("Authorization") != "Bearer "+tc.token {
					t.Fatal("unexpected authorization")
				}
				if tc.token != "" && got.Header.Get("Authorization") != "Bearer "+tc.token {
					t.Fatal("verified token was not forwarded")
				}
				if got.Header.Get("X-Request-ID") == "" || got.Header.Get("X-Request-ID") != response.Header().Get("X-Request-ID") {
					t.Fatal("missing or changed request ID")
				}
				for _, name := range []string{"X-User-ID", "X-User-Role", "X-Authenticated-User", "X-Forwarded-User", "X-Internal-Token"} {
					if got.Header.Get(name) != "" {
						t.Fatalf("forwarded untrusted %s", name)
					}
				}
			default:
				t.Fatal("no upstream request")
			}
			if calls.Load() != before+1 {
				t.Fatal("unexpected upstream count")
			}
		})
	}
}
func allUpstreams(target *url.URL) map[api.Service]*url.URL {
	return map[api.Service]*url.URL{api.User: target, api.Order: target, api.Restaurant: target, api.Delivery: target, api.Notification: target, api.Search: target}
}
