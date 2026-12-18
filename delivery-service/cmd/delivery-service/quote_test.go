package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testOrderToken = "synthetic-order-service-token"

func TestOfflineRouteQuote(t *testing.T) {
	handler, err := newHandler("", testOrderToken)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("embedded fixture is ready", func(t *testing.T) {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if response.Code != http.StatusNoContent {
			t.Fatalf("readiness status = %d, want 204", response.Code)
		}
	})
	for _, tc := range []struct {
		name             string
		pickup           string
		destination      string
		status           int
		code             string
		fee              int64
		estimatedMinutes int
		destinationZone  string
	}{
		{name: "same zone", pickup: "REST_01", destination: "HOME_01", status: 200, fee: 250, estimatedMinutes: 8, destinationZone: "A"},
		{name: "adjacent zone", pickup: "REST_01", destination: "HOME_02", status: 200, fee: 450, estimatedMinutes: 15, destinationZone: "B"},
		{name: "outside coverage", pickup: "REST_01", destination: "HOME_03", status: 422, code: "OUTSIDE_DELIVERY_ZONE"},
		{name: "unknown destination", pickup: "REST_01", destination: "HOME_99", status: 422, code: "INVALID_LOCATION"},
		{name: "unknown pickup", pickup: "REST_99", destination: "HOME_01", status: 422, code: "INVALID_LOCATION"},
		{name: "wrong pickup kind", pickup: "HOME_02", destination: "HOME_01", status: 422, code: "INVALID_LOCATION"},
		{name: "wrong destination kind", pickup: "REST_01", destination: "REST_01", status: 422, code: "INVALID_LOCATION"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := makeQuoteRequest(t, tc.pickup, tc.destination)
			request.Header.Set("Authorization", "Bearer "+testOrderToken)
			response := httptest.NewRecorder()
			// Direct handler invocation uses no sockets or external network access.
			handler.ServeHTTP(response, request)
			if response.Code != tc.status {
				t.Fatalf("status = %d, want %d: %s", response.Code, tc.status, response.Body)
			}
			if tc.status != http.StatusOK {
				assertQuoteError(t, response, tc.code)
				return
			}
			assertQuote(t, response, tc.fee, tc.estimatedMinutes, 1, tc.destinationZone)
		})
	}

	t.Run("unauthenticated or forged caller is denied", func(t *testing.T) {
		for _, authorization := range []string{"", "Bearer incorrect-token", "Bearer user-jwt", "Basic " + testOrderToken} {
			request := makeQuoteRequest(t, "REST_01", "HOME_01")
			request.Header.Set("Authorization", authorization)
			request.Header.Set("X-User-Role", "ORDER")
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != http.StatusUnauthorized {
				t.Fatalf("unauthorized status = %d, want 401", response.Code)
			}
			assertQuoteError(t, response, "UNAUTHENTICATED")
		}

		request := makeQuoteRequest(t, "REST_01", "HOME_01")
		request.Header.Set("Authorization", "Bearer "+testOrderToken)
		request.Header.Add("Authorization", "Bearer incorrect-token")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusUnauthorized {
			t.Fatalf("ambiguous credentials status = %d, want 401", response.Code)
		}
		assertQuoteError(t, response, "UNAUTHENTICATED")
	})

	t.Run("reject malformed or client-owned route terms", func(t *testing.T) {
		for _, body := range []string{
			`{"pickupId":"REST_01"}`,
			`{"pickupId":"REST_01","destinationId":""}`,
			`{"pickupId":"REST_01","destinationId":"HOME_01","feeMinor":0}`,
			`{"pickupId":"REST_01","destinationId":"HOME_01","pickupZone":"B"}`,
			`{"pickupId":"REST_01","destinationId":"HOME_01"}{}`,
			`{`,
		} {
			request := httptest.NewRequest(http.MethodPost, "/internal/delivery/quote", strings.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer "+testOrderToken)
			request.Header.Set("X-Request-ID", "req-42")
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("malformed status = %d, want 400 for %s", response.Code, body)
			}
			assertQuoteError(t, response, "INVALID_REQUEST")
		}
	})

	t.Run("directed fixture override preserves version and fee", func(t *testing.T) {
		fixture := `{
            "routeVersion": 2,
            "currency": "EUR",
            "locations": [
                {"id":"REST_01","zone":"A","kind":"PICKUP"},
                {"id":"REST_B","zone":"B","kind":"PICKUP"},
                {"id":"HOME_01","zone":"A","kind":"DESTINATION"},
                {"id":"HOME_02","zone":"B","kind":"DESTINATION"}
            ],
            "routes": [
                {"fromZone":"A","toZone":"B","distanceMeters":3000,"feeMinor":500,"estimatedMinutes":16}
            ]
        }`
		updatedHandler, err := newHandler(writeFixture(t, fixture), testOrderToken)
		if err != nil {
			t.Fatal(err)
		}
		request := makeQuoteRequest(t, "REST_01", "HOME_02")
		request.Header.Set("Authorization", "Bearer "+testOrderToken)
		response := httptest.NewRecorder()
		updatedHandler.ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("updated quote status = %d: %s", response.Code, response.Body)
		}
		assertQuote(t, response, 500, 16, 2, "B")

		request = makeQuoteRequest(t, "REST_B", "HOME_01")
		request.Header.Set("Authorization", "Bearer "+testOrderToken)
		response = httptest.NewRecorder()
		updatedHandler.ServeHTTP(response, request)
		if response.Code != http.StatusUnprocessableEntity {
			t.Fatalf("reverse route status = %d, want 422", response.Code)
		}
		assertQuoteError(t, response, "OUTSIDE_DELIVERY_ZONE")
	})

	t.Run("invalid or absent configuration cannot become ready", func(t *testing.T) {
		if _, err := newHandler("", ""); err == nil {
			t.Fatal("missing service credentials allowed startup")
		}
		if _, err := newHandler(filepath.Join(t.TempDir(), "missing.json"), testOrderToken); err == nil {
			t.Fatal("missing configured fixture allowed startup")
		}
		for _, fixture := range []string{
			`{`,
			`{}`,
			`{"routeVersion":1,"currency":"EUR","locations":[{"id":"REST_01","zone":"A","kind":"PICKUP"}],"routes":[]}`,
			`{"routeVersion":1,"currency":"EUR","locations":[{"id":"REST_01","zone":"A","kind":"PICKUP"},{"id":"HOME_01","zone":"A","kind":"DESTINATION"}],"routes":[{"fromZone":"A","toZone":"A","distanceMeters":1000,"feeMinor":0,"estimatedMinutes":8}]}`,
		} {
			if _, err := newHandler(writeFixture(t, fixture), testOrderToken); err == nil {
				t.Fatalf("invalid fixture allowed startup: %s", fixture)
			}
		}
	})
}

func makeQuoteRequest(t *testing.T, pickup, destination string) *http.Request {
	t.Helper()
	body, err := json.Marshal(map[string]string{"pickupId": pickup, "destinationId": destination})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/internal/delivery/quote", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Request-ID", "req-42")
	return request
}

func assertQuote(t *testing.T, response *httptest.ResponseRecorder, fee int64, minutes int, version int64, destinationZone string) {
	t.Helper()
	var quote struct {
		FeeMinor         int64  `json:"feeMinor"`
		Currency         string `json:"currency"`
		EstimatedMinutes int    `json:"estimatedMinutes"`
		RouteVersion     int64  `json:"routeVersion"`
		PickupZone       string `json:"pickupZone"`
		DestinationZone  string `json:"destinationZone"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &quote); err != nil {
		t.Fatalf("decode quote: %v", err)
	}
	if quote.FeeMinor != fee || quote.Currency != "EUR" || quote.EstimatedMinutes != minutes ||
		quote.RouteVersion != version || quote.PickupZone != "A" || quote.DestinationZone != destinationZone {
		t.Fatalf("unexpected route quote: %+v", quote)
	}
}

func assertQuoteError(t *testing.T, response *httptest.ResponseRecorder, code string) {
	t.Helper()
	var envelope struct {
		Error struct {
			Code      string `json:"code"`
			RequestID string `json:"requestId"`
		} `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if envelope.Error.Code != code || envelope.Error.RequestID != "req-42" {
		t.Fatalf("unexpected error: %+v, want %s/req-42", envelope.Error, code)
	}
}

func writeFixture(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "route-fixture.json")
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
