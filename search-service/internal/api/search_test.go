package api

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestSearchParameters(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, query string }{
		{"negative price", "minPriceMinor=-1"},
		{"reversed range", "minPriceMinor=10&maxPriceMinor=5"},
		{"invalid restaurant", "restaurantId=invalid"},
		{"invalid category", "categoryId=00000000-0000-0000-0000-000000000000"},
		{"invalid limit", "limit=101"},
		{"invalid cursor", "cursor=not-a-cursor"},
		{"long text", "q=" + strings.Repeat("a", 129)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequest(http.MethodGet, "/search?"+tc.query, nil)
			req.Header.Set("X-Request-ID", "fixture")
			res := httptest.NewRecorder()
			// Invalid input is rejected before the adapter is invoked.
			NewSearch(nil).ServeHTTP(res, req)
			if res.Code != 400 || !strings.Contains(res.Body.String(), `"code":"INVALID_SEARCH_PARAMETERS"`) || !strings.Contains(res.Body.String(), `"requestId":"fixture"`) {
				t.Fatalf("invalid search response %d %s", res.Code, res.Body)
			}
		})
	}
}

func TestSearchCursor(t *testing.T) {
	t.Parallel()
	id := uuid.NewString()
	query := url.Values{"q": {"Soup"}, "limit": {"1"}, "restaurantId": {id}, "minPriceMinor": {"0"}}
	_, hash, err := parse(query)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(cursor{Query: hash, Sort: []json.RawMessage{json.RawMessage("1.5"), json.RawMessage("0"), json.RawMessage(`"` + id + `"`)}})
	if err != nil {
		t.Fatal(err)
	}
	query.Set("cursor", base64.RawURLEncoding.EncodeToString(raw))
	parsed, _, err := parse(query)
	if err != nil || len(parsed.After) != 3 {
		t.Fatalf("valid cursor %+v: %v", parsed, err)
	}
	query.Set("q", "Pasta")
	if _, _, err := parse(query); err == nil {
		t.Fatal("cursor from different query accepted")
	}
}
