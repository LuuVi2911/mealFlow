package elasticsearch

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	"github.com/google/uuid"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestExternalVersionWrite(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		status   int
		response string
		success  bool
	}{
		{name: "created", status: 201, response: `{"result":"created"}`, success: true},
		{name: "superseded", status: 409, response: `{"error":{"type":"version_conflict_engine_exception"}}`, success: true},
		{name: "unrelated conflict", status: 409, response: `{"error":{"type":"other_exception"}}`},
		{name: "outage", status: 503, response: `{"error":{"type":"unavailable_shards_exception"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			food := uuid.New()
			transport, err := elastictransport.New(elastictransport.Config{
				URLs:         []*url.URL{{Scheme: "http", Host: "fixture.invalid"}},
				DisableRetry: true,
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if r.URL.Path == "/_alias/"+Alias {
						return response(r, 200, `{"mealflow-foods-v1":{"aliases":{"mealflow-foods":{}}}}`), nil
					}
					if r.Method != http.MethodPut || r.URL.Path != "/"+Alias+"/_doc/"+food.String() {
						t.Errorf("unexpected index request %s %s", r.Method, r.URL.Path)
					}
					q := r.URL.Query()
					if q.Get("version") != "5" || q.Get("version_type") != "external" || q.Get("require_alias") != "true" {
						t.Errorf("unexpected indexing parameters %s", q.Encode())
					}
					var doc domain.SearchDocument
					if err := json.NewDecoder(r.Body).Decode(&doc); err != nil || doc.FoodID != food || doc.DocumentVersion != 5 || !doc.Archived {
						t.Errorf("unexpected immutable document %+v: %v", doc, err)
					}
					return response(r, tc.status, tc.response), nil
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			client := &Client{transport: transport}
			err = client.Index(context.Background(), domain.SearchDocument{FoodID: food, DocumentVersion: 5, Archived: true})
			if (err == nil) != tc.success {
				t.Fatalf("write success %t, want %t: %v", err == nil, tc.success, err)
			}
		})
	}
}

func response(r *http.Request, status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: r}
}
