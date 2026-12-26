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

func TestSearchLiveAlias(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		status, searches, lookups int
	}{
		{"healthy", 200, 1, 0},
		{"missing alias", 404, 2, 1},
		{"outage", 503, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var searches, lookups int
			transport, err := elastictransport.New(elastictransport.Config{
				URLs:         []*url.URL{{Scheme: "http", Host: "fixture.invalid"}},
				DisableRetry: true,
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					switch r.URL.Path {
					case "/_alias/" + Alias:
						lookups++
						return response(r, 200, `{"replacement":{"aliases":{"mealflow-foods":{}}}}`), nil
					case "/" + Alias + "/_search":
						searches++
						if searches == 1 && tc.status != 200 {
							return response(r, tc.status, `{"error":{}}`), nil
						}
						return response(r, 200, `{"hits":{"hits":[]}}`), nil
					default:
						t.Fatalf("unexpected request %s", r.URL.Path)
						return nil, nil
					}
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = (&Client{transport: transport}).Search(t.Context(), Query{Limit: 10})
			if (err != nil) != (tc.status == 503) || searches != tc.searches || lookups != tc.lookups {
				t.Fatalf("searches=%d lookups=%d err=%v", searches, lookups, err)
			}
		})
	}
}

func TestBulkRebuildWrites(t *testing.T) {
	target := rebuildPrefix + uuid.NewString()
	docs := []domain.SearchDocument{{FoodID: uuid.New(), DocumentVersion: 2}, {FoodID: uuid.New(), DocumentVersion: 9, Archived: true}}
	for _, tc := range []struct {
		name, body string
		ok         bool
	}{
		{"complete", `{"items":[{"index":{"status":201}},{"index":{"status":200}}]}`, true},
		{"failed item", `{"errors":true,"items":[{"index":{"status":201}},{"index":{"status":429}}]}`, false},
		{"missing item", `{"items":[{"index":{"status":201}}]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			transport, err := elastictransport.New(elastictransport.Config{
				URLs:         []*url.URL{{Scheme: "http", Host: "fixture.invalid"}},
				DisableRetry: true,
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					calls++
					if r.URL.Path != "/"+target+"/_bulk" || r.URL.Query().Get("refresh") != "true" {
						t.Fatalf("unexpected bulk target %s", r.URL)
					}
					decoder := json.NewDecoder(r.Body)
					for _, want := range docs {
						var action struct {
							Index struct {
								ID      string `json:"_id"`
								Version int64  `json:"version"`
								Type    string `json:"version_type"`
							} `json:"index"`
						}
						var got domain.SearchDocument
						if err := decoder.Decode(&action); err != nil {
							t.Fatal(err)
						}
						if err := decoder.Decode(&got); err != nil || got != want || action.Index.ID != want.FoodID.String() || action.Index.Version != want.DocumentVersion || action.Index.Type != "external" {
							t.Fatalf("incorrect bulk document: %v", err)
						}
					}
					return response(r, 200, tc.body), nil
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			err = (&Client{transport: transport}).IndexBatch(t.Context(), target, docs)
			if (err == nil) != tc.ok || calls != 1 {
				t.Fatalf("bulk result %v after %d requests", err, calls)
			}
		})
	}
}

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
