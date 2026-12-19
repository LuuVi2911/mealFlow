package api

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/LuuVi2911/mealFlow/search-service/internal/elasticsearch"
	"github.com/google/uuid"
)

type Search struct{ client *elasticsearch.Client }

func NewSearch(client *elasticsearch.Client) *Search { return &Search{client: client} }

type cursor struct {
	Query [32]byte          `json:"query"`
	Sort  []json.RawMessage `json:"sort"`
}

func parse(values url.Values) (elasticsearch.Query, [32]byte, error) {
	text := values.Get("q")
	if text == "" {
		text = values.Get("query")
	}
	q := elasticsearch.Query{Text: strings.TrimSpace(text), RestaurantID: values.Get("restaurantId"), CategoryID: values.Get("categoryId"), PickupZone: strings.TrimSpace(values.Get("pickupZone")), Limit: 20}
	invalid := errors.New("invalid search parameters")
	if utf8.RuneCountInString(q.Text) > 128 || len(q.PickupZone) > 64 {
		return q, [32]byte{}, invalid
	}
	for _, id := range []*string{&q.RestaurantID, &q.CategoryID} {
		if *id != "" {
			parsed, err := uuid.Parse(*id)
			if err != nil || parsed == uuid.Nil {
				return q, [32]byte{}, invalid
			}
			*id = parsed.String()
		}
	}
	for _, p := range []struct {
		name   string
		target **int64
	}{{"minPriceMinor", &q.MinPrice}, {"maxPriceMinor", &q.MaxPrice}} {
		if raw := values.Get(p.name); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n < 0 {
				return q, [32]byte{}, invalid
			}
			*p.target = &n
		}
	}
	if q.MinPrice != nil && q.MaxPrice != nil && *q.MinPrice > *q.MaxPrice {
		return q, [32]byte{}, invalid
	}
	if raw := values.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 100 {
			return q, [32]byte{}, invalid
		}
		q.Limit = n
	}
	encoded, err := json.Marshal(q)
	if err != nil {
		return q, [32]byte{}, err
	}
	hash := sha256.Sum256(encoded)
	if raw := values.Get("cursor"); raw != "" {
		if len(raw) > 1024 {
			return q, hash, invalid
		}
		bytes, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil {
			return q, hash, invalid
		}
		var c cursor
		if json.Unmarshal(bytes, &c) != nil || c.Query != hash || !validSort(c.Sort, q.Text != "") {
			return q, hash, invalid
		}
		q.After = c.Sort
	}
	return q, hash, nil
}

func validSort(sort []json.RawMessage, scored bool) bool {
	expected := 2
	if scored {
		expected++
	}
	if len(sort) != expected {
		return false
	}
	if scored {
		score, err := strconv.ParseFloat(string(sort[0]), 64)
		if err != nil || score < 0 {
			return false
		}
	}
	popularity, err := strconv.ParseInt(string(sort[expected-2]), 10, 64)
	if err != nil || popularity < 0 {
		return false
	}
	var id uuid.UUID
	return json.Unmarshal(sort[expected-1], &id) == nil && id != uuid.Nil
}

func (s *Search) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q, hash, err := parse(r.URL.Query())
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_SEARCH_PARAMETERS")
		return
	}
	result, err := s.client.Search(r.Context(), q)
	if err != nil {
		writeError(w, r, http.StatusServiceUnavailable, "SEARCH_UNAVAILABLE")
		return
	}
	page := elasticsearch.Page{Items: result.Items}
	if len(result.After) > 0 {
		raw, err := json.Marshal(cursor{Query: hash, Sort: result.After})
		if err != nil {
			writeError(w, r, http.StatusServiceUnavailable, "SEARCH_UNAVAILABLE")
			return
		}
		page.NextCursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	raw, err := json.Marshal(page)
	if err != nil {
		writeError(w, r, http.StatusServiceUnavailable, "SEARCH_UNAVAILABLE")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(raw); err != nil {
		return
	}
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code string) {
	requestID := r.Header.Get("X-Request-ID")
	if len(requestID) == 0 || len(requestID) > 128 || strings.ContainsFunc(requestID, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == ':')
	}) {
		requestID = uuid.NewString()
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Request-ID", requestID)
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": code, "requestId": requestID}}); err != nil {
		slog.Warn("write search error response failed", "status", status)
	}
}
