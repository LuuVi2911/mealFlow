package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/elastic/go-elasticsearch/v8/esapi"
)

type Query struct {
	Text         string
	RestaurantID string
	CategoryID   string
	PickupZone   string
	MinPrice     *int64
	MaxPrice     *int64
	Limit        int
	After        []json.RawMessage
}

type Page struct {
	Items      []domain.SearchDocument `json:"items"`
	NextCursor string                  `json:"nextCursor,omitempty"`
}

type Result struct {
	Items []domain.SearchDocument
	After []json.RawMessage
}

func (c *Client) Search(ctx context.Context, q Query) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	page, err := c.searchIn(ctx, Alias, q, "")
	if !errors.Is(err, errAliasMissing) {
		return page, err
	}
	// Bootstrap or recover a missing alias once, within the original deadline.
	if err := c.EnsureIndex(ctx); err != nil {
		return Result{}, err
	}
	return c.searchIn(ctx, Alias, q, "")
}

func (c *Client) searchIn(ctx context.Context, index string, q Query, foodID string) (Result, error) {
	filters := []any{map[string]any{"term": map[string]any{"archived": false}}}
	if foodID != "" {
		filters = append(filters, map[string]any{"term": map[string]any{"foodId": foodID}})
	}
	for _, f := range []struct{ field, value string }{{"restaurantId", q.RestaurantID}, {"categoryId", q.CategoryID}, {"pickupZone", q.PickupZone}} {
		if f.value != "" {
			filters = append(filters, map[string]any{"term": map[string]any{f.field: f.value}})
		}
	}
	price := map[string]any{}
	if q.MinPrice != nil {
		price["gte"] = *q.MinPrice
	}
	if q.MaxPrice != nil {
		price["lte"] = *q.MaxPrice
	}
	if len(price) > 0 {
		filters = append(filters, map[string]any{"range": map[string]any{"unitPriceMinor": price}})
	}
	query := map[string]any{"filter": filters}
	if q.Text != "" {
		query["should"] = []any{
			map[string]any{"term": map[string]any{"name.exact": map[string]any{"value": q.Text, "boost": 20, "case_insensitive": true}}},
			map[string]any{"multi_match": map[string]any{"query": q.Text, "fields": []string{"name^4", "description", "restaurantName", "restaurantDescription"}, "operator": "and"}},
			map[string]any{"multi_match": map[string]any{"query": q.Text, "fields": []string{"name^2", "description", "restaurantName"}, "fuzziness": "AUTO", "operator": "and"}},
		}
		query["minimum_should_match"] = 1
	}
	sort := []any{map[string]string{"popularity": "desc"}, map[string]string{"foodId": "asc"}}
	if q.Text != "" {
		sort = append([]any{map[string]string{"_score": "desc"}}, sort...)
	}
	body := map[string]any{"query": map[string]any{"bool": query}, "sort": sort, "size": q.Limit + 1, "track_total_hits": false}
	if len(q.After) > 0 {
		body["search_after"] = q.After
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return Result{}, err
	}
	request := esapi.SearchRequest{Index: []string{index}, Body: bytes.NewReader(encoded)}
	status, raw, err := readResponse(request.Do(ctx, c.transport))
	if err != nil {
		return Result{}, err
	}
	if status == 404 && index == Alias {
		return Result{}, errAliasMissing
	}
	if status != 200 {
		return Result{}, fmt.Errorf("search index status %d", status)
	}
	var result struct {
		TimedOut bool `json:"timed_out"`
		Shards   struct {
			Failed int `json:"failed"`
		} `json:"_shards"`
		Hits struct {
			Hits []struct {
				Source domain.SearchDocument `json:"_source"`
				Sort   []json.RawMessage     `json:"sort"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return Result{}, err
	}
	if result.TimedOut || result.Shards.Failed > 0 {
		return Result{}, fmt.Errorf("incomplete search result")
	}
	page := Result{Items: make([]domain.SearchDocument, 0, q.Limit)}
	for i, hit := range result.Hits.Hits {
		if i == q.Limit {
			page.After = result.Hits.Hits[i-1].Sort
			break
		}
		page.Items = append(page.Items, hit.Source)
	}
	return page, nil
}
