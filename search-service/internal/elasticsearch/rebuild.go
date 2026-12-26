package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/google/uuid"
)

const rebuildPrefix = "mealflow-foods-rebuild-"

func validRebuildIndex(index string) bool {
	suffix, ok := strings.CutPrefix(index, rebuildPrefix)
	if !ok {
		return false
	}
	id, err := uuid.Parse(suffix)
	return err == nil && id != uuid.Nil && id.String() == suffix
}

func (c *Client) CreateRebuildIndex(ctx context.Context, index string) error {
	if !validRebuildIndex(index) {
		return errors.New("invalid rebuild target")
	}
	return c.createIndex(ctx, index, false)
}

func (c *Client) IndexBatch(ctx context.Context, index string, docs []domain.SearchDocument) error {
	if !validRebuildIndex(index) || len(docs) > 100 {
		return errors.New("invalid rebuild batch")
	}
	if len(docs) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var body bytes.Buffer
	encoder := json.NewEncoder(&body)
	for _, doc := range docs {
		if doc.DocumentVersion < 1 || doc.FoodID == uuid.Nil {
			return errors.New("invalid rebuild document")
		}
		action := map[string]any{"index": map[string]any{
			"_id": doc.FoodID.String(), "version": doc.DocumentVersion, "version_type": "external",
		}}
		if err := encoder.Encode(action); err != nil {
			return err
		}
		if err := encoder.Encode(doc); err != nil {
			return err
		}
	}
	// Refresh the page once so count and search validation see the new versions.
	request := esapi.BulkRequest{Index: index, Body: &body, Refresh: "true"}
	status, raw, err := readResponse(request.Do(ctx, c.transport))
	if err != nil {
		return err
	}
	if status != 200 {
		return fmt.Errorf("rebuild bulk status %d", status)
	}
	var result struct {
		Errors bool `json:"errors"`
		Items  []struct {
			Index struct {
				Status int `json:"status"`
			} `json:"index"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return err
	}
	if result.Errors || len(result.Items) != len(docs) {
		return errors.New("incomplete rebuild bulk write")
	}
	for _, item := range result.Items {
		if item.Index.Status != 200 && item.Index.Status != 201 {
			return fmt.Errorf("rebuild bulk item status %d", item.Index.Status)
		}
	}
	return nil
}

func (c *Client) VerifyDocuments(ctx context.Context, index string, documents []domain.SearchDocument) error {
	if len(documents) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	ids := make([]string, 0, len(documents))
	for _, doc := range documents {
		ids = append(ids, doc.FoodID.String())
	}
	body, err := json.Marshal(map[string]any{"ids": ids})
	if err != nil {
		return err
	}
	request := esapi.MgetRequest{Index: index, Body: bytes.NewReader(body)}
	status, raw, err := readResponse(request.Do(ctx, c.transport))
	if err != nil {
		return err
	}
	if status != 200 {
		return fmt.Errorf("verify rebuild documents status %d", status)
	}
	var result struct {
		Docs []struct {
			Found   bool                  `json:"found"`
			Version int64                 `json:"_version"`
			Source  domain.SearchDocument `json:"_source"`
		} `json:"docs"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return err
	}
	if len(result.Docs) != len(documents) {
		return errors.New("rebuild document count mismatch")
	}
	for i, doc := range result.Docs {
		if !doc.Found || doc.Version != documents[i].DocumentVersion || doc.Source != documents[i] {
			return fmt.Errorf("rebuild document mismatch for food %s", documents[i].FoodID)
		}
	}
	return nil
}

func (c *Client) CountDocuments(ctx context.Context, index string, archivedOnly bool) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	query := map[string]any{"match_all": map[string]any{}}
	if archivedOnly {
		query = map[string]any{"term": map[string]any{"archived": true}}
	}
	body, err := json.Marshal(map[string]any{"query": query})
	if err != nil {
		return 0, err
	}
	request := esapi.CountRequest{Index: []string{index}, Body: bytes.NewReader(body)}
	status, raw, err := readResponse(request.Do(ctx, c.transport))
	if err != nil {
		return 0, err
	}
	if status != 200 {
		return 0, fmt.Errorf("count rebuild documents status %d", status)
	}
	var count struct {
		Count  int64 `json:"count"`
		Shards struct {
			Failed int `json:"failed"`
		} `json:"_shards"`
	}
	if err := json.Unmarshal(raw, &count); err != nil {
		return 0, err
	}
	if count.Shards.Failed > 0 {
		return 0, errors.New("incomplete rebuild count")
	}
	return count.Count, nil
}

func (c *Client) VerifySample(ctx context.Context, index string, doc domain.SearchDocument) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	query := Query{Text: doc.Name, RestaurantID: doc.RestaurantID.String(), Limit: 1}
	result, err := c.searchIn(ctx, index, query, doc.FoodID.String())
	if err != nil {
		return err
	}
	if doc.Archived {
		if len(result.Items) != 0 {
			return errors.New("rebuild returned archived sample")
		}
	} else if len(result.Items) != 1 || result.Items[0] != doc {
		return errors.New("rebuild active query sample mismatch")
	}
	return nil
}

func (c *Client) SwapAlias(ctx context.Context, old, target string) error {
	if old == target || old == "" || !validRebuildIndex(target) {
		return errors.New("invalid alias switch")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	// Both actions share one atomic cluster state update. must_exist guards
	// against a competing or delayed operation moving the previous alias.
	body, err := json.Marshal(map[string]any{"actions": []any{
		map[string]any{"remove": map[string]any{"index": old, "alias": Alias, "must_exist": true}},
		map[string]any{"add": map[string]any{"index": target, "alias": Alias}},
	}})
	if err != nil {
		return err
	}
	request := esapi.IndicesUpdateAliasesRequest{Body: bytes.NewReader(body), MasterTimeout: 5 * time.Second, Timeout: 5 * time.Second}
	status, raw, err := readResponse(request.Do(ctx, c.transport))
	if err != nil {
		return err
	}
	if status != 200 {
		return fmt.Errorf("switch search alias status %d", status)
	}
	var result struct {
		Acknowledged bool `json:"acknowledged"`
		Errors       bool `json:"errors"`
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		return err
	}
	if !result.Acknowledged || result.Errors {
		return errors.New("alias switch not acknowledged")
	}
	return nil
}
