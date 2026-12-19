package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
)

const Alias = "mealflow-foods"
const InitialIndex = "mealflow-foods-v1"

type Client struct {
	transport *elastictransport.Client
}

func New(endpoint string) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid search elasticsearch endpoint")
	}
	transport, err := elastictransport.New(elastictransport.Config{URLs: []*url.URL{u}, DisableRetry: true})
	if err != nil {
		return nil, fmt.Errorf("configure elasticsearch transport: %w", err)
	}
	return &Client{transport: transport}, nil
}

func readResponse(res *esapi.Response, err error) (int, []byte, error) {
	if err != nil {
		return 0, nil, fmt.Errorf("elasticsearch request: %w", err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 8<<20))
	if err != nil {
		return 0, nil, fmt.Errorf("read elasticsearch response: %w", err)
	}
	return res.StatusCode, raw, nil
}
func mapping() map[string]any {
	properties := map[string]any{}
	for _, name := range []string{"foodId", "restaurantId", "categoryId", "pickupId", "pickupZone", "currency"} {
		properties[name] = map[string]any{"type": "keyword"}
	}
	for _, name := range []string{"description", "restaurantName", "restaurantDescription"} {
		properties[name] = map[string]any{"type": "text"}
	}
	properties["name"] = map[string]any{"type": "text", "fields": map[string]any{"exact": map[string]any{"type": "keyword", "normalizer": "lowercase"}}}
	for _, name := range []string{"unitPriceMinor", "popularity", "sourceVersion", "restaurantVersion", "documentVersion"} {
		properties[name] = map[string]any{"type": "long"}
	}
	for _, name := range []string{"archived", "available"} {
		properties[name] = map[string]any{"type": "boolean"}
	}
	return map[string]any{"dynamic": "strict", "properties": properties}
}

func (c *Client) EnsureIndex(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	alias := esapi.IndicesGetAliasRequest{Name: []string{Alias}}
	status, raw, err := readResponse(alias.Do(ctx, c.transport))
	if err != nil {
		return err
	}
	if status == http.StatusOK {
		var indexes map[string]json.RawMessage
		if err := json.Unmarshal(raw, &indexes); err != nil {
			return err
		}
		if len(indexes) != 1 {
			return errors.New("search alias must reference one index")
		}
		return nil
	}
	if status != http.StatusNotFound {
		return fmt.Errorf("search alias lookup status %d", status)
	}
	body, err := json.Marshal(map[string]any{"settings": map[string]any{"number_of_shards": 1, "number_of_replicas": 0}, "mappings": mapping(), "aliases": map[string]any{Alias: map[string]any{}}})
	if err != nil {
		return err
	}
	create := esapi.IndicesCreateRequest{Index: InitialIndex, Body: bytes.NewReader(body)}
	status, raw, err = readResponse(create.Do(ctx, c.transport))
	if err != nil {
		return err
	}
	if status == 200 || status == 201 {
		return nil
	}
	if errorType(raw) == "resource_already_exists_exception" {
		status, _, err = readResponse(alias.Do(ctx, c.transport))
		if err == nil && status == 200 {
			return nil
		}
	}
	return fmt.Errorf("create search index status %d", status)
}
func errorType(raw []byte) string {
	var failure struct {
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &failure) != nil {
		return ""
	}
	return failure.Error.Type
}

func (c *Client) Index(ctx context.Context, doc domain.SearchDocument) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	if err := c.EnsureIndex(ctx); err != nil {
		return err
	}
	body, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	version := int(doc.DocumentVersion)
	if int64(version) != doc.DocumentVersion || version < 1 {
		return errors.New("invalid document version")
	}
	requireAlias := true
	request := esapi.IndexRequest{Index: Alias, DocumentID: doc.FoodID.String(), Version: &version, VersionType: "external", RequireAlias: &requireAlias, Refresh: "true", Body: bytes.NewReader(body)}
	status, raw, err := readResponse(request.Do(ctx, c.transport))
	if err != nil {
		return err
	}
	if status == 200 || status == 201 || status == 409 && errorType(raw) == "version_conflict_engine_exception" {
		return nil
	}
	return fmt.Errorf("index document status %d", status)
}
