package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/elastic/elastic-transport-go/v8/elastictransport"
	"github.com/elastic/go-elasticsearch/v8/esapi"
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

var errAliasMissing = errors.New("search alias missing")

func (c *Client) AliasTarget(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	alias := esapi.IndicesGetAliasRequest{Name: []string{Alias}}
	status, raw, err := readResponse(alias.Do(ctx, c.transport))
	if err != nil {
		return "", err
	}
	if status == http.StatusNotFound {
		return "", errAliasMissing
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("search alias lookup status %d", status)
	}
	var indexes map[string]json.RawMessage
	if err := json.Unmarshal(raw, &indexes); err != nil {
		return "", err
	}
	if len(indexes) != 1 {
		return "", errors.New("search alias must reference one index")
	}
	for name := range indexes {
		return name, nil
	}
	return "", errAliasMissing
}

func (c *Client) EnsureIndex(ctx context.Context) error {
	_, err := c.AliasTarget(ctx)
	if err == nil {
		return nil
	}
	if !errors.Is(err, errAliasMissing) {
		return err
	}
	err = c.createIndex(ctx, InitialIndex, true)
	if err == nil {
		return nil
	}
	// Another replica may have created and initialized the alias concurrently.
	if _, lookupErr := c.AliasTarget(ctx); lookupErr == nil {
		return nil
	}
	return err
}

func (c *Client) createIndex(ctx context.Context, index string, withAlias bool) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	settings := map[string]any{
		"settings": map[string]any{"number_of_shards": 1, "number_of_replicas": 0},
		"mappings": mapping(),
	}
	if withAlias {
		settings["aliases"] = map[string]any{Alias: map[string]any{}}
	}
	body, err := json.Marshal(settings)
	if err != nil {
		return err
	}
	create := esapi.IndicesCreateRequest{Index: index, Body: bytes.NewReader(body)}
	status, _, err := readResponse(create.Do(ctx, c.transport))
	if err != nil {
		return err
	}
	if status == 200 || status == 201 {
		return nil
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
	return c.writeDocument(ctx, Alias, doc, true)
}

func (c *Client) writeDocument(ctx context.Context, index string, doc domain.SearchDocument, requireAlias bool) error {
	body, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	version := int(doc.DocumentVersion)
	if int64(version) != doc.DocumentVersion || version < 1 {
		return errors.New("invalid document version")
	}
	request := esapi.IndexRequest{Index: index, DocumentID: doc.FoodID.String(), Version: &version, VersionType: "external", RequireAlias: &requireAlias, Refresh: "true", Body: bytes.NewReader(body)}
	status, raw, err := readResponse(request.Do(ctx, c.transport))
	if err != nil {
		return err
	}
	if status == 200 || status == 201 || status == 409 && errorType(raw) == "version_conflict_engine_exception" {
		return nil
	}
	return fmt.Errorf("index document status %d", status)
}
