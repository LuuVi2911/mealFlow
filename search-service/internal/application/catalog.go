package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Catalog struct{ store *repository.Store }

func NewCatalog(store *repository.Store) *Catalog { return &Catalog{store: store} }

func (c *Catalog) Consume(ctx context.Context, record domain.BrokerRecord) error {
	if record.Topic == "" || record.Partition < 0 || record.Offset < 0 {
		return errors.New("invalid broker coordinates")
	}
	event, route, err := events.Decode(record.Value)
	if err != nil {
		return c.store.WithTx(ctx, func(q *db.Queries) error { return diagnose(ctx, q, record, "INVALID_EVENT") })
	}
	if route.Topic != record.Topic || event.PartitionKey != string(record.Key) {
		return c.store.WithTx(ctx, func(q *db.Queries) error { return diagnose(ctx, q, record, "INVALID_ROUTE") })
	}
	if route.Consumer != "search-service" || (!domain.CatalogEvent(event.EventType) && event.EventType != "order.delivered") {
		return nil
	}
	fingerprint := sha256.Sum256(record.Value)
	return c.store.WithTransaction(ctx, func(tx pgx.Tx) error {
		q := db.New(tx)
		_, err := q.ClaimReceipt(ctx, db.ClaimReceiptParams{EventID: event.EventID, Fingerprint: fingerprint[:]})
		if errors.Is(err, pgx.ErrNoRows) {
			receipt, err := q.GetReceipt(ctx, event.EventID)
			if err != nil {
				return err
			}
			if !bytes.Equal(receipt.Fingerprint, fingerprint[:]) {
				return diagnose(ctx, q, record, "EVENT_ID_CONFLICT")
			}
			return nil
		}
		if err != nil {
			return err
		}
		result, err := c.attempt(ctx, tx, event)
		if err != nil || result == "APPLIED" || result == "SATISFIED" {
			return err
		}
		return diagnose(ctx, q, record, result)
	})
}

func project(ctx context.Context, q *db.Queries, event events.Envelope) error {
	// Shared transaction lock permits concurrent projection writers but
	// prevents changes during a rebuild's final alias cutover.
	if err := q.LockProjectionWriters(ctx); err != nil {
		return err
	}
	// The shared projection clock serializes commit order across replicas and
	// gives a rebuild a durable watermark. No Elasticsearch I/O occurs here.
	if _, err := q.LockProjectionClock(ctx); err != nil {
		return err
	}
	if event.EventType == "order.delivered" {
		return applyDelivered(ctx, q, event)
	}
	if event.EventType == "restaurant.profile-updated" {
		return applyRestaurant(ctx, q, event)
	}
	return applyFood(ctx, q, event)
}

func canonicalDigest(value any) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(raw)
	return digest[:], nil
}

func applyRestaurant(ctx context.Context, q *db.Queries, event events.Envelope) error {
	var p domain.RestaurantFact
	if err := json.Unmarshal(event.Payload, &p); err != nil || p.RestaurantID == uuid.Nil || p.SourceVersion != event.AggregateVersion {
		return decisionResult("INVALID_RESTAURANT_FACT")
	}
	digest, err := canonicalDigest(p)
	if err != nil {
		return err
	}
	if err := q.EnsureRestaurant(ctx, p.RestaurantID); err != nil {
		return err
	}
	before, err := q.GetRestaurantProjection(ctx, p.RestaurantID)
	if err != nil {
		return err
	}
	if p.SourceVersion < before.SourceVersion {
		return nil
	}
	if p.SourceVersion == before.SourceVersion {
		if !bytes.Equal(before.SourceFingerprint, digest) {
			return decisionResult("RESTAURANT_VERSION_CONFLICT")
		}
		return nil
	}
	watermark, err := q.AdvanceProjectionClock(ctx)
	if err != nil {
		return err
	}
	restaurant, err := q.UpdateRestaurantProjection(ctx, db.UpdateRestaurantProjectionParams{ID: p.RestaurantID, SourceVersion: p.SourceVersion, Name: p.Snapshot.Name, Description: p.Snapshot.Description, PickupID: p.Snapshot.PickupID, Zone: p.Snapshot.Zone, Archived: p.Archived, SourceFingerprint: digest})
	if err != nil {
		return err
	}
	foods, err := q.BumpRestaurantFoods(ctx, db.BumpRestaurantFoodsParams{RestaurantID: restaurant.ID, Watermark: watermark})
	if err != nil {
		return err
	}
	at, err := q.DatabaseClock(ctx)
	if err != nil {
		return err
	}
	for _, food := range foods {
		if err := enqueueDocument(ctx, q, food, restaurant, at.Time); err != nil {
			return err
		}
	}
	return nil
}

func applyFood(ctx context.Context, q *db.Queries, event events.Envelope) error {
	var p domain.FoodFact
	if err := json.Unmarshal(event.Payload, &p); err != nil || !p.Valid() || p.SourceVersion != event.AggregateVersion || p.Archived != (event.EventType == "food-item.archived") {
		return decisionResult("INVALID_FOOD_FACT")
	}
	digest, err := canonicalDigest(p)
	if err != nil {
		return err
	}
	before, err := q.GetFoodProjection(ctx, p.FoodID)
	if err == nil {
		if before.RestaurantID != p.RestaurantID {
			return decisionResult("FOOD_RESTAURANT_MISMATCH")
		}
		if p.SourceVersion < before.SourceVersion {
			return nil
		}
		if p.SourceVersion == before.SourceVersion {
			if !bytes.Equal(before.SourceFingerprint, digest) {
				return decisionResult("FOOD_VERSION_CONFLICT")
			}
			return nil
		}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if err := q.EnsureRestaurant(ctx, p.RestaurantID); err != nil {
		return err
	}
	restaurant, err := q.GetRestaurantProjection(ctx, p.RestaurantID)
	if err != nil {
		return err
	}
	watermark, err := q.AdvanceProjectionClock(ctx)
	if err != nil {
		return err
	}
	popularity, err := q.GetPopularity(ctx, db.GetPopularityParams{FoodID: p.FoodID, RestaurantID: p.RestaurantID})
	if err != nil {
		return err
	}
	food, err := q.UpsertFoodProjection(ctx, db.UpsertFoodProjectionParams{ID: p.FoodID, RestaurantID: p.RestaurantID, SourceVersion: p.SourceVersion, Watermark: watermark, Name: p.Snapshot.Name, Description: p.Snapshot.Description, UnitPriceMinor: p.Snapshot.UnitPriceMinor, Currency: p.Snapshot.Currency, CategoryID: p.Snapshot.CategoryID, Available: p.Snapshot.Available, Archived: p.Archived, SourceFingerprint: digest, Popularity: popularity})
	if err != nil {
		return err
	}
	at, err := q.DatabaseClock(ctx)
	if err != nil {
		return err
	}
	return enqueueDocument(ctx, q, food, restaurant, at.Time)
}

func documentFor(food db.FoodProjection, restaurant db.RestaurantProjection) domain.SearchDocument {
	archived := food.Archived || restaurant.Archived || restaurant.SourceVersion == 0
	return domain.SearchDocument{FoodID: food.ID, RestaurantID: food.RestaurantID, CategoryID: food.CategoryID, Name: food.Name, Description: food.Description, RestaurantName: restaurant.Name, RestaurantDescription: restaurant.Description, PickupID: restaurant.PickupID, PickupZone: restaurant.Zone, UnitPriceMinor: food.UnitPriceMinor, Currency: food.Currency, Available: food.Available && !archived, Archived: archived, Popularity: food.Popularity, SourceVersion: food.SourceVersion, RestaurantVersion: restaurant.SourceVersion, DocumentVersion: food.DocumentVersion}
}

func enqueueDocument(ctx context.Context, q *db.Queries, food db.FoodProjection, restaurant db.RestaurantProjection, at time.Time) error {
	raw, err := json.Marshal(documentFor(food, restaurant))
	if err != nil {
		return err
	}
	return q.InsertIndexingJob(ctx, db.InsertIndexingJobParams{ID: uuid.New(), FoodID: food.ID, DocumentVersion: food.DocumentVersion, Watermark: food.Watermark, Document: raw, NextAttemptAt: repository.Timestamp(at)})
}

func diagnose(ctx context.Context, q *db.Queries, record domain.BrokerRecord, reason string) error {

	var identity struct {
		CorrelationID string `json:"correlationId"`
		EventID       string `json:"eventId"`
		OrderID       string `json:"orderId"`
	}
	if err := json.Unmarshal(record.Value, &identity); err != nil {
		identity.EventID = ""
		identity.OrderID = ""
		identity.CorrelationID = ""
	}
	headers := record.Headers
	if headers == nil {
		headers = []domain.BrokerHeader{}
	}
	rawHeaders, err := json.Marshal(headers)
	if err != nil {
		return err
	}
	value := record.Value
	if value == nil {
		value = []byte{}
	}
	disposition := "QUARANTINED"
	var next time.Time
	if reason == "RETRYABLE_HANDLER" {
		disposition = "PENDING"
		at, err := q.DatabaseClock(ctx)
		if err != nil {
			return err
		}
		next = retryAt(at.Time, 1)
	}
	return q.InsertDiagnostic(ctx, db.InsertDiagnosticParams{
		CorrelationID: repository.NullableText(identity.CorrelationID), Disposition: disposition, NextAttemptAt: repository.Timestamp(next),
		Topic: record.Topic, Partition: record.Partition, OffsetNo: record.Offset, EventID: repository.NullableText(identity.EventID), OrderID: repository.NullableText(identity.OrderID), Reason: reason, EventKey: record.Key, EventBytes: value, EventHeaders: rawHeaders, BrokerTimestamp: repository.Timestamp(record.Timestamp)})
}
