package application

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/search-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/search-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type deliveredFact struct {
	RestaurantID uuid.UUID `json:"restaurantId"`
	Items        []struct {
		FoodID   uuid.UUID `json:"foodId"`
		Quantity int64     `json:"quantity"`
	} `json:"items"`
}

type popularityChange struct {
	foodID    uuid.UUID
	total     int64
	projected bool
}

func applyDelivered(ctx context.Context, q *db.Queries, record domain.BrokerRecord, event events.Envelope) error {
	var fact deliveredFact
	if err := json.Unmarshal(event.Payload, &fact); err != nil || fact.RestaurantID == uuid.Nil ||
		event.OrderID == "" || event.AggregateID != event.OrderID || len(fact.Items) == 0 {
		return diagnose(ctx, q, record, "INVALID_DELIVERED_FACT")
	}
	quantities := make(map[uuid.UUID]int64, len(fact.Items))
	for _, item := range fact.Items {
		if item.FoodID == uuid.Nil || item.Quantity < 1 || quantities[item.FoodID] > math.MaxInt64-item.Quantity {
			return diagnose(ctx, q, record, "INVALID_DELIVERED_QUANTITY")
		}
		quantities[item.FoodID] += item.Quantity
	}
	digest, err := canonicalDigest(struct {
		RestaurantID uuid.UUID
		Quantities   map[uuid.UUID]int64
	}{fact.RestaurantID, quantities})
	if err != nil {
		return err
	}
	before, err := q.GetDeliveredOrder(ctx, event.OrderID)
	if err == nil {
		if !bytes.Equal(before.Fingerprint, digest) {
			return diagnose(ctx, q, record, "DELIVERED_ORDER_CONFLICT")
		}
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}

	// Validate the entire fact before changing the ledger. Unknown foods are
	// retained by restaurant and food ID until their catalog event arrives.
	changes := make([]popularityChange, 0, len(quantities))
	hasProjection := false
	for id, quantity := range quantities {
		food, err := q.GetFoodProjection(ctx, id)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		projected := err == nil
		if projected && food.RestaurantID != fact.RestaurantID {
			return diagnose(ctx, q, record, "DELIVERED_RESTAURANT_MISMATCH")
		}
		prior, err := q.GetPopularity(ctx, db.GetPopularityParams{FoodID: id, RestaurantID: fact.RestaurantID})
		if err != nil {
			return err
		}
		if prior > math.MaxInt64-quantity {
			return diagnose(ctx, q, record, "POPULARITY_OVERFLOW")
		}
		changes = append(changes, popularityChange{foodID: id, total: prior + quantity, projected: projected})
		hasProjection = hasProjection || projected
	}
	if err := q.InsertDeliveredOrder(ctx, db.InsertDeliveredOrderParams{OrderID: event.OrderID, EventID: event.EventID, Fingerprint: digest}); err != nil {
		return err
	}
	var watermark int64
	var parent db.RestaurantProjection
	if hasProjection {
		watermark, err = q.AdvanceProjectionClock(ctx)
		if err != nil {
			return err
		}
		parent, err = q.GetRestaurantProjection(ctx, fact.RestaurantID)
		if err != nil {
			return err
		}
	}
	at, err := q.DatabaseClock(ctx)
	if err != nil {
		return err
	}
	for _, change := range changes {
		if err := q.SetPopularity(ctx, db.SetPopularityParams{FoodID: change.foodID, RestaurantID: fact.RestaurantID, Popularity: change.total}); err != nil {
			return err
		}
		if !change.projected {
			continue
		}
		food, err := q.SetFoodPopularity(ctx, db.SetFoodPopularityParams{ID: change.foodID, Popularity: change.total, Watermark: watermark})
		if err != nil {
			return err
		}
		if err := enqueueDocument(ctx, q, food, parent, at.Time); err != nil {
			return err
		}
	}
	return nil
}
