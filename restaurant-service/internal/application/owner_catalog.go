package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Catalog struct{ store *repository.Store }

func NewCatalog(store *repository.Store) *Catalog { return &Catalog{store: store} }

type Command struct {
	RestaurantID  uuid.UUID
	OwnerID       uuid.UUID
	RequestID     string
	CorrelationID string
}

func (c *Catalog) Create(ctx context.Context, cmd Command, id uuid.UUID, fields domain.FoodFields) (domain.OwnerFood, error) {
	if id == uuid.Nil {
		return domain.OwnerFood{}, domain.ErrInvalidFood
	}
	if err := fields.Normalize(); err != nil {
		return domain.OwnerFood{}, err
	}
	canonical, err := json.Marshal(fields)
	if err != nil {
		return domain.OwnerFood{}, err
	}
	fingerprint := sha256.Sum256(canonical)
	var result domain.OwnerFood
	err = c.store.OwnerTransaction(ctx, cmd.RestaurantID, cmd.OwnerID, func(q *db.Queries, restaurant db.Restaurant) error {
		existing, err := q.GetOwnedFood(ctx, db.GetOwnedFoodParams{FoodID: id, RestaurantID: restaurant.ID})
		if err == nil {
			if !bytes.Equal(existing.CreateFingerprint, fingerprint[:]) {
				return domain.ErrCatalogConflict
			}
			return json.Unmarshal(existing.CreateResponse, &result)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err := validateCategory(ctx, q, restaurant.ID, fields.CategoryID); err != nil {
			return err
		}
		menu, err := q.GetRestaurantMenu(ctx, restaurant.ID)
		if err != nil {
			return err
		}
		result = domain.OwnerFood{Food: domain.Food{FoodID: id, CategoryID: fields.CategoryID, Name: fields.Name, Description: fields.Description, UnitPriceMinor: fields.UnitPriceMinor, Currency: fields.Currency, Options: fields.Options, Version: 1}, Available: fields.Available}
		response, err := json.Marshal(result)
		if err != nil {
			return err
		}
		row, err := q.CreateFood(ctx, db.CreateFoodParams{ID: id, RestaurantID: restaurant.ID, MenuID: menu.ID, CategoryID: fields.CategoryID, Name: fields.Name, Description: fields.Description, UnitPriceMinor: fields.UnitPriceMinor, Currency: fields.Currency, Options: fields.Options, Available: fields.Available, CreateFingerprint: fingerprint[:], CreateResponse: response})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrCatalogConflict
		}
		if err != nil {
			return err
		}
		return saveFoodEvent(ctx, q, cmd, row, "food-item.created")
	})
	return result, err
}

func (c *Catalog) Update(ctx context.Context, cmd Command, id uuid.UUID, patch domain.FoodPatch) (domain.OwnerFood, error) {
	if patch.ExpectedVersion < 1 {
		return domain.OwnerFood{}, domain.ErrInvalidFood
	}
	var result domain.OwnerFood
	err := c.store.OwnerTransaction(ctx, cmd.RestaurantID, cmd.OwnerID, func(q *db.Queries, restaurant db.Restaurant) error {
		row, err := getCurrentFood(ctx, q, restaurant.ID, id, patch.ExpectedVersion)
		if err != nil {
			return err
		}
		fields, err := patch.Apply(domain.FoodFields{CategoryID: row.CategoryID, Name: row.Name, Description: row.Description, UnitPriceMinor: row.UnitPriceMinor, Currency: row.Currency, Options: row.Options, Available: row.Available})
		if err != nil {
			return err
		}
		if err := validateCategory(ctx, q, restaurant.ID, fields.CategoryID); err != nil {
			return err
		}
		row, err = q.UpdateFood(ctx, db.UpdateFoodParams{ID: id, RestaurantID: restaurant.ID, CategoryID: fields.CategoryID, Name: fields.Name, Description: fields.Description, UnitPriceMinor: fields.UnitPriceMinor, Currency: fields.Currency, Options: fields.Options, Available: fields.Available, Version: patch.ExpectedVersion})
		if err != nil {
			return err
		}
		result = ownerFood(row)
		return saveFoodEvent(ctx, q, cmd, row, "food-item.updated")
	})
	return result, err
}

func (c *Catalog) Archive(ctx context.Context, cmd Command, id uuid.UUID, expectedVersion int64) (domain.OwnerFood, error) {
	if expectedVersion < 1 {
		return domain.OwnerFood{}, domain.ErrInvalidFood
	}
	var result domain.OwnerFood
	err := c.store.OwnerTransaction(ctx, cmd.RestaurantID, cmd.OwnerID, func(q *db.Queries, restaurant db.Restaurant) error {
		if _, err := getCurrentFood(ctx, q, restaurant.ID, id, expectedVersion); err != nil {
			return err
		}
		row, err := q.ArchiveFood(ctx, db.ArchiveFoodParams{ID: id, RestaurantID: restaurant.ID, Version: expectedVersion})
		if err != nil {
			return err
		}
		result = ownerFood(row)
		return saveFoodEvent(ctx, q, cmd, row, "food-item.archived")
	})
	return result, err
}

func (c *Catalog) UpdateDescription(ctx context.Context, cmd Command, description string, expectedVersion int64) (domain.Restaurant, error) {
	if expectedVersion < 1 {
		return domain.Restaurant{}, domain.ErrInvalidFood
	}
	var result domain.Restaurant
	err := c.store.OwnerTransaction(ctx, cmd.RestaurantID, cmd.OwnerID, func(q *db.Queries, restaurant db.Restaurant) error {
		if restaurant.Version != expectedVersion {
			return domain.ErrCatalogConflict
		}
		row, err := q.UpdateDescription(ctx, db.UpdateDescriptionParams{ID: restaurant.ID, OwnerUserID: cmd.OwnerID, Description: description, Version: expectedVersion})
		if err != nil {
			return err
		}
		result = domain.Restaurant{ID: row.ID, Name: row.Name, Description: row.Description, PickupID: row.PickupID, Zone: row.Zone, TimeZone: row.TimeZone, Version: row.Version}
		return addEvent(ctx, q, cmd, "restaurant.profile-updated", "restaurant", row.ID, row.Version, map[string]any{
			"restaurantId": row.ID, "sourceVersion": row.Version, "archived": row.Archived,
			"snapshot": map[string]any{"name": row.Name, "description": row.Description, "pickupId": row.PickupID, "zone": row.Zone},
		})
	})
	return result, err
}

func getCurrentFood(ctx context.Context, q *db.Queries, restaurantID, id uuid.UUID, expectedVersion int64) (db.FoodItem, error) {
	row, err := q.GetOwnedFood(ctx, db.GetOwnedFoodParams{FoodID: id, RestaurantID: restaurantID})
	if errors.Is(err, pgx.ErrNoRows) {
		return db.FoodItem{}, domain.ErrFoodNotFound
	}
	if err != nil {
		return db.FoodItem{}, err
	}
	if row.Archived || row.Version != expectedVersion {
		return db.FoodItem{}, domain.ErrCatalogConflict
	}
	return row, nil
}

func validateCategory(ctx context.Context, q *db.Queries, restaurantID, categoryID uuid.UUID) error {
	exists, err := q.CategoryExists(ctx, db.CategoryExistsParams{RestaurantID: restaurantID, CategoryID: categoryID})
	if err != nil {
		return err
	}
	if !exists {
		return domain.ErrInvalidFood
	}
	return nil
}

func ownerFood(row db.FoodItem) domain.OwnerFood {
	return domain.OwnerFood{Food: domain.Food{FoodID: row.ID, CategoryID: row.CategoryID, Name: row.Name, Description: row.Description, UnitPriceMinor: row.UnitPriceMinor, Currency: row.Currency, Options: row.Options, Version: row.Version}, Available: row.Available, Archived: row.Archived}
}

func saveFoodEvent(ctx context.Context, q *db.Queries, cmd Command, row db.FoodItem, eventType string) error {
	count, err := q.IncrementMenuVersion(ctx, row.RestaurantID)
	if err != nil {
		return err
	}
	if count != 1 {
		return errors.New("missing restaurant menu")
	}
	return addEvent(ctx, q, cmd, eventType, "food", row.ID, row.Version, map[string]any{
		"restaurantId": row.RestaurantID, "foodId": row.ID, "sourceVersion": row.Version, "archived": row.Archived,
		"snapshot": map[string]any{"name": row.Name, "description": row.Description, "unitPriceMinor": row.UnitPriceMinor, "currency": row.Currency, "categoryId": row.CategoryID, "available": row.Available},
	})
}

func addEvent(ctx context.Context, q *db.Queries, cmd Command, eventType, kind string, id uuid.UUID, version int64, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	eventID := uuid.New()
	envelope := events.Envelope{EventID: eventID.String(), EventType: eventType, EventVersion: 1, OccurredAt: time.Now().UTC(), Producer: "restaurant-service", AggregateID: id.String(), AggregateVersion: version, PartitionKey: cmd.RestaurantID.String(), CorrelationID: cmd.CorrelationID, CausationID: cmd.RequestID, Payload: body}
	raw, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	if _, _, err := events.Decode(raw); err != nil {
		return fmt.Errorf("validate catalog event: %w", err)
	}
	return q.AddCatalogEvent(ctx, db.AddCatalogEventParams{EventID: eventID, Topic: events.RestaurantTopic, PartitionKey: envelope.PartitionKey, AggregateID: id, AggregateKind: kind, AggregateVersion: version, EventBytes: raw})
}
