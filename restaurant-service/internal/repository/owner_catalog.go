package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// OwnerTransaction serializes commands for one restaurant. Locking ownership
// first also serializes menu version increments across different food items.
func (s *Store) OwnerTransaction(ctx context.Context, restaurantID, ownerID uuid.UUID, command func(*db.Queries, db.Restaurant) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		q := db.New(tx)
		restaurant, err := q.LockOwnedRestaurant(ctx, db.LockOwnedRestaurantParams{RestaurantID: restaurantID, OwnerID: ownerID})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrRestaurantNotFound
		}
		if err != nil {
			return fmt.Errorf("lock owned restaurant: %w", err)
		}
		return command(q, restaurant)
	})
}

func (s *Store) OwnerMenu(ctx context.Context, restaurantID, ownerID uuid.UUID, page domain.Page) (domain.OwnerMenu, error) {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return domain.OwnerMenu{}, err
	}
	defer conn.Release()
	row, err := db.New(conn).GetOwnerMenuPage(ctx, db.GetOwnerMenuPageParams{RestaurantID: restaurantID, OwnerID: ownerID, CursorID: page.Cursor, PageSize: page.Limit + 1})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.OwnerMenu{}, domain.ErrRestaurantNotFound
	}
	if err != nil {
		return domain.OwnerMenu{}, fmt.Errorf("read owner menu: %w", err)
	}
	menu := domain.OwnerMenu{MenuID: row.MenuID, RestaurantID: row.RestaurantID, MenuVersion: row.MenuVersion}
	if err := json.Unmarshal(row.Items, &menu.Items); err != nil {
		return domain.OwnerMenu{}, fmt.Errorf("decode owner menu: %w", err)
	}
	if len(menu.Items) > int(page.Limit) {
		menu.Items = menu.Items[:page.Limit]
		menu.NextCursor = menu.Items[len(menu.Items)-1].FoodID.String()
	}
	return menu, nil
}
