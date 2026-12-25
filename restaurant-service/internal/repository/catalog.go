// Package repository owns access to the Restaurant database.
package repository

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool                    *pgxpool.Pool
	reader                  *pgxpool.Pool
	source                  uuid.UUID
	replicaReads, fallbacks atomic.Uint64
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) Ready(ctx context.Context) error {
	// Verify the schema and runtime role, rather than only the TCP connection.
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return err
	}
	defer conn.Release()
	writable, err := db.New(conn).CheckWriter(ctx)
	if err != nil {
		return err
	}
	if !writable {
		return errors.New("restaurant primary is read-only")
	}
	_, err = conn.Exec(ctx, `SELECT 1 FROM restaurants, restaurant_opening_hours, menus, food_items, food_categories, outbox_events, restaurant_orders, restaurant_order_items, processed_events, kitchen_diagnostics, kitchen_command_results WHERE false`)
	if err != nil {
		return fmt.Errorf("check restaurant catalog readiness: %w", err)
	}
	return nil
}

func (s *Store) PublicRestaurant(ctx context.Context, id uuid.UUID) (domain.Restaurant, error) {
	row, err := browse(ctx, s, func(ctx context.Context, q *db.Queries) (db.GetPublicRestaurantRow, error) {
		return q.GetPublicRestaurant(ctx, id)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Restaurant{}, domain.ErrRestaurantNotFound
	}
	if err != nil {
		return domain.Restaurant{}, fmt.Errorf("read restaurant: %w", err)
	}
	return domain.Restaurant{
		ID: row.ID, Name: row.Name, Description: row.Description,
		PickupID: row.PickupID, Zone: row.Zone, TimeZone: row.TimeZone, Version: row.Version,
	}, nil
}

func (s *Store) PublicMenu(ctx context.Context, id uuid.UUID, page domain.Page) (domain.Menu, error) {
	row, err := browse(ctx, s, func(ctx context.Context, q *db.Queries) (db.GetPublicMenuPageRow, error) {
		return q.GetPublicMenuPage(ctx, db.GetPublicMenuPageParams{RestaurantID: id, CursorID: page.Cursor, PageSize: page.Limit + 1})
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Menu{}, domain.ErrRestaurantNotFound
	}
	if err != nil {
		return domain.Menu{}, fmt.Errorf("read public menu: %w", err)
	}
	menu := domain.Menu{
		MenuID: row.MenuID, RestaurantID: row.RestaurantID, MenuVersion: row.MenuVersion,
		Items: make([]domain.Food, 0),
	}
	if err := json.Unmarshal(row.Items, &menu.Items); err != nil {
		return domain.Menu{}, fmt.Errorf("decode public menu: %w", err)
	}
	if len(menu.Items) > int(page.Limit) {
		menu.Items = menu.Items[:page.Limit]
		menu.NextCursor = menu.Items[len(menu.Items)-1].FoodID.String()
	}
	return menu, nil
}

func (s *Store) OwnerRestaurants(ctx context.Context, ownerID uuid.UUID, page domain.Page) (domain.RestaurantPage, error) {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return domain.RestaurantPage{}, err
	}
	defer conn.Release()
	rows, err := db.New(conn).ListOwnerRestaurants(ctx, db.ListOwnerRestaurantsParams{
		OwnerUserID: ownerID, CursorID: page.Cursor, PageSize: page.Limit + 1,
	})
	if err != nil {
		return domain.RestaurantPage{}, fmt.Errorf("list owner restaurants: %w", err)
	}
	result := domain.RestaurantPage{Restaurants: make([]domain.Restaurant, 0, len(rows))}
	if len(rows) > int(page.Limit) {
		rows = rows[:page.Limit]
		result.NextCursor = rows[len(rows)-1].ID.String()
	}
	for _, row := range rows {
		result.Restaurants = append(result.Restaurants, domain.Restaurant{
			ID: row.ID, Name: row.Name, Description: row.Description,
			PickupID: row.PickupID, Zone: row.Zone, TimeZone: row.TimeZone, Version: row.Version,
		})
	}
	return result, nil
}

//go:embed fixtures/catalog.sql
var catalogFixture string

// SeedCatalog explicitly loads synthetic demo rows. A repeat seed preserves
// existing versions and archives so it cannot roll back a later owner edit.
func SeedCatalog(ctx context.Context, pool *pgxpool.Pool) error {
	return dbpool.WithTx(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, catalogFixture); err != nil {
			return fmt.Errorf("seed restaurant catalog: %w", err)
		}
		return nil
	})
}
