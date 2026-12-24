package repository

import (
	"context"

	delivery "github.com/LuuVi2911/mealFlow/contracts/delivery/v1"
	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
)

func (s *Store) FrozenDeliveryDetails(ctx context.Context, id, ref uuid.UUID) (delivery.Details, error) {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return delivery.Details{}, err
	}
	defer conn.Release()
	row, err := db.New(conn).GetFrozenDeliveryDetails(ctx, db.GetFrozenDeliveryDetailsParams{OrderID: id, DeliveryRef: ref})
	if err != nil {
		return delivery.Details{}, err
	}
	return delivery.Details{OrderID: row.OrderID, DeliveryRef: row.DeliveryRef, DestinationID: row.DestinationID, Instructions: row.DeliveryInstructions}, nil
}
