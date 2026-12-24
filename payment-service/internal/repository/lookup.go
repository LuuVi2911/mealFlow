package repository

import (
	"context"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/payment-service/internal/repository/db"
	"github.com/google/uuid"
)

func (s *Store) OutcomeByOrder(ctx context.Context, id uuid.UUID) ([]byte, error) {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	return db.New(conn).GetOutcomeByOrder(ctx, id)
}
