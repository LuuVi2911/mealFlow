package repository

import (
	"context"

	"github.com/LuuVi2911/mealFlow/payment-service/internal/repository/db"
	"github.com/google/uuid"
)

func (s *Store) OutcomeByOrder(ctx context.Context, id uuid.UUID) ([]byte, error) {
	return db.New(s.pool).GetOutcomeByOrder(ctx, id)
}
