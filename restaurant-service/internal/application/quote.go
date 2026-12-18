package application

import (
	"context"
	"time"

	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/google/uuid"
)

type Quotes struct {
	store *repository.Store
	clock func() time.Time
}

func NewQuotes(store *repository.Store, clock func() time.Time) *Quotes {
	if clock == nil {
		clock = time.Now
	}
	return &Quotes{store: store, clock: clock}
}

func (q *Quotes) Quote(ctx context.Context, id uuid.UUID, request quotes.RestaurantRequest) (quotes.RestaurantQuote, error) {
	foodIDs, err := domain.QuoteFoodIDs(request)
	if err != nil {
		return quotes.RestaurantQuote{}, err
	}
	at := q.clock().UTC()
	snapshot, err := q.store.QuoteSnapshot(ctx, id, foodIDs, at)
	if err != nil {
		return quotes.RestaurantQuote{}, err
	}
	return domain.AssembleQuote(snapshot, request, at)
}
