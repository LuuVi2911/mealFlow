package application

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Quotes struct {
	drafts *Drafts
	client *QuoteClient
}

func NewQuotes(drafts *Drafts, client *QuoteClient) *Quotes {
	return &Quotes{drafts: drafts, client: client}
}

type quoteTerms struct {
	menu          quotes.RestaurantQuote
	route         domain.RouteQuote
	destinationID string
}

func (s *Quotes) fetchTerms(ctx context.Context, actor RequestIdentity, data domain.DraftData) (quoteTerms, error) {
	request, err := data.RestaurantRequest()
	if err != nil {
		return quoteTerms{}, err
	}
	menu, err := s.client.Restaurant(ctx, actor, *data.RestaurantID, request)
	if err != nil {
		return quoteTerms{}, err
	}
	if err := domain.ValidateMenu(*data.RestaurantID, request, menu); err != nil {
		return quoteTerms{}, err
	}
	route, err := s.client.Delivery(ctx, actor, menu.PickupID, data.Delivery.DestinationID)
	if err != nil {
		return quoteTerms{}, err
	}
	if err := domain.ValidateRoute(menu, route); err != nil {
		return quoteTerms{}, err
	}
	return quoteTerms{menu: menu, route: route, destinationID: data.Delivery.DestinationID}, nil
}

func (s *Quotes) Quote(ctx context.Context, actor RequestIdentity, id uuid.UUID) (domain.QuoteView, error) {
	var row db.Order
	var data domain.DraftData
	var at time.Time
	err := s.drafts.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		var err error
		row, err = q.GetOwnedOrder(ctx, db.GetOwnedOrderParams{ID: id, CustomerID: actor.CustomerID})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrOrderNotFound
		}
		if err != nil {
			return err
		}
		if row.Status == string(domain.Expired) {
			return domain.ErrDraftExpired
		}
		if row.Status != string(domain.Draft) {
			return domain.ErrDraftConflict
		}
		at, err = s.drafts.clock(ctx, q)
		if err != nil || !at.Before(row.ExpiresAt.Time) {
			return err
		}
		data, err = loadDraftData(ctx, q, row)
		return err
	})
	if err != nil {
		return domain.QuoteView{}, err
	}
	// The initial snapshot transaction is closed before either upstream call.
	var terms quoteTerms
	var termsErr error
	if at.Before(row.ExpiresAt.Time) {
		actor.CorrelationID = row.CorrelationID
		terms, termsErr = s.fetchTerms(ctx, actor, data)
	} else {
		termsErr = domain.ErrDraftExpired
	}
	return s.persistQuote(ctx, actor, row, terms, termsErr)
}

func (s *Quotes) persistQuote(ctx context.Context, actor RequestIdentity, original db.Order, terms quoteTerms, termsErr error) (domain.QuoteView, error) {
	var result domain.QuoteView
	var expired bool
	err := s.drafts.store.WithTx(ctx, func(q *db.Queries) error {
		row, err := q.LockOwnedOrder(ctx, db.LockOwnedOrderParams{ID: original.ID, CustomerID: actor.CustomerID})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrOrderNotFound
		}
		if err != nil {
			return err
		}
		at, err := s.drafts.clock(ctx, q)
		if err != nil {
			return err
		}
		if row.Status == string(domain.Expired) {
			expired = true
			return nil
		}
		if row.Status == string(domain.Draft) && !at.Before(row.ExpiresAt.Time) {
			expired = true
			return expireLocked(ctx, q, row, at, actor.RequestID)
		}
		if row.Status != string(domain.Draft) || row.Version != original.Version {
			return domain.ErrDraftConflict
		}
		if termsErr != nil {
			return termsErr
		}
		validUntil := terms.menu.ValidUntil.UTC()
		if row.ExpiresAt.Time.Before(validUntil) {
			validUntil = row.ExpiresAt.Time.UTC()
		}
		if !at.Before(validUntil) {
			return domain.ErrQuoteChanged
		}
		result, err = insertQuote(ctx, q, row, terms, at, validUntil)
		return err
	})
	if err != nil {
		return domain.QuoteView{}, err
	}
	if expired {
		return domain.QuoteView{}, domain.ErrDraftExpired
	}
	return result, nil
}

func insertQuote(ctx context.Context, q *db.Queries, row db.Order, terms quoteTerms, at, validUntil time.Time) (domain.QuoteView, error) {
	menuBytes, err := json.Marshal(terms.menu)
	if err != nil {
		return domain.QuoteView{}, err
	}
	routeBytes, err := json.Marshal(terms.route)
	if err != nil {
		return domain.QuoteView{}, err
	}
	fingerprint, err := domain.TermsFingerprint(terms.menu, terms.route, terms.destinationID)
	if err != nil {
		return domain.QuoteView{}, err
	}
	result := domain.QuoteView{
		OrderID: row.ID, DraftVersion: row.Version, QuoteID: uuid.New(),
		SubtotalMinor: terms.menu.SubtotalMinor, DeliveryFeeMinor: terms.route.FeeMinor,
		TotalMinor: terms.menu.SubtotalMinor + terms.route.FeeMinor, Currency: terms.menu.Currency,
		RouteVersion: terms.route.RouteVersion, EstimatedMinutes: terms.route.EstimatedMinutes, ValidUntil: validUntil,
	}
	err = q.InsertOrderQuote(ctx, db.InsertOrderQuoteParams{
		ID: result.QuoteID, OrderID: row.ID, CustomerID: row.CustomerID, RestaurantID: terms.menu.RestaurantID,
		DraftVersion: row.Version, MenuVersion: terms.menu.MenuVersion, RouteVersion: terms.route.RouteVersion,
		MenuTerms: menuBytes, RouteTerms: routeBytes, PickupID: terms.menu.PickupID, DestinationID: terms.destinationID,
		PickupZone: terms.route.PickupZone, DestinationZone: terms.route.DestinationZone, EstimatedMinutes: result.EstimatedMinutes,
		SubtotalMinor: result.SubtotalMinor, DeliveryFeeMinor: result.DeliveryFeeMinor, TotalMinor: result.TotalMinor,
		Currency: result.Currency, CreatedAt: repository.Timestamp(at), ValidUntil: repository.Timestamp(validUntil), TermsFingerprint: fingerprint[:],
	})
	if err != nil {
		return domain.QuoteView{}, err
	}
	_, err = q.SetCurrentQuote(ctx, db.SetCurrentQuoteParams{QuoteID: repository.NullableUUID(result.QuoteID), ID: row.ID, CustomerID: row.CustomerID, ExpectedVersion: row.Version})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.QuoteView{}, domain.ErrDraftConflict
	}
	if err != nil {
		return domain.QuoteView{}, err
	}
	return result, nil
}
