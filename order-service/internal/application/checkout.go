package application

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const checkoutOperation = "checkout"

var errCommandClaimLost = errors.New("checkout command result already exists")

type CheckoutResult struct {
	Status int
	Body   []byte
}

type checkoutCommand struct {
	actor       RequestIdentity
	orderID     uuid.UUID
	input       domain.CheckoutRequest
	key         string
	fingerprint []byte
}

func (c checkoutCommand) saved(ctx context.Context, q *db.Queries) (CheckoutResult, bool, error) {
	result, err := q.GetCommandResult(ctx, db.GetCommandResultParams{ActorID: c.actor.CustomerID, Operation: checkoutOperation, IdempotencyKey: c.key})
	if errors.Is(err, pgx.ErrNoRows) {
		return CheckoutResult{}, false, nil
	}
	if err != nil {
		return CheckoutResult{}, false, err
	}
	if !bytes.Equal(result.Fingerprint, c.fingerprint) || result.OrderID != c.orderID {
		return CheckoutResult{}, false, domain.ErrIdempotencyConflict
	}
	return CheckoutResult{Status: int(result.ResponseStatus), Body: result.ResponseBytes}, true, nil
}

type checkoutPreparation struct {
	quote db.OrderQuote
	data  domain.DraftData
	terms quoteTerms
}

func (s *Quotes) Checkout(ctx context.Context, actor RequestIdentity, id uuid.UUID, key string, input domain.CheckoutRequest) (CheckoutResult, error) {
	fingerprint, err := input.Fingerprint(id)
	if err != nil {
		return CheckoutResult{}, err
	}
	command := checkoutCommand{actor: actor, orderID: id, input: input, key: key, fingerprint: fingerprint[:]}
	var saved CheckoutResult
	var exists bool
	var prepare checkoutPreparation
	var eligibility error
	err = s.drafts.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		var err error
		saved, exists, err = command.saved(ctx, q)
		if err != nil || exists {
			return err
		}
		row, err := q.GetOwnedOrder(ctx, db.GetOwnedOrderParams{ID: id, CustomerID: actor.CustomerID})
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
		eligibility = checkCheckoutDraft(row, input, at)
		if eligibility != nil {
			return nil
		}
		prepare.quote, err = q.GetOwnedQuote(ctx, db.GetOwnedQuoteParams{QuoteID: input.QuoteID, OrderID: id, CustomerID: actor.CustomerID})
		if errors.Is(err, pgx.ErrNoRows) {
			eligibility = domain.ErrDraftConflict
			return nil
		}
		if err != nil {
			return err
		}
		eligibility = checkStoredQuote(prepare.quote, input, at)
		if eligibility != nil {
			return nil
		}
		prepare.data, err = loadDraftData(ctx, q, row)
		command.actor.CorrelationID = row.CorrelationID
		return err
	})
	if err != nil || exists {
		return saved, err
	}
	// Do not call either authority while holding an Order transaction.
	if eligibility == nil {
		eligibility = s.revalidateCheckout(ctx, command.actor, &prepare)
	}
	return s.commitCheckout(ctx, command, prepare, eligibility)
}

func checkCheckoutDraft(row db.Order, input domain.CheckoutRequest, at time.Time) error {
	if row.Status == string(domain.Expired) || (row.Status == string(domain.Draft) && !at.Before(row.ExpiresAt.Time)) {
		return domain.ErrDraftExpired
	}
	if row.Status != string(domain.Draft) || row.Version != input.ExpectedVersion || repository.UUID(row.CurrentQuoteID) != input.QuoteID {
		return domain.ErrDraftConflict
	}
	return nil
}

func checkStoredQuote(quote db.OrderQuote, input domain.CheckoutRequest, at time.Time) error {
	if quote.ID != input.QuoteID || quote.DraftVersion != input.ExpectedVersion || !at.Before(quote.ValidUntil.Time) {
		return domain.ErrQuoteChanged
	}
	return nil
}

func (s *Quotes) revalidateCheckout(ctx context.Context, actor RequestIdentity, prepare *checkoutPreparation) error {
	terms, err := s.fetchTerms(ctx, actor, prepare.data)
	var rejected *domain.QuoteRejected
	if errors.As(err, &rejected) {
		return domain.ErrQuoteChanged
	}
	if err != nil {
		return err
	}
	fingerprint, err := domain.TermsFingerprint(terms.menu, terms.route, terms.destinationID)
	if err != nil {
		return err
	}
	if !bytes.Equal(fingerprint[:], prepare.quote.TermsFingerprint) {
		return domain.ErrQuoteChanged
	}
	prepare.terms = terms
	return nil
}

func (s *Quotes) commitCheckout(ctx context.Context, command checkoutCommand, prepare checkoutPreparation, eligibility error) (CheckoutResult, error) {
	var result CheckoutResult
	var expired bool
	err := s.drafts.store.WithTx(ctx, func(q *db.Queries) error {
		row, err := q.LockOwnedOrder(ctx, db.LockOwnedOrderParams{ID: command.orderID, CustomerID: command.actor.CustomerID})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrOrderNotFound
		}
		if err != nil {
			return err
		}
		// Replays precede the deadline even after waiting for a competing checkout.
		var replay bool
		result, replay, err = command.saved(ctx, q)
		if err != nil || replay {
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
			return expireLocked(ctx, q, row, at, command.actor.RequestID)
		}
		if err := checkCheckoutDraft(row, command.input, at); err != nil {
			return err
		}
		if eligibility != nil {
			return eligibility
		}
		if err := checkStoredQuote(prepare.quote, command.input, at); err != nil {
			return err
		}
		if !at.Before(prepare.terms.menu.ValidUntil) {
			return domain.ErrQuoteChanged
		}
		result, err = finishCheckout(ctx, q, row, command, prepare, at)
		return err
	})
	if errors.Is(err, errCommandClaimLost) {
		// A different order can race for the same actor/key. The losing transaction
		// has rolled back every business write; resolve the now committed result.
		err = s.drafts.store.ReadSnapshot(ctx, func(q *db.Queries) error {
			var found bool
			var err error
			result, found, err = command.saved(ctx, q)
			if err == nil && !found {
				return errCommandClaimLost
			}
			return err
		})
	}
	if err != nil {
		return CheckoutResult{}, err
	}
	if expired {
		return CheckoutResult{}, domain.ErrDraftExpired
	}
	return result, nil
}

func finishCheckout(ctx context.Context, q *db.Queries, row db.Order, command checkoutCommand, prepare checkoutPreparation, at time.Time) (CheckoutResult, error) {
	attemptID := uuid.New()
	applied, err := repository.ApplyLockedAt(ctx, q, row, domain.Transition{Kind: domain.Checkout, PaymentAttemptID: attemptID, CauseEventID: command.actor.RequestID}, at)
	if err != nil {
		return CheckoutResult{}, err
	}
	if !applied.Changed || applied.State.Status != domain.PaymentPending {
		return CheckoutResult{}, domain.ErrDraftConflict
	}
	if err := freezeCheckout(ctx, q, prepare, at); err != nil {
		return CheckoutResult{}, err
	}
	view := domain.CheckoutView{OrderID: row.ID, QuoteID: prepare.quote.ID, Status: applied.State.Status, Version: applied.State.Version, PaymentAttemptID: attemptID}
	raw, err := json.Marshal(view)
	if err != nil {
		return CheckoutResult{}, err
	}
	_, err = q.InsertCommandResult(ctx, db.InsertCommandResultParams{ActorID: row.CustomerID, Operation: checkoutOperation, IdempotencyKey: command.key, OrderID: row.ID, Fingerprint: command.fingerprint, ResponseStatus: http.StatusOK, ResponseBytes: raw})
	if errors.Is(err, pgx.ErrNoRows) {
		return CheckoutResult{}, errCommandClaimLost
	}
	if err != nil {
		return CheckoutResult{}, err
	}
	for ordinal, event := range applied.Events {
		var payload any
		switch event {
		case domain.PaymentRequested:
			payload = map[string]any{"attemptId": attemptID, "amountMinor": prepare.quote.TotalMinor, "currency": prepare.quote.Currency}
		case domain.ProgressUpdated:
			payload = map[string]any{"customerId": row.CustomerID, "orderVersion": applied.State.Version, "orderStatus": domain.PaymentPending}
		default:
			return CheckoutResult{}, domain.ErrInvalidTransition
		}
		if err := AppendOutbox(ctx, q, applied.State, at, command.actor.RequestID, int32(ordinal), event, payload); err != nil {
			return CheckoutResult{}, err
		}
	}
	return CheckoutResult{Status: http.StatusOK, Body: raw}, nil
}

func freezeCheckout(ctx context.Context, q *db.Queries, prepare checkoutPreparation, at time.Time) error {
	quote, data := prepare.quote, prepare.data
	err := q.InsertOrderSnapshot(ctx, db.InsertOrderSnapshotParams{
		OrderID: quote.OrderID, QuoteID: quote.ID, RestaurantID: quote.RestaurantID, RestaurantNote: data.RestaurantNote,
		DeliveryMethod: data.Delivery.Method, DestinationID: quote.DestinationID, DeliveryInstructions: data.Delivery.Instructions, DeliveryRef: uuid.New(),
		PickupID: quote.PickupID, PickupZone: quote.PickupZone, DestinationZone: quote.DestinationZone, MenuVersion: quote.MenuVersion, RouteVersion: quote.RouteVersion,
		MenuTerms: quote.MenuTerms, RouteTerms: quote.RouteTerms, EstimatedMinutes: quote.EstimatedMinutes, Currency: quote.Currency,
		SubtotalMinor: quote.SubtotalMinor, DeliveryFeeMinor: quote.DeliveryFeeMinor, TotalMinor: quote.TotalMinor, TermsFingerprint: quote.TermsFingerprint, AcceptedAt: repository.Timestamp(at),
	})
	if err != nil {
		return err
	}
	for i, item := range prepare.terms.menu.Items {
		options, err := json.Marshal(item.Options)
		if err != nil {
			return err
		}
		if item.Options == nil {
			options = []byte("[]")
		}
		if err := q.InsertOrderItem(ctx, db.InsertOrderItemParams{OrderID: quote.OrderID, LineNo: int32(i + 1), FoodID: item.FoodID, Name: item.Name, Quantity: item.Quantity, UnitPriceMinor: item.UnitPriceMinor, Options: options, Note: data.Items[i].Note}); err != nil {
			return err
		}
	}
	return nil
}
