package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (k *Kitchen) Queue(ctx context.Context, cmd Command, page domain.Page) (domain.TicketPage, error) {
	result := domain.TicketPage{Orders: []domain.TicketView{}}
	err := k.store.WithTx(ctx, func(q *db.Queries) error {
		owner, err := q.GetRestaurantOwner(ctx, cmd.RestaurantID)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && owner != cmd.OwnerID {
			return domain.ErrRestaurantNotFound
		}
		if err != nil {
			return err
		}
		rows, err := q.ListOwnedTickets(ctx, db.ListOwnedTicketsParams{RestaurantID: cmd.RestaurantID, OwnerID: cmd.OwnerID, CursorID: page.Cursor, PageSize: page.Limit + 1})
		if err != nil {
			return err
		}
		if len(rows) > int(page.Limit) {
			rows = rows[:page.Limit]
			result.NextCursor = rows[len(rows)-1].ID.String()
		}
		ids := make([]uuid.UUID, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
		items, err := q.ListTicketItems(ctx, ids)
		if err != nil {
			return err
		}
		grouped := make(map[uuid.UUID][]domain.KitchenItem, len(rows))
		for _, item := range items {
			value, err := kitchenItemView(item)
			if err != nil {
				return err
			}
			grouped[item.TicketID] = append(grouped[item.TicketID], value)
		}
		for _, row := range rows {
			result.Orders = append(result.Orders, ticketView(row, grouped[row.ID]))
		}
		return nil
	})
	return result, err
}

func kitchenItemView(item db.RestaurantOrderItem) (domain.KitchenItem, error) {
	view := domain.KitchenItem{FoodID: item.FoodID, Name: item.Name, Quantity: item.Quantity, Note: item.Note}
	if err := json.Unmarshal(item.Options, &view.Options); err != nil {
		return domain.KitchenItem{}, err
	}
	return view, nil
}
func ticketView(row db.RestaurantOrder, items []domain.KitchenItem) domain.TicketView {
	return domain.TicketView{
		TicketID: row.ID, OrderID: row.OrderID, RestaurantID: row.RestaurantID, Status: domain.KitchenStatus(row.Status), Version: row.Version,
		CreatedAt: row.CreatedAt.Time.UTC(), ResponseDeadline: row.ResponseDeadline.Time.UTC(), Items: items, RestaurantNote: row.RestaurantNote,
		Reason: row.Reason, PreviousStatus: domain.KitchenStatus(row.PreviousStatus.String), PreparedLoss: row.PreparedLoss,
	}
}

func (k *Kitchen) Action(ctx context.Context, cmd Command, orderID uuid.UUID, action domain.KitchenAction, key string) (json.RawMessage, error) {
	if !action.OwnerAction() {
		return nil, domain.ErrKitchenConflict
	}
	// The route previously had no required key. Its unique monotonic action can
	// therefore be retried without a key; explicit caller keys remain actor scoped.
	if key == "" {
		key = "action:" + orderID.String() + ":" + string(action)
	} else {
		key = "provided:" + key
	}
	canonical, err := json.Marshal(struct {
		Method       string               `json:"method"`
		Action       domain.KitchenAction `json:"action"`
		RestaurantID uuid.UUID            `json:"restaurantId"`
		OrderID      uuid.UUID            `json:"orderId"`
	}{"POST", action, cmd.RestaurantID, orderID})
	if err != nil {
		return nil, err
	}
	fingerprint := sha256.Sum256(canonical)
	var result json.RawMessage
	var expired bool
	err = k.store.WithTx(ctx, func(q *db.Queries) error {
		row, err := q.LockOwnedTicket(ctx, db.LockOwnedTicketParams{OrderID: orderID, RestaurantID: cmd.RestaurantID, OwnerID: cmd.OwnerID})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrTicketNotFound
		}
		if err != nil {
			return err
		}
		saved, err := q.GetKitchenCommandResult(ctx, db.GetKitchenCommandResultParams{ActorID: cmd.OwnerID, IdempotencyKey: key})
		if err == nil {
			if saved.TicketID != row.ID || !bytes.Equal(saved.Fingerprint, fingerprint[:]) {
				return domain.ErrKitchenIdempotencyConflict
			}
			result = saved.ResponseBytes
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		at, err := k.clock(ctx, q)
		if err != nil {
			return err
		}
		if row.Status == string(domain.Pending) && !at.Before(row.ResponseDeadline.Time) {
			expired = true
			_, err = transitionTicket(ctx, q, row, domain.ExpireTicket, "", cmd.RequestID, at)
			return err
		}
		updated, err := transitionTicket(ctx, q, row, action, "", cmd.RequestID, at)
		if err != nil {
			return err
		}
		items, err := q.ListTicketItems(ctx, []uuid.UUID{updated.ID})
		if err != nil {
			return err
		}
		views := make([]domain.KitchenItem, 0, len(items))
		for _, item := range items {
			view, err := kitchenItemView(item)
			if err != nil {
				return err
			}
			views = append(views, view)
		}
		result, err = json.Marshal(ticketView(updated, views))
		if err != nil {
			return err
		}
		_, err = q.InsertKitchenCommandResult(ctx, db.InsertKitchenCommandResultParams{ActorID: cmd.OwnerID, IdempotencyKey: key, TicketID: row.ID, Fingerprint: fingerprint[:], ResponseStatus: 200, ResponseBytes: result})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrKitchenIdempotencyConflict
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	if expired {
		return nil, domain.ErrKitchenConflict
	}
	return result, nil
}

func transitionTicket(ctx context.Context, q *db.Queries, row db.RestaurantOrder, action domain.KitchenAction, reason, cause string, at time.Time) (db.RestaurantOrder, error) {
	next, err := domain.KitchenStatus(row.Status).Transition(action, reason)
	if err != nil {
		return db.RestaurantOrder{}, err
	}
	updated, err := q.UpdateTicketState(ctx, db.UpdateTicketStateParams{
		ID: row.ID, ExpectedStatus: row.Status, ExpectedVersion: row.Version, Status: string(next.Status),
		Reason: next.Reason, PreviousStatus: repository.NullableText(string(next.PreviousStatus)), PreparedLoss: next.PreparedLoss,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return db.RestaurantOrder{}, domain.ErrKitchenConflict
	}
	if err != nil {
		return db.RestaurantOrder{}, err
	}
	payload := map[string]any{"ticketId": updated.ID, "restaurantId": updated.RestaurantID, "ticketVersion": updated.Version}
	if next.Reason != "" {
		payload["reason"] = next.Reason
	}
	if err := appendTicketEvent(ctx, q, updated, next.EventType, cause, at, payload); err != nil {
		return db.RestaurantOrder{}, err
	}
	return updated, nil
}

func (k *Kitchen) SweepExpired(ctx context.Context) (int, error) {
	count := 0
	err := k.store.WithTx(ctx, func(q *db.Queries) error {
		now, err := k.clock(ctx, q)
		if err != nil {
			return err
		}
		rows, err := q.LockDueTickets(ctx, repository.Timestamp(now))
		if err != nil {
			return err
		}
		for _, row := range rows {
			at, err := k.clock(ctx, q)
			if err != nil {
				return err
			}
			if at.Before(row.ResponseDeadline.Time) {
				continue
			}
			if _, err := transitionTicket(ctx, q, row, domain.ExpireTicket, "", row.RequestEventID, at); err != nil {
				return err
			}
			count++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

func (k *Kitchen) RunExpiry(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("invalid kitchen expiry interval")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		work, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, err := k.SweepExpired(work)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("kitchen expiry sweep failed")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}

func (k *Kitchen) cancel(ctx context.Context, q *db.Queries, record domain.BrokerRecord, event events.Envelope) error {
	orderID, err := uuid.Parse(event.OrderID)
	if err != nil || orderID == uuid.Nil {
		return diagnoseKitchen(ctx, q, record, "INVALID_ORDER_ID")
	}
	var request struct {
		TicketID     uuid.UUID `json:"ticketId"`
		RestaurantID uuid.UUID `json:"restaurantId"`
		Reason       string    `json:"reason"`
	}
	if err := json.Unmarshal(event.Payload, &request); err != nil || request.TicketID == uuid.Nil || request.RestaurantID == uuid.Nil || !safeReason(request.Reason) {
		return diagnoseKitchen(ctx, q, record, "INVALID_KITCHEN_CANCELLATION")
	}
	ticket, err := q.LockTicketByOrder(ctx, orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return diagnoseKitchen(ctx, q, record, "TICKET_NOT_FOUND")
	}
	if err != nil {
		return err
	}
	if ticket.ID != request.TicketID || ticket.RestaurantID != request.RestaurantID || ticket.CorrelationID != event.CorrelationID {
		return diagnoseKitchen(ctx, q, record, "KITCHEN_CANCELLATION_MISMATCH")
	}
	if ticket.Status == string(domain.Cancelled) {
		if ticket.Reason != request.Reason {
			return diagnoseKitchen(ctx, q, record, "KITCHEN_CANCELLATION_CONFLICT")
		}
		return nil
	}
	at, err := k.clock(ctx, q)
	if err != nil {
		return err
	}
	_, err = transitionTicket(ctx, q, ticket, domain.CancelTicket, request.Reason, event.EventID, at)
	if errors.Is(err, domain.ErrKitchenConflict) {
		return diagnoseKitchen(ctx, q, record, "KITCHEN_CANCELLATION_STATE")
	}
	return err
}

func safeReason(reason string) bool {
	if reason == "" || len(reason) > 128 {
		return false
	}
	return !strings.ContainsFunc(reason, func(c rune) bool { return !(c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_') })
}
