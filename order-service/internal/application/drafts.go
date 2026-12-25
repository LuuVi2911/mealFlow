package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// Clock runs inside the local transaction. Production uses PostgreSQL wall time;
// deterministic tests inject a clock while retaining real database locks/writes.
type Clock func(context.Context, *db.Queries) (time.Time, error)

type Drafts struct {
	store *repository.Store
	clock Clock
}

func NewDrafts(store *repository.Store, clock Clock) *Drafts {
	if clock == nil {
		clock = func(ctx context.Context, q *db.Queries) (time.Time, error) {
			at, err := q.DatabaseClock(ctx)
			return at.Time.UTC(), err
		}
	}
	return &Drafts{store: store, clock: clock}
}

type RequestIdentity struct {
	CustomerID     uuid.UUID
	RequestID      string
	CorrelationID  string
	IdempotencyKey string
}

func (s *Drafts) Create(ctx context.Context, actor RequestIdentity, data domain.DraftData) (domain.DraftView, error) {
	if err := data.Validate(); err != nil {
		return domain.DraftView{}, err
	}
	var result domain.DraftView
	const operation = "create_draft"
	key := db.GetCommandResultParams{ActorID: actor.CustomerID, Operation: operation, IdempotencyKey: actor.IdempotencyKey}
	var fingerprint [sha256.Size]byte
	if key.IdempotencyKey != "" {
		raw, err := json.Marshal(struct {
			Method, Operation string
			domain.DraftData
		}{http.MethodPost, operation, data})
		if err != nil {
			return result, err
		}
		fingerprint = sha256.Sum256(raw)
	}
	replay := func(q *db.Queries) error {
		saved, err := q.GetCommandResult(ctx, key)
		if err != nil {
			return err
		}
		if !bytes.Equal(saved.Fingerprint, fingerprint[:]) {
			return domain.ErrIdempotencyConflict
		}
		result = domain.DraftView{}
		return json.Unmarshal(saved.ResponseBytes, &result)
	}
	err := s.store.WithTx(ctx, func(q *db.Queries) error {
		if key.IdempotencyKey != "" {
			if err := replay(q); !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		at, err := s.clock(ctx, q)
		if err != nil {
			return err
		}
		id := uuid.New()
		var restaurantID uuid.UUID
		if data.RestaurantID != nil {
			restaurantID = *data.RestaurantID
		}
		row, err := repository.CreateDraftAt(ctx, q, domain.DraftIdentity{ID: id, CustomerID: actor.CustomerID, RestaurantID: restaurantID, CorrelationID: actor.CorrelationID}, at)
		if err != nil {
			return err
		}
		if data.RestaurantNote != "" {
			// Store the initial note without changing the new draft's version.
			if err := q.SetInitialDraftNote(ctx, db.SetInitialDraftNoteParams{ID: id, RestaurantNote: data.RestaurantNote}); err != nil {
				return err
			}
		}
		if err := saveDraftData(ctx, q, id, data); err != nil {
			return err
		}
		result = domain.DraftView{OrderSummary: summary(row), DraftData: data}
		err = appendDraftEvents(ctx, q, repository.State(row), at, actor.RequestID, "", []domain.EventType{domain.ProgressUpdated})
		if err != nil || key.IdempotencyKey == "" {
			return err
		}
		raw, err := json.Marshal(result)
		if err != nil {
			return err
		}
		_, err = q.InsertCommandResult(ctx, db.InsertCommandResultParams{
			ActorID: key.ActorID, Operation: operation, IdempotencyKey: key.IdempotencyKey,
			OrderID: id, Fingerprint: fingerprint[:], ResponseStatus: http.StatusCreated, ResponseBytes: raw,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return errCommandClaimLost
		}
		return err
	})
	if errors.Is(err, errCommandClaimLost) {
		// The losing insert must roll back before reading the winner's response.
		err = s.store.ReadSnapshot(ctx, replay)
	}
	return result, err
}

func (s *Drafts) Edit(ctx context.Context, actor RequestIdentity, id uuid.UUID, patch domain.DraftPatch) (domain.DraftView, error) {
	var result domain.DraftView
	var expired bool
	err := s.store.WithTx(ctx, func(q *db.Queries) error {
		row, err := q.LockOwnedOrder(ctx, db.LockOwnedOrderParams{ID: id, CustomerID: actor.CustomerID})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrOrderNotFound
		}
		if err != nil {
			return err
		}
		at, err := s.clock(ctx, q)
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
		if row.Status != string(domain.Draft) || row.Version != patch.ExpectedVersion {
			return domain.ErrDraftConflict
		}
		data, err := loadDraftData(ctx, q, row)
		if err != nil {
			return err
		}
		data, err = patch.Apply(data)
		if err != nil {
			return err
		}
		var restaurantID uuid.UUID
		if data.RestaurantID != nil {
			restaurantID = *data.RestaurantID
		}
		row, err = q.EditDraft(ctx, db.EditDraftParams{ID: id, CustomerID: actor.CustomerID, ExpectedVersion: patch.ExpectedVersion, RestaurantID: repository.NullableUUID(restaurantID), RestaurantNote: data.RestaurantNote})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrDraftConflict
		}
		if err != nil {
			return err
		}
		if err := saveDraftData(ctx, q, id, data); err != nil {
			return err
		}
		state := repository.State(row)
		if err := repository.AppendHistory(ctx, q, state, "edit", actor.RequestID, "", at); err != nil {
			return err
		}
		result = domain.DraftView{OrderSummary: summary(row), DraftData: data}
		return appendDraftEvents(ctx, q, state, at, actor.RequestID, "", []domain.EventType{domain.ProgressUpdated})
	})
	if err != nil {
		return domain.DraftView{}, err
	}
	if expired {
		return domain.DraftView{}, domain.ErrDraftExpired
	}
	return result, nil
}

func (s *Drafts) Get(ctx context.Context, customerID, id uuid.UUID) (domain.DraftView, error) {
	var result domain.DraftView
	err := s.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		row, err := q.GetOwnedOrder(ctx, db.GetOwnedOrderParams{ID: id, CustomerID: customerID})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrOrderNotFound
		}
		if err != nil {
			return err
		}
		data, err := loadDraftData(ctx, q, row)
		if err != nil {
			return err
		}
		result = domain.DraftView{OrderSummary: summary(row), DraftData: data}
		return nil
	})
	return result, err
}

type OrderPage struct {
	Orders     []domain.OrderSummary `json:"orders"`
	NextCursor string                `json:"nextCursor,omitempty"`
}
type pageCursor struct {
	At time.Time `json:"at"`
	ID uuid.UUID `json:"id"`
}

func (s *Drafts) List(ctx context.Context, customerID uuid.UUID, limit int32, cursor string) (OrderPage, error) {
	var after pgtype.Timestamptz
	var id uuid.UUID
	if cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(cursor)
		if err != nil {
			return OrderPage{}, domain.ErrInvalidDraft
		}
		var parsed pageCursor
		if err := json.Unmarshal(raw, &parsed); err != nil || parsed.ID == uuid.Nil || parsed.At.IsZero() {
			return OrderPage{}, domain.ErrInvalidDraft
		}
		after = repository.Timestamp(parsed.At)
		id = parsed.ID
	}
	if limit < 1 || limit > 100 {
		return OrderPage{}, domain.ErrInvalidDraft
	}
	result := OrderPage{Orders: []domain.OrderSummary{}}
	err := s.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		rows, err := q.ListOwnedOrders(ctx, db.ListOwnedOrdersParams{CustomerID: customerID, CursorAt: after, CursorID: id, PageSize: limit + 1})
		if err != nil {
			return err
		}
		if len(rows) > int(limit) {
			last := rows[limit-1]
			raw, err := json.Marshal(pageCursor{At: last.CreatedAt.Time.UTC(), ID: last.ID})
			if err != nil {
				return err
			}
			result.NextCursor = base64.RawURLEncoding.EncodeToString(raw)
			rows = rows[:limit]
		}
		for _, row := range rows {
			result.Orders = append(result.Orders, summary(row))
		}
		return nil
	})
	return result, err
}

func (s *Drafts) History(ctx context.Context, customerID, id uuid.UUID) ([]domain.HistoryEntry, error) {
	result := []domain.HistoryEntry{}
	err := s.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		if _, err := q.GetOwnedOrder(ctx, db.GetOwnedOrderParams{ID: id, CustomerID: customerID}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return domain.ErrOrderNotFound
			}
			return err
		}
		rows, err := q.OrderHistory(ctx, id)
		if err != nil {
			return err
		}
		for _, row := range rows {
			result = append(result, domain.HistoryEntry{Version: row.Version, Status: domain.Status(row.OrderStatus), KitchenStatus: domain.KitchenStatus(row.KitchenStatus.String), DeliveryStatus: domain.DeliveryStatus(row.DeliveryStatus.String), Cause: row.Cause, Reason: row.Reason, OccurredAt: row.OccurredAt.Time.UTC()})
		}
		return nil
	})
	return result, err
}

func (s *Drafts) SweepExpired(ctx context.Context) (int, error) {
	count := 0
	err := s.store.WithTx(ctx, func(q *db.Queries) error {
		due, err := s.clock(ctx, q)
		if err != nil {
			return err
		}
		rows, err := q.LockDueDrafts(ctx, db.LockDueDraftsParams{DueAt: repository.Timestamp(due), BatchSize: 32})
		if err != nil {
			return err
		}
		for _, row := range rows {
			at, err := s.clock(ctx, q)
			if err != nil {
				return err
			}
			if at.Before(row.ExpiresAt.Time) {
				continue
			}
			if err := expireLocked(ctx, q, row, at, uuid.NewString()); err != nil {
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

func (s *Drafts) RunExpiry(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("invalid expiry interval")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		work, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, err := s.SweepExpired(work)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("draft expiry sweep failed")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}

func expireLocked(ctx context.Context, q *db.Queries, row db.Order, at time.Time, requestID string) error {
	applied, err := repository.ApplyLockedAt(ctx, q, row, domain.Transition{Kind: domain.Expire, CauseEventID: requestID, Reason: "DRAFT_EXPIRED"}, at)
	if err != nil {
		return err
	}
	if !applied.Changed {
		return nil
	}
	return appendDraftEvents(ctx, q, applied.State, at, requestID, "DRAFT_EXPIRED", applied.Events)
}

// PickupAuthorizationEventID gives the one authorization for the current
// assignment a stable event identity for durable replay and causal validation.
func PickupAuthorizationEventID(orderID, assignmentID uuid.UUID) uuid.UUID {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte("mealflow:pickup-authorized:"+orderID.String()+":"+assignmentID.String()))
}

// AppendOutbox persists a validated envelope within the caller's transaction.
func AppendOutbox(ctx context.Context, q *db.Queries, state domain.State, at time.Time, causation string, ordinal int32, kind domain.EventType, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	id := uuid.New()
	if kind == domain.PickupAuthorized {
		id = PickupAuthorizationEventID(state.ID, state.AssignmentID)
	}
	envelope := events.Envelope{EventID: id.String(), EventType: string(kind), EventVersion: 1, OccurredAt: at.UTC(), Producer: "order-service", AggregateID: state.ID.String(), AggregateVersion: state.Version, OrderID: state.ID.String(), PartitionKey: state.ID.String(), CorrelationID: state.CorrelationID, CausationID: causation, Payload: body}
	raw, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	if _, _, err := events.Decode(raw); err != nil {
		return fmt.Errorf("validate order event: %w", err)
	}
	if err := q.InsertOutbox(ctx, db.InsertOutboxParams{EventID: id, Topic: events.OrderTopic, PartitionKey: envelope.PartitionKey, AggregateID: state.ID, AggregateVersion: state.Version, Ordinal: ordinal, EventBytes: raw}); err != nil {
		return err
	}
	var step string
	switch kind {
	case domain.RestaurantRequested:
		step = "TICKET"
	case domain.DeliveryRequested:
		step = "DISPATCH"
	case domain.PickupAuthorized:
		step = "PICKUP"
	case domain.KitchenCancellationRequested:
		step = "CANCELLATION"
	default:
		return nil
	}
	return q.OpenSagaStep(ctx, db.OpenSagaStepParams{OrderID: state.ID, Step: step, RequestEventID: id, NextCheckAt: repository.Timestamp(at.Add(30 * time.Second))})
}

func appendDraftEvents(ctx context.Context, q *db.Queries, state domain.State, at time.Time, cause, reason string, kinds []domain.EventType) error {
	for ordinal, kind := range kinds {
		var payload any
		switch kind {
		case domain.DraftExpired, domain.OrderCancelled:
			payload = map[string]any{"reason": reason, "orderVersion": state.Version}
		case domain.ProgressUpdated:
			payload = progressPayload(state, reason)
		default:
			return fmt.Errorf("unsupported draft event %s", kind)
		}
		if err := AppendOutbox(ctx, q, state, at, cause, int32(ordinal), kind, payload); err != nil {
			return err
		}
	}
	return nil
}

func progressPayload(state domain.State, reason string) map[string]any {
	progress := map[string]any{"customerId": state.CustomerID, "orderVersion": state.Version, "orderStatus": state.Status}
	if state.KitchenStatus != "" {
		progress["kitchenStatus"] = state.KitchenStatus
	}
	if state.DeliveryStatus != "" {
		progress["deliveryStatus"] = state.DeliveryStatus
	}
	if reason != "" {
		progress["reason"] = reason
	}
	return progress
}

func summary(row db.Order) domain.OrderSummary {
	return domain.OrderSummary{OrderID: row.ID, Status: domain.Status(row.Status), Version: row.Version, CreatedAt: row.CreatedAt.Time.UTC(), ExpiresAt: row.ExpiresAt.Time.UTC(), KitchenStatus: domain.KitchenStatus(row.KitchenStatus.String), DeliveryStatus: domain.DeliveryStatus(row.DeliveryStatus.String)}
}

func loadDraftData(ctx context.Context, q *db.Queries, row db.Order) (domain.DraftData, error) {
	data := domain.DraftData{Items: []domain.DraftLine{}, RestaurantNote: row.RestaurantNote}
	if row.RestaurantID.Valid {
		id := repository.UUID(row.RestaurantID)
		data.RestaurantID = &id
	}
	items, err := q.ListDraftItems(ctx, row.ID)
	if err != nil {
		return domain.DraftData{}, err
	}
	for _, item := range items {
		line := domain.DraftLine{FoodID: item.FoodID, Quantity: item.Quantity, Note: item.Note}
		if err := json.Unmarshal(item.OptionIds, &line.OptionIDs); err != nil {
			return domain.DraftData{}, err
		}
		data.Items = append(data.Items, line)
	}
	delivery, err := q.GetDraftDelivery(ctx, row.ID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return domain.DraftData{}, err
	}
	if err == nil {
		data.Delivery = &domain.DraftDestination{Method: delivery.Method.String, DestinationID: delivery.DestinationID.String, Instructions: delivery.Instructions}
	}
	return data, nil
}

func saveDraftData(ctx context.Context, q *db.Queries, id uuid.UUID, data domain.DraftData) error {
	if err := q.ClearDraftItems(ctx, id); err != nil {
		return err
	}
	for i, line := range data.Items {
		options, err := json.Marshal(line.OptionIDs)
		if err != nil {
			return err
		}
		if err := q.InsertDraftItem(ctx, db.InsertDraftItemParams{OrderID: id, LineNo: int32(i + 1), FoodID: line.FoodID, Quantity: line.Quantity, Note: line.Note, OptionIds: options}); err != nil {
			return err
		}
	}
	if data.Delivery == nil {
		return q.ClearDraftDelivery(ctx, id)
	}
	return q.SaveDraftDelivery(ctx, db.SaveDraftDeliveryParams{OrderID: id, Method: repository.NullableText(data.Delivery.Method), DestinationID: repository.NullableText(data.Delivery.DestinationID), Instructions: data.Delivery.Instructions})
}

// ReadVersion checks ownership on the primary before disclosing a version.
func (s *Drafts) ReadVersion(ctx context.Context, customerID, id uuid.UUID) (int64, error) {
	var version int64
	err := s.store.ReadSnapshot(ctx, func(q *db.Queries) error {
		row, err := q.GetOwnedOrder(ctx, db.GetOwnedOrderParams{ID: id, CustomerID: customerID})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrOrderNotFound
		}
		version = row.Version
		return err
	})
	return version, err
}
