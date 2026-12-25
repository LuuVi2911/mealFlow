package application

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	recovery "github.com/LuuVi2911/mealFlow/contracts/recovery/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const sagaInterval = 30 * time.Second

type SagaWorker struct {
	drafts *Drafts
	inbox  *Inbox
	client *QuoteClient
}

func NewSagaWorker(drafts *Drafts, inbox *Inbox, client *QuoteClient) *SagaWorker {
	return &SagaWorker{drafts: drafts, inbox: inbox, client: client}
}

func (w *SagaWorker) RunOnce(ctx context.Context) (bool, error) {
	var claim db.OrderSaga
	err := w.drafts.store.WithTx(ctx, func(q *db.Queries) error {
		at, err := w.drafts.clock(ctx, q)
		if err != nil {
			return err
		}
		claim, err = q.ClaimSagaStep(ctx, db.ClaimSagaStepParams{
			ConsumerName: w.inbox.name, NowAt: repository.Timestamp(at),
			LeaseToken: repository.NullableUUID(uuid.New()), LeaseUntil: repository.Timestamp(at.Add(10 * time.Second)),
		})
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	response := w.lookup(ctx, claim)
	return true, w.finish(ctx, claim, response)
}

func (w *SagaWorker) lookup(ctx context.Context, claim db.OrderSaga) recovery.Response {
	endpoint, path := w.client.restaurant, "/internal/restaurants/orders/"
	if claim.Participant.String == "delivery-service" {
		endpoint, path = w.client.delivery, "/internal/delivery/orders/"
	}
	target := *endpoint.base
	target.Path = path + claim.OrderID.String() + "/recovery/" + claim.RequestEventID.String()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return recovery.Response{}
	}
	req.Header.Set("Authorization", "Bearer "+endpoint.token)
	req.Header.Set("X-Request-ID", uuid.NewString())
	resp, err := w.client.http.Do(req)
	if err != nil {
		return recovery.Response{}
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxInternalResponse+1))
	var result recovery.Response
	if err != nil || len(raw) > maxInternalResponse || resp.StatusCode != http.StatusOK ||
		json.Unmarshal(raw, &result) != nil || result.OrderID != claim.OrderID || result.RequestID != claim.RequestEventID.String() {
		return recovery.Response{}
	}
	return result
}

func (w *SagaWorker) finish(ctx context.Context, claim db.OrderSaga, response recovery.Response) error {
	return w.drafts.store.WithTransaction(ctx, func(tx pgx.Tx) error {
		q := db.New(tx)
		row, err := q.LockOrder(ctx, claim.OrderID)
		if err != nil {
			return err
		}
		current, err := q.LockSagaStep(ctx, db.LockSagaStepParams{OrderID: claim.OrderID, Step: claim.Step, RequestEventID: claim.RequestEventID})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		at, err := w.drafts.clock(ctx, q)
		if err != nil {
			return err
		}
		if current.LeaseToken != claim.LeaseToken || !at.Before(current.LeaseUntil.Time) {
			return nil
		}
		request, err := q.GetSagaRequest(ctx, db.GetSagaRequestParams{EventID: claim.RequestEventID, AggregateID: row.ID})
		if err != nil {
			return err
		}
		original, route, err := events.Decode(request.EventBytes)
		if err != nil || route.Consumer != claim.Participant.String || original.OrderID != row.ID.String() || original.EventID != claim.RequestEventID.String() || original.CorrelationID != row.CorrelationID {
			return errors.New("invalid saga request")
		}
		next := db.FinishSagaCheckParams{OrderID: row.ID, Step: claim.Step, RequestEventID: claim.RequestEventID,
			LeaseToken: claim.LeaseToken, State: "WAITING", Attempts: claim.Attempts + 1, NextCheckAt: repository.Timestamp(at.Add(sagaInterval))}
		switch response.State {
		case recovery.Absent:
			if len(response.Outcomes) == 0 && request.PublishedAt.Valid && next.Attempts < 5 && claim.Step != "PREPARATION" && claim.Step != "READINESS" {
				if err := q.RepublishSagaRequest(ctx, db.RepublishSagaRequestParams{EventID: claim.RequestEventID, AggregateID: row.ID}); err != nil {
					return err
				}
			}
		case recovery.Quarantined:
			next.State = "ESCALATED"
		case recovery.Pending, recovery.Applied:
			if err := w.applyOutcomes(ctx, tx, claim, response.Outcomes); err != nil {
				return err
			}
			if response.State == recovery.Pending {
				next.Attempts = 0
			}
			if response.State == recovery.Applied && claim.Step == "PICKUP" {
				return q.ResolveSagaStep(ctx, db.ResolveSagaStepParams{OrderID: row.ID, Step: claim.Step, ResolutionEventID: repository.NullableText(claim.RequestEventID.String())})
			}
		}
		if next.Attempts >= 5 {
			next.State = "ESCALATED"
		}
		return q.FinishSagaCheck(ctx, next)
	})
}

func (w *SagaWorker) applyOutcomes(ctx context.Context, tx pgx.Tx, claim db.OrderSaga, outcomes [][]byte) error {
	q := db.New(tx)
	for _, raw := range outcomes {
		event, route, err := events.Decode(raw)
		if err != nil || event.OrderID != claim.OrderID.String() || event.Producer != claim.Participant.String {
			return errors.New("invalid saga outcome")
		}
		if event.EventType == "restaurant.ticket-created" {
			continue
		}
		if !orderWorkflowEvent(event, route) {
			return errors.New("unexpected saga outcome")
		}
		fresh, err := w.inbox.claim(ctx, q, event.EventID, raw)
		if err != nil {
			return err
		}
		if !fresh {
			continue
		}
		outcome, err := w.inbox.runHandler(ctx, tx, event)
		if err != nil {
			return err
		}
		if outcome.kind != outcomeApplied {
			return errors.New("unresolved saga outcome")
		}
	}
	return nil
}

func (w *SagaWorker) Run(ctx context.Context) error {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		work, cancel := context.WithTimeout(ctx, 3*time.Second)
		handled, err := w.RunOnce(work)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("order saga recovery unavailable")
		}
		if err == nil && handled {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}
