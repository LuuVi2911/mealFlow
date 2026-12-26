package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const matchRetry = 500 * time.Millisecond

type matchResult uint8

const (
	noWork matchResult = iota
	rescheduled
	offered
)

type Matcher struct {
	store *repository.Store
	clock Clock
}

func NewMatcher(store *repository.Store, clock Clock) *Matcher {
	if clock == nil {
		clock = databaseClock
	}
	return &Matcher{store: store, clock: clock}
}

// MatchOne processes at most one waiting delivery. The caller never holds a
// transaction while waiting for a driver response or publishing to Kafka.
func (m *Matcher) MatchOne(ctx context.Context) (bool, error) {
	result, err := m.matchOne(ctx)
	return result == offered, err
}

func (m *Matcher) matchOne(ctx context.Context) (matchResult, error) {
	result := noWork
	err := m.store.WithTx(ctx, func(q *db.Queries) error {
		now, err := m.clock(ctx, q)
		if err != nil {
			return err
		}
		delivery, err := q.LockDueDelivery(ctx, repository.Timestamp(now))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		now, err = m.clock(ctx, q)
		if err != nil {
			return err
		}
		if !now.Before(delivery.DispatchDeadline.Time) || now.Before(delivery.NextMatchAt.Time) {
			return nil
		}
		// Recheck the separate offer table after taking the delivery lock. A
		// concurrent reservation can commit after the selection snapshot started.
		pending, err := q.HasPendingOffer(ctx, delivery.ID)
		if err != nil || pending {
			return err
		}
		driver, err := q.LockEligibleDriver(ctx, db.LockEligibleDriverParams{ZoneID: delivery.PickupZone, DeliveryID: delivery.ID, RoundNo: delivery.RoundNo})
		if errors.Is(err, pgx.ErrNoRows) {
			result, err = m.backoff(ctx, q, delivery)
			return err
		}
		if err != nil {
			return err
		}
		now, err = m.clock(ctx, q)
		if err != nil {
			return err
		}
		if !now.Before(delivery.DispatchDeadline.Time) {
			return nil
		}
		if err := reserveOffer(ctx, q, delivery, driver.DriverID, now.UTC()); err != nil {
			return err
		}
		result = offered
		return nil
	})
	if err != nil {
		return noWork, fmt.Errorf("match delivery: %w", err)
	}
	return result, nil
}

func (m *Matcher) backoff(ctx context.Context, q *db.Queries, delivery db.Delivery) (matchResult, error) {
	now, err := m.clock(ctx, q)
	if err != nil {
		return noWork, err
	}
	if !now.Before(delivery.DispatchDeadline.Time) {
		return noWork, nil
	}
	round := delivery.RoundNo
	// Ordinary MVCC reads can see a temporarily locked AVAILABLE driver. Keep
	// the same round in that case, so contention cannot exhaust the pool.
	untried, err := q.HasUntriedCandidate(ctx, db.HasUntriedCandidateParams{ZoneID: delivery.PickupZone, DeliveryID: delivery.ID, RoundNo: round})
	if err != nil {
		return noWork, err
	}
	if !untried {
		attempted, err := q.HasRoundOffers(ctx, db.HasRoundOffersParams{DeliveryID: delivery.ID, RoundNo: round})
		if err != nil {
			return noWork, err
		}
		if attempted {
			round++
		}
	}
	next := now.Add(matchRetry)
	if delivery.DispatchDeadline.Time.Before(next) {
		next = delivery.DispatchDeadline.Time
	}
	if err := q.ScheduleMatch(ctx, db.ScheduleMatchParams{NextMatchAt: repository.Timestamp(next), RoundNo: round, DeliveryID: delivery.ID}); err != nil {
		return noWork, err
	}
	return rescheduled, nil
}

func reserveOffer(ctx context.Context, q *db.Queries, delivery db.Delivery, driver uuid.UUID, now time.Time) error {
	expires := now.Add(domain.OfferLifetime)
	if delivery.DispatchDeadline.Time.Before(expires) {
		expires = delivery.DispatchDeadline.Time.UTC()
	}
	offer, err := q.InsertOffer(ctx, db.InsertOfferParams{ID: uuid.New(), DeliveryID: delivery.ID, DriverID: driver, RoundNo: delivery.RoundNo, ReservedAt: repository.Timestamp(now), ExpiresAt: repository.Timestamp(expires)})
	if err != nil {
		return err
	}
	reserved, err := q.ReserveDriver(ctx, db.ReserveDriverParams{DriverID: driver, OfferID: pgtype.UUID{Bytes: offer.ID, Valid: true}, UpdatedAt: repository.Timestamp(now)})
	if err != nil {
		return err
	}
	payload, err := json.Marshal(domain.OfferCreated{OfferID: offer.ID, DriverID: driver, PickupZone: delivery.PickupZone, DestinationZone: delivery.DestinationZone, ExpiresAt: expires})
	if err != nil {
		return err
	}
	eventID := uuid.New()
	raw, err := json.Marshal(events.Envelope{EventID: eventID.String(), EventType: "delivery.offer-created", EventVersion: 1, OccurredAt: now, Producer: "delivery-service", AggregateID: offer.ID.String(), AggregateVersion: offer.Version, OrderID: delivery.OrderID.String(), PartitionKey: delivery.OrderID.String(), CorrelationID: delivery.CorrelationID, CausationID: delivery.RequestEventID, Payload: payload})
	if err != nil {
		return err
	}
	if _, _, err := events.Decode(raw); err != nil {
		return err
	}
	if err := appendDriverStatus(ctx, q, reserved, delivery.CorrelationID, eventID.String()); err != nil {
		return err
	}
	return q.InsertOfferEvent(ctx, db.InsertOfferEventParams{EventID: eventID, PartitionKey: delivery.OrderID.String(), AggregateID: offer.ID, OrderID: pgtype.UUID{Bytes: delivery.OrderID, Valid: true}, AggregateVersion: offer.Version, EventBytes: raw, CreatedAt: repository.Timestamp(now)})
}

func (m *Matcher) Run(ctx context.Context) error {
	const maxReschedules = 16
	deferred := 0
	ticker := time.NewTicker(matchRetry)
	defer ticker.Stop()
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
		result, err := m.matchOne(attempt)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "delivery matching retry scheduled")
		}
		if result == offered {
			deferred = 0
			continue
		}
		// A rescheduled row is no longer due. Give other zones a turn before
		// sleeping, but bound the scan when every zone lacks drivers.
		deferred++
		if result == rescheduled && deferred < maxReschedules {
			continue
		}
		deferred = 0
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}
