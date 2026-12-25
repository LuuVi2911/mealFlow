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

type Consent struct {
	store *repository.Store
	clock Clock
}

func NewConsent(store *repository.Store, clock Clock) *Consent {
	if clock == nil {
		clock = databaseClock
	}
	return &Consent{store: store, clock: clock}
}

func (c *Consent) List(ctx context.Context, driver uuid.UUID) ([]domain.OfferCreated, error) {
	result := make([]domain.OfferCreated, 0)
	err := c.store.WithTx(ctx, func(q *db.Queries) error {
		now, err := c.clock(ctx, q)
		if err != nil {
			return err
		}
		rows, err := q.ListLiveOffers(ctx, db.ListLiveOffersParams{DriverID: driver, NowAt: repository.Timestamp(now)})
		if err != nil {
			return err
		}
		for _, row := range rows {
			result = append(result, domain.OfferCreated{OfferID: row.OfferID, DriverID: row.DriverID, PickupZone: row.PickupZone, DestinationZone: row.DestinationZone, ExpiresAt: row.ExpiresAt.Time.UTC()})
		}
		return nil
	})
	return result, err
}

func commandKey(kind string, id uuid.UUID, action, key string) string {
	if key != "" {
		return "provided:" + key
	}
	return kind + ":" + id.String() + ":" + action
}

func (c *Consent) Decide(ctx context.Context, driver, offerID uuid.UUID, action, key string) (json.RawMessage, error) {
	if action != "accept" && action != "decline" {
		return nil, domain.ErrOfferConflict
	}
	key = commandKey("offer", offerID, action, key)
	var result json.RawMessage
	var late bool
	err := c.store.WithTx(ctx, func(q *db.Queries) error {
		identity, err := q.GetOffer(ctx, offerID)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && identity.DriverID != driver {
			return domain.ErrOfferNotFound
		}
		if err != nil {
			return err
		}
		delivery, err := q.LockDelivery(ctx, identity.DeliveryID)
		if err != nil {
			return err
		}
		availability, err := q.LockAvailability(ctx, driver)
		if err != nil {
			return err
		}
		offer, err := q.LockOffer(ctx, offerID)
		if err != nil {
			return err
		}
		saved, err := q.GetCommandResult(ctx, db.GetCommandResultParams{ActorID: driver, IdempotencyKey: key})
		if err == nil {
			if saved.TargetKind != "offer" || saved.TargetID != offerID || saved.Action != action {
				return domain.ErrCommandConflict
			}
			result = saved.ResponseBytes
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if !liveReservation(delivery, availability, offer) {
			return domain.ErrOfferConflict
		}
		now, err := c.clock(ctx, q)
		if err != nil {
			return err
		}
		if !now.Before(delivery.DispatchDeadline.Time) || !now.Before(offer.ExpiresAt.Time) {
			late = true
			return expireReservation(ctx, q, delivery, availability, &offer, now)
		}
		response := domain.OfferDecision{OfferID: offerID, DeliveryID: delivery.ID}
		if action == "accept" {
			assignment, err := acceptOffer(ctx, q, delivery, availability, offer, now)
			if err != nil {
				return err
			}
			response.Status = "ACCEPTED"
			response.AssignmentID = &assignment
		} else {
			if _, err := closeOffer(ctx, q, delivery, availability, offer, "DECLINED", domain.Available, now); err != nil {
				return err
			}
			response.Status = "DECLINED"
		}
		result, err = json.Marshal(response)
		if err != nil {
			return err
		}
		return q.InsertCommandResult(ctx, db.InsertCommandResultParams{ActorID: driver, IdempotencyKey: key, TargetKind: "offer", TargetID: offerID, Action: action, ResponseBytes: result})
	})
	if err != nil {
		return nil, err
	}
	if late {
		return nil, domain.ErrOfferConflict
	}
	return result, nil
}

func liveReservation(delivery db.Delivery, availability db.DriverAvailability, offer db.DeliveryOffer) bool {
	return delivery.Status == "WAITING_FOR_DRIVER" && offer.DeliveryID == delivery.ID && offer.DriverID == availability.DriverID && offer.Status == "PENDING" && availability.Status == string(domain.Offered) && availability.CurrentOfferID.Valid && availability.CurrentOfferID.Bytes == offer.ID
}

func closeOffer(ctx context.Context, q *db.Queries, delivery db.Delivery, availability db.DriverAvailability, offer db.DeliveryOffer, status string, driverStatus domain.AvailabilityStatus, now time.Time) (db.DriverAvailability, error) {
	if !liveReservation(delivery, availability, offer) {
		return db.DriverAvailability{}, domain.ErrOfferConflict
	}
	count, err := q.ChangeOfferStatus(ctx, db.ChangeOfferStatusParams{Status: status, OfferID: offer.ID})
	if err != nil {
		return db.DriverAvailability{}, err
	}
	if count != 1 {
		return db.DriverAvailability{}, domain.ErrOfferConflict
	}
	var since pgtype.Timestamptz
	if driverStatus == domain.Available {
		since = repository.Timestamp(now)
	}
	updated, err := q.CloseReservation(ctx, db.CloseReservationParams{Status: string(driverStatus), AvailableSince: since, UpdatedAt: repository.Timestamp(now), DriverID: availability.DriverID, OfferID: availability.CurrentOfferID})
	if err != nil {
		return db.DriverAvailability{}, err
	}
	cause, err := q.GetOfferEventID(ctx, offer.ID)
	if err != nil {
		return db.DriverAvailability{}, err
	}
	if err := appendDriverStatus(ctx, q, updated, delivery.CorrelationID, cause.String()); err != nil {
		return db.DriverAvailability{}, err
	}
	if driverStatus != domain.Busy {
		err = q.ScheduleMatch(ctx, db.ScheduleMatchParams{NextMatchAt: repository.Timestamp(now), RoundNo: delivery.RoundNo, DeliveryID: delivery.ID})
	}
	return updated, err
}

func acceptOffer(ctx context.Context, q *db.Queries, delivery db.Delivery, availability db.DriverAvailability, offer db.DeliveryOffer, now time.Time) (uuid.UUID, error) {
	if _, err := closeOffer(ctx, q, delivery, availability, offer, "ACCEPTED", domain.Busy, now); err != nil {
		return uuid.Nil, err
	}
	assignment, err := q.InsertAssignment(ctx, db.InsertAssignmentParams{ID: uuid.New(), DeliveryID: delivery.ID, DriverID: offer.DriverID, OfferID: offer.ID, AcceptedAt: repository.Timestamp(now)})
	if err != nil {
		return uuid.Nil, err
	}
	if err := q.WakePickupGrants(ctx, repository.NullableText(delivery.OrderID.String())); err != nil {
		return uuid.Nil, err
	}
	cause, err := q.GetOfferEventID(ctx, offer.ID)
	if err != nil {
		return uuid.Nil, err
	}
	err = transitionDelivery(ctx, q, delivery, "DRIVER_ASSIGNED", "", cause.String(), "delivery.driver-assigned", domain.DriverAssigned{DeliveryID: delivery.ID, DriverID: offer.DriverID, AssignmentID: assignment.ID}, now)
	return assignment.ID, err
}

func transitionDelivery(ctx context.Context, q *db.Queries, delivery db.Delivery, status, reason, cause, eventType string, payload any, now time.Time) error {
	updated, err := q.TransitionDelivery(ctx, db.TransitionDeliveryParams{Status: status, DeliveryID: delivery.ID, ExpectedStatus: delivery.Status, ExpectedVersion: delivery.Version})
	if err != nil {
		return err
	}
	if err := q.InsertDeliveryHistory(ctx, db.InsertDeliveryHistoryParams{DeliveryID: updated.ID, Version: updated.Version, Status: status, CauseEventID: cause, Reason: reason, OccurredAt: repository.Timestamp(now)}); err != nil {
		return err
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	eventID := uuid.New()
	raw, err := json.Marshal(events.Envelope{EventID: eventID.String(), EventType: eventType, EventVersion: 1, OccurredAt: now.UTC(), Producer: "delivery-service", AggregateID: updated.ID.String(), AggregateVersion: updated.Version, OrderID: updated.OrderID.String(), PartitionKey: updated.OrderID.String(), CorrelationID: updated.CorrelationID, CausationID: cause, Payload: data})
	if err != nil {
		return err
	}
	if _, _, err := events.Decode(raw); err != nil {
		return err
	}
	return q.InsertDeliveryEvent(ctx, db.InsertDeliveryEventParams{EventID: eventID, PartitionKey: updated.OrderID.String(), AggregateID: updated.ID, OrderID: pgtype.UUID{Bytes: updated.OrderID, Valid: true}, AggregateVersion: updated.Version, EventBytes: raw, CreatedAt: repository.Timestamp(now)})
}

func expireReservation(ctx context.Context, q *db.Queries, delivery db.Delivery, availability db.DriverAvailability, offer *db.DeliveryOffer, now time.Time) error {
	if !now.Before(delivery.DispatchDeadline.Time) {
		if offer != nil {
			if _, err := closeOffer(ctx, q, delivery, availability, *offer, "REVOKED", domain.Available, now); err != nil {
				return err
			}
		}
		return transitionDelivery(ctx, q, delivery, "FAILED", "NO_DRIVER", delivery.RequestEventID, "delivery.failed", domain.DeliveryFailed{DeliveryID: delivery.ID, Stage: "WAITING_FOR_DRIVER", Reason: "NO_DRIVER"}, now)
	}
	if offer != nil && !now.Before(offer.ExpiresAt.Time) {
		_, err := closeOffer(ctx, q, delivery, availability, *offer, "EXPIRED", domain.Available, now)
		return err
	}
	return nil
}

func (c *Consent) ExpireOne(ctx context.Context) (bool, error) {
	changed := false
	err := c.store.WithTx(ctx, func(q *db.Queries) error {
		now, err := c.clock(ctx, q)
		if err != nil {
			return err
		}
		delivery, err := q.LockDueWaitingDelivery(ctx, repository.Timestamp(now))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		pending, err := q.GetPendingOffer(ctx, delivery.ID)
		var offer *db.DeliveryOffer
		var availability db.DriverAvailability
		if err == nil {
			availability, err = q.LockAvailability(ctx, pending.DriverID)
			if err != nil {
				return err
			}
			pending, err = q.LockOffer(ctx, pending.ID)
			if err != nil {
				return err
			}
			offer = &pending
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		now, err = c.clock(ctx, q)
		if err != nil {
			return err
		}
		if now.Before(delivery.DispatchDeadline.Time) && (offer == nil || now.Before(offer.ExpiresAt.Time)) {
			return nil
		}
		if err := expireReservation(ctx, q, delivery, availability, offer, now); err != nil {
			return err
		}
		changed = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("expire delivery offer: %w", err)
	}
	return changed, nil
}

func (c *Consent) Run(ctx context.Context) error {
	ticker := time.NewTicker(matchRetry)
	defer ticker.Stop()
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
		changed, err := c.ExpireOne(attempt)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "delivery expiry retry scheduled")
		}
		if changed {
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
