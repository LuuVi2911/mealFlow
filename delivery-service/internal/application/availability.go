package application

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

type Clock func(context.Context, *db.Queries) (time.Time, error)

func databaseClock(ctx context.Context, q *db.Queries) (time.Time, error) {
	at, err := q.DatabaseClock(ctx)
	return at.Time.UTC(), err
}

type Availability struct {
	store *repository.Store
	clock Clock
}

func NewAvailability(store *repository.Store, clock Clock) *Availability {
	if clock == nil {
		clock = databaseClock
	}
	return &Availability{store: store, clock: clock}
}

func (a *Availability) Seed(ctx context.Context, drivers []domain.DriverSeed) error {
	return a.store.WithTx(ctx, func(q *db.Queries) error {
		at, err := a.clock(ctx, q)
		if err != nil {
			return err
		}
		for _, driver := range drivers {
			if err := q.SeedDriver(ctx, driver.DriverID); err != nil {
				return err
			}
			if err := q.SeedAvailability(ctx, db.SeedAvailabilityParams{DriverID: driver.DriverID, ZoneID: driver.ZoneID, UpdatedAt: repository.Timestamp(at)}); err != nil {
				return err
			}
		}
		return nil
	})
}

var errReservationChanged = errors.New("driver reservation changed during lock acquisition")

func (a *Availability) Get(ctx context.Context, id uuid.UUID) (domain.DriverView, error) {
	var result domain.DriverView
	err := a.store.WithTx(ctx, func(q *db.Queries) error {
		row, err := q.GetAvailability(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrDriverNotFound
		}
		if err != nil {
			return err
		}
		result = driverView(row)
		return nil
	})
	return result, err
}

func (a *Availability) Set(ctx context.Context, id uuid.UUID, status domain.AvailabilityStatus) (domain.DriverView, error) {
	idempotentCause := uuid.NewString()
	return a.SetFromCommand(ctx, id, status, idempotentCause, idempotentCause)
}

func (a *Availability) SetFromCommand(ctx context.Context, id uuid.UUID, status domain.AvailabilityStatus, correlation, cause string) (domain.DriverView, error) {
	if !status.DriverRequested() {
		return domain.DriverView{}, domain.ErrInvalidAvailability
	}
	for ctx.Err() == nil {
		result, err := a.set(ctx, id, status, correlation, cause)
		if !errors.Is(err, errReservationChanged) {
			return result, err
		}
	}
	return domain.DriverView{}, ctx.Err()
}

func (a *Availability) set(ctx context.Context, id uuid.UUID, status domain.AvailabilityStatus, correlation, cause string) (domain.DriverView, error) {
	var result domain.DriverView
	err := a.store.WithTx(ctx, func(q *db.Queries) error {
		// Resolve the reservation without locking the driver first. Offline while
		// offered must use the same delivery -> driver -> offer order as matching.
		observed, err := q.GetAvailability(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrDriverNotFound
		}
		if err != nil {
			return err
		}
		if observed.Status == string(domain.Offered) && status == domain.Offline {
			row, err := a.revoke(ctx, q, observed)
			if err != nil {
				return err
			}
			result = driverView(row)
			return nil
		}
		row, err := q.LockAvailability(ctx, id)
		if err != nil {
			return err
		}
		if row.Status == string(domain.Offered) && status == domain.Offline {
			return errReservationChanged
		}
		if !domain.AvailabilityStatus(row.Status).DriverRequested() {
			return domain.ErrAvailabilityConflict
		}
		if row.Status == string(status) {
			result = driverView(row)
			return nil
		}
		now, err := a.clock(ctx, q)
		if err != nil {
			return err
		}
		var since pgtype.Timestamptz
		if status == domain.Available {
			since = repository.Timestamp(now)
		}
		row, err = q.SetAvailability(ctx, db.SetAvailabilityParams{DriverID: id, ExpectedVersion: row.Version, Status: string(status), AvailableSince: since, UpdatedAt: repository.Timestamp(now)})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrAvailabilityConflict
		}
		if err != nil {
			return err
		}
		result = driverView(row)
		return appendDriverStatus(ctx, q, row, correlation, cause)
	})
	return result, err
}

func (a *Availability) revoke(ctx context.Context, q *db.Queries, observed db.DriverAvailability) (db.DriverAvailability, error) {
	identity, err := q.GetOffer(ctx, uuid.UUID(observed.CurrentOfferID.Bytes))
	if err != nil {
		return db.DriverAvailability{}, err
	}
	delivery, err := q.LockDelivery(ctx, identity.DeliveryID)
	if err != nil {
		return db.DriverAvailability{}, err
	}
	row, err := q.LockAvailability(ctx, observed.DriverID)
	if err != nil {
		return db.DriverAvailability{}, err
	}
	if row.CurrentOfferID != observed.CurrentOfferID || row.Status != string(domain.Offered) {
		return db.DriverAvailability{}, errReservationChanged
	}
	offer, err := q.LockOffer(ctx, identity.ID)
	if err != nil {
		return db.DriverAvailability{}, err
	}
	now, err := a.clock(ctx, q)
	if err != nil {
		return db.DriverAvailability{}, err
	}
	updated, err := closeOffer(ctx, q, delivery, row, offer, "REVOKED", domain.Offline, now)
	if err != nil {
		return db.DriverAvailability{}, err
	}
	if !now.Before(delivery.DispatchDeadline.Time) {
		if err := expireReservation(ctx, q, delivery, db.DriverAvailability{}, nil, now); err != nil {
			return db.DriverAvailability{}, err
		}
	}
	return updated, nil
}

func driverView(row db.DriverAvailability) domain.DriverView {
	result := domain.DriverView{DriverID: row.DriverID, ZoneID: row.ZoneID, Status: domain.AvailabilityStatus(row.Status), Version: row.Version}
	if row.AvailableSince.Valid {
		since := row.AvailableSince.Time.UTC()
		result.AvailableSince = &since
	}
	return result
}

func appendDriverStatus(ctx context.Context, q *db.Queries, row db.DriverAvailability, correlation, cause string) error {
	id := uuid.New()
	payload, err := json.Marshal(map[string]any{"driverId": row.DriverID, "status": row.Status})
	if err != nil {
		return err
	}
	raw, err := json.Marshal(events.Envelope{
		EventID: id.String(), EventType: "delivery.driver-status-changed", EventVersion: 1,
		OccurredAt: row.UpdatedAt.Time.UTC(), Producer: "delivery-service", AggregateID: row.DriverID.String(),
		AggregateVersion: row.Version, PartitionKey: row.DriverID.String(), CorrelationID: correlation,
		CausationID: cause, Payload: payload,
	})
	if err != nil {
		return err
	}
	if _, _, err := events.Decode(raw); err != nil {
		return err
	}
	return q.InsertDriverStatus(ctx, db.InsertDriverStatusParams{
		EventID: id, PartitionKey: row.DriverID.String(), AggregateID: row.DriverID,
		AggregateVersion: row.Version, EventBytes: raw, CreatedAt: row.UpdatedAt,
	})
}
