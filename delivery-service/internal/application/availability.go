package application

import (
	"context"
	"errors"
	"time"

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

func (a *Availability) Set(ctx context.Context, id uuid.UUID, status domain.AvailabilityStatus) (domain.DriverView, error) {
	if !status.DriverRequested() {
		return domain.DriverView{}, domain.ErrInvalidAvailability
	}
	var result domain.DriverView
	err := a.store.WithTx(ctx, func(q *db.Queries) error {
		row, err := q.LockAvailability(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrDriverNotFound
		}
		if err != nil {
			return err
		}
		if !domain.AvailabilityStatus(row.Status).DriverRequested() {
			return domain.ErrAvailabilityConflict
		}
		if row.Status == string(status) {
			result = driverView(row)
			return nil
		}
		at, err := a.clock(ctx, q)
		if err != nil {
			return err
		}
		var since pgtype.Timestamptz
		if status == domain.Available {
			since = repository.Timestamp(at)
		}
		row, err = q.SetAvailability(ctx, db.SetAvailabilityParams{DriverID: id, ExpectedVersion: row.Version, Status: string(status), AvailableSince: since, UpdatedAt: repository.Timestamp(at)})
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrAvailabilityConflict
		}
		if err != nil {
			return err
		}
		result = driverView(row)
		return nil
	})
	return result, err
}

func driverView(row db.DriverAvailability) domain.DriverView {
	result := domain.DriverView{DriverID: row.DriverID, ZoneID: row.ZoneID, Status: domain.AvailabilityStatus(row.Status), Version: row.Version}
	if row.AvailableSince.Valid {
		since := row.AvailableSince.Time.UTC()
		result.AvailableSince = &since
	}
	return result
}
