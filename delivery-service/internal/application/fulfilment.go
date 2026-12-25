package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Fulfilment struct {
	store   *repository.Store
	details *DetailsClient
	clock   Clock
}

func NewFulfilment(store *repository.Store, details *DetailsClient, clock Clock) *Fulfilment {
	if clock == nil {
		clock = databaseClock
	}
	return &Fulfilment{store: store, details: details, clock: clock}
}

func (f *Fulfilment) activeAssignment(ctx context.Context, driver uuid.UUID) (db.GetActiveDriverAssignmentRow, error) {
	var row db.GetActiveDriverAssignmentRow
	err := f.store.WithTx(ctx, func(q *db.Queries) error {
		var err error
		row, err = q.GetActiveDriverAssignment(ctx, driver)
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrDeliveryNotFound
		}
		return err
	})
	return row, err
}

func (f *Fulfilment) Active(ctx context.Context, driver uuid.UUID) (domain.DeliveryView, error) {
	before, err := f.activeAssignment(ctx, driver)
	if err != nil {
		return domain.DeliveryView{}, err
	}
	if f.details == nil {
		return domain.DeliveryView{}, domain.ErrDetailsUnavailable
	}
	details, err := f.details.Fetch(ctx, before.OrderID, before.DeliveryRef)
	if err != nil {
		return domain.DeliveryView{}, err
	}
	// The network read happens without locks. Recheck assignment identity before
	// returning private fields, even if a terminal action raced the HTTP call.
	after, err := f.activeAssignment(ctx, driver)
	if err != nil {
		return domain.DeliveryView{}, err
	}
	if after.AssignmentID != before.AssignmentID || after.DeliveryRef != before.DeliveryRef || after.OrderID != before.OrderID {
		return domain.DeliveryView{}, domain.ErrDeliveryNotFound
	}
	return domain.DeliveryView{DeliveryID: after.DeliveryID, OrderID: after.OrderID, AssignmentID: after.AssignmentID, DriverID: after.DriverID, Status: after.Status, Version: after.Version, PickupID: after.PickupID, PickupZone: after.PickupZone, DestinationZone: after.DestinationZone, DestinationID: details.DestinationID, Instructions: details.Instructions, PickupAuthorized: after.PickupAuthorized}, nil
}

func (f *Fulfilment) Action(ctx context.Context, driver, deliveryID uuid.UUID, action, reason, key string) (json.RawMessage, error) {
	if action == "fail" && !domain.FailureReasonValid(reason) {
		return nil, domain.ErrInvalidFailureReason
	}
	if action != "fail" && reason != "" {
		return nil, domain.ErrInvalidFailureReason
	}
	key = commandKey("delivery", deliveryID, action, key)
	var result json.RawMessage
	err := f.store.WithTx(ctx, func(q *db.Queries) error {
		delivery, assignment, availability, err := lockAssignedDelivery(ctx, q, driver, deliveryID)
		if err != nil {
			return err
		}
		saved, err := q.GetCommandResult(ctx, db.GetCommandResultParams{ActorID: driver, IdempotencyKey: key})
		if err == nil {
			if saved.TargetKind != "delivery" || saved.TargetID != deliveryID || saved.Action != action || saved.RequestReason != reason {
				return domain.ErrCommandConflict
			}
			result = saved.ResponseBytes
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if assignment.ReleasedAt.Valid || availability.Status != string(domain.Busy) {
			return domain.ErrDeliveryConflict
		}
		permission, err := q.GetPickupPermission(ctx, assignment.ID)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		authorized := err == nil && !permission.RevokedAt.Valid
		next, eventType, err := domain.FulfilmentTransition(delivery.Status, action, authorized)
		if err != nil {
			return err
		}
		now, err := f.clock(ctx, q)
		if err != nil {
			return err
		}
		cause := permission.GrantEventID
		if cause == "" {
			assignmentEvent, err := q.GetDeliveryEventID(ctx, db.GetDeliveryEventIDParams{AggregateID: delivery.ID, AggregateVersion: 2})
			if err != nil {
				return err
			}
			cause = assignmentEvent.String()
		}
		var payload any = domain.DeliveryProgress{DeliveryID: delivery.ID, DriverID: driver, AssignmentID: assignment.ID, DeliveryVersion: delivery.Version + 1}
		if next == "FAILED" {
			payload = domain.DeliveryFailed{DeliveryID: delivery.ID, AssignmentID: &assignment.ID, Stage: delivery.Status, Reason: reason, PickupOccurred: delivery.Status != "DRIVER_ASSIGNED"}
		}
		if err := transitionDelivery(ctx, q, delivery, next, reason, cause, eventType, payload, now); err != nil {
			return err
		}
		terminal := next == "FAILED" || next == "DELIVERED"
		if terminal {
			if err := releaseFulfilment(ctx, q, delivery, assignment, next, reason, now); err != nil {
				return err
			}
		}
		response := domain.DeliveryView{DeliveryID: delivery.ID, OrderID: delivery.OrderID, AssignmentID: assignment.ID, DriverID: driver, Status: next, Version: delivery.Version + 1, PickupAuthorized: authorized && !terminal}
		result, err = json.Marshal(response)
		if err != nil {
			return err
		}
		return q.InsertFulfilmentCommand(ctx, db.InsertFulfilmentCommandParams{ActorID: driver, IdempotencyKey: key, TargetID: deliveryID, Action: action, ResponseBytes: result, RequestReason: reason})
	})
	return result, err
}

func lockAssignedDelivery(ctx context.Context, q *db.Queries, driver, deliveryID uuid.UUID) (db.Delivery, db.Assignment, db.DriverAvailability, error) {
	var assignment db.Assignment
	var availability db.DriverAvailability
	delivery, err := q.LockDelivery(ctx, deliveryID)
	if errors.Is(err, pgx.ErrNoRows) {
		return delivery, assignment, availability, domain.ErrDeliveryNotFound
	}
	if err != nil {
		return delivery, assignment, availability, err
	}
	assignment, err = q.GetAssignmentByDelivery(ctx, deliveryID)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && assignment.DriverID != driver {
		return delivery, assignment, availability, domain.ErrDeliveryNotFound
	}
	if err != nil {
		return delivery, assignment, availability, err
	}
	availability, err = q.LockAvailability(ctx, driver)
	if err != nil {
		return delivery, assignment, availability, err
	}
	assignment, err = q.LockAssignment(ctx, assignment.ID)
	return delivery, assignment, availability, err
}

func releaseFulfilment(ctx context.Context, q *db.Queries, delivery db.Delivery, assignment db.Assignment, next, reason string, now time.Time) error {
	timestamp := repository.Timestamp(now)
	if err := q.RevokePickupPermission(ctx, db.RevokePickupPermissionParams{AssignmentID: assignment.ID, RevokedAt: timestamp}); err != nil {
		return err
	}
	count, err := q.ReleaseAssignment(ctx, db.ReleaseAssignmentParams{AssignmentID: assignment.ID, ReleasedAt: timestamp})
	if err != nil {
		return err
	}
	if count != 1 {
		return domain.ErrDeliveryConflict
	}
	released, err := q.ReleaseAssignedDriver(ctx, db.ReleaseAssignedDriverParams{DriverID: assignment.DriverID, NowAt: timestamp})
	if err != nil {
		return err
	}
	cause, err := q.GetDeliveryEventID(ctx, db.GetDeliveryEventIDParams{AggregateID: delivery.ID, AggregateVersion: delivery.Version + 1})
	if err != nil {
		return err
	}
	if err := appendDriverStatus(ctx, q, released, delivery.CorrelationID, cause.String()); err != nil {
		return err
	}
	if next == "FAILED" && delivery.Status != "DRIVER_ASSIGNED" {
		return q.InsertReview(ctx, db.InsertReviewParams{AssignmentID: assignment.ID, DeliveryID: delivery.ID, Stage: delivery.Status, Reason: reason, CreatedAt: timestamp})
	}
	return nil
}

func (f *Fulfilment) AlertOne(ctx context.Context, target time.Duration) (bool, error) {
	if target <= 0 {
		return false, errors.New("stall target must be positive")
	}
	var changed bool
	var alertID uuid.UUID
	err := f.store.WithTx(ctx, func(q *db.Queries) error {
		now, err := f.clock(ctx, q)
		if err != nil {
			return err
		}
		delivery, err := q.LockStalledDelivery(ctx, repository.Timestamp(now.Add(-target)))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		assignment, err := q.GetAssignmentByDelivery(ctx, delivery.ID)
		if err != nil {
			return err
		}
		now, err = f.clock(ctx, q)
		if err != nil {
			return err
		}
		if assignment.ReleasedAt.Valid || now.Before(assignment.AcceptedAt.Time.Add(target)) {
			return nil
		}
		count, err := q.InsertStallAlert(ctx, db.InsertStallAlertParams{AssignmentID: assignment.ID, AlertedAt: repository.Timestamp(now)})
		changed = count == 1
		alertID = assignment.ID
		return err
	})
	if err != nil {
		return false, fmt.Errorf("record stalled assignment: %w", err)
	}
	if changed {
		slog.WarnContext(ctx, "delivery assignment stalled", "assignmentId", alertID)
	}
	return changed, nil
}

func (f *Fulfilment) RunAlerts(ctx context.Context, target time.Duration) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
		changed, err := f.AlertOne(attempt, target)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "delivery stall check retry scheduled")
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
