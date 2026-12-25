package application

import (
	"context"
	"encoding/json"
	"errors"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (i *Intake) grantPickup(ctx context.Context, q *db.Queries, event events.Envelope) error {
	var grant domain.PickupGrant
	order, err := uuid.Parse(event.OrderID)
	if err != nil || order == uuid.Nil || json.Unmarshal(event.Payload, &grant) != nil || grant.DeliveryID == uuid.Nil || grant.AssignmentID == uuid.Nil {
		return decisionResult("INVALID_PICKUP_GRANT")
	}
	delivery, err := q.LockDelivery(ctx, grant.DeliveryID)
	if errors.Is(err, pgx.ErrNoRows) {
		return decisionResult("ASSIGNMENT_NOT_FOUND")
	}
	if err == nil && (delivery.OrderID != order || delivery.CorrelationID != event.CorrelationID) {
		return decisionResult("PICKUP_GRANT_MISMATCH")
	}
	if err != nil {
		return err
	}
	assignment, err := q.GetAssignmentByDelivery(ctx, delivery.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return decisionResult("ASSIGNMENT_NOT_FOUND")
	}
	if err == nil && (assignment.ID != grant.AssignmentID || assignment.ReleasedAt.Valid) {
		return decisionResult("PICKUP_GRANT_MISMATCH")
	}
	if err != nil {
		return err
	}
	existing, err := q.GetPickupPermission(ctx, assignment.ID)
	if err == nil {
		if existing.RevokedAt.Valid {
			return decisionResult("PICKUP_GRANT_INACTIVE")
		}
		// Repeated logical permission, even with a new envelope ID, cannot
		// replace the original grant or change delivery version.
		return decisionResult("SATISFIED")
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if delivery.Status != "DRIVER_ASSIGNED" {
		return decisionResult("PICKUP_GRANT_INACTIVE")
	}
	now, err := i.clock(ctx, q)
	if err != nil {
		return err
	}
	return q.InsertPickupPermission(ctx, db.InsertPickupPermissionParams{AssignmentID: assignment.ID, GrantEventID: event.EventID, GrantedAt: repository.Timestamp(now)})
}
