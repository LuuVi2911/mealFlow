package application

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/LuuVi2911/mealFlow/user-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/user-service/internal/repository"
	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

type RegisterInput struct {
	Email           string
	Password        string
	InvitationToken string
	RequestID       string
	CorrelationID   string
}

type Registration struct{ store *repository.Store }

func NewRegistration(store *repository.Store) *Registration { return &Registration{store: store} }

func (r *Registration) Register(ctx context.Context, input RegisterInput) (domain.User, error) {
	email, err := domain.NormalizeEmail(input.Email)
	if err != nil {
		return domain.User{}, err
	}
	if err := domain.ValidatePassword(input.Password); err != nil {
		return domain.User{}, err
	}
	if len(input.InvitationToken) > 1024 {
		return domain.User{}, domain.ErrInvalidInput
	}
	// Password hashing is deliberately outside the transaction and invitation row lock.
	hash, err := bcrypt.GenerateFromPassword([]byte(input.Password), bcrypt.DefaultCost)
	if err != nil {
		return domain.User{}, fmt.Errorf("hash password: %w", err)
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return domain.User{}, err
	}
	eventID, err := uuid.NewRandom()
	if err != nil {
		return domain.User{}, err
	}
	requestID := input.RequestID
	if requestID == "" {
		commandID, err := uuid.NewRandom()
		if err != nil {
			return domain.User{}, err
		}
		requestID = commandID.String()
	}
	correlationID := input.CorrelationID
	if correlationID == "" {
		correlationID = requestID
	}

	var user domain.User
	role := domain.Customer
	err = r.store.WithRegistration(ctx, func(tx *repository.RegistrationTx) error {
		if input.InvitationToken != "" {
			digest := sha256.Sum256([]byte(input.InvitationToken))
			var err error
			id, role, err = tx.ClaimInvitation(ctx, digest[:])
			if err != nil {
				return err
			}
		}
		var err error
		user, err = tx.CreateUser(ctx, id, email, string(hash), role)
		if err != nil {
			return err
		}
		raw, err := registrationEvent(user, eventID, requestID, correlationID)
		if err != nil {
			return err
		}
		return tx.InsertEvent(ctx, eventID, user.ID, events.UserTopic, raw)
	})
	if err != nil {
		return domain.User{}, err
	}
	return user, nil
}

func registrationEvent(user domain.User, eventID uuid.UUID, requestID, correlationID string) ([]byte, error) {
	payload, err := json.Marshal(struct {
		UserID string      `json:"userId"`
		Role   domain.Role `json:"role"`
	}{user.ID.String(), user.Role})
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(events.Envelope{
		EventID: eventID.String(), EventType: "user.registered", EventVersion: 1, OccurredAt: user.CreatedAt.UTC(),
		Producer: "user-service", AggregateID: user.ID.String(), AggregateVersion: 1, PartitionKey: user.ID.String(),
		CausationID: requestID, CorrelationID: correlationID, Payload: payload,
	})
	if err != nil {
		return nil, err
	}
	if _, _, err := events.Decode(raw); err != nil {
		return nil, fmt.Errorf("validate registration event: %w", err)
	}
	return raw, nil
}
