package domain

import (
	"errors"
	"net/mail"
	"strings"
	"time"

	"github.com/google/uuid"
)

type Role string

const (
	Customer        Role = "CUSTOMER"
	RestaurantOwner Role = "RESTAURANT_OWNER"
	Driver          Role = "DRIVER"
)

var (
	ErrInvalidInput      = errors.New("invalid registration input")
	ErrEmailConflict     = errors.New("email already registered")
	ErrInvalidInvitation = errors.New("invalid invitation")
)

type User struct {
	ID        uuid.UUID `json:"id"`
	Email     string    `json:"email"`
	Role      Role      `json:"role"`
	CreatedAt time.Time `json:"createdAt"`
}

func NormalizeEmail(input string) (string, error) {
	email := strings.ToLower(strings.TrimSpace(input))
	address, err := mail.ParseAddress(email)
	if err != nil || address.Address != email || len(email) > 254 {
		return "", ErrInvalidInput
	}
	return email, nil
}

func ValidatePassword(password string) error {
	// bcrypt has a hard 72-byte input limit. Keep the public contract within it.
	if len(password) < 8 || len(password) > 72 {
		return ErrInvalidInput
	}
	return nil
}

var ErrBadCredentials = errors.New("invalid credentials")

type Credentials struct {
	ID           uuid.UUID
	Role         Role
	PasswordHash string
}
