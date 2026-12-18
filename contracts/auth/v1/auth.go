// Package auth defines the shared MealFlow JWT verification contract.
// Only User Service has signing material. Verifiers receive an Ed25519 public key.
package auth

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

const (
	Issuer          = "mealflow-user"
	Audience        = "mealflow-api"
	Lifetime        = 15 * time.Minute
	Customer        = "CUSTOMER"
	RestaurantOwner = "RESTAURANT_OWNER"
	Driver          = "DRIVER"
)

var ErrInvalidToken = errors.New("invalid access token")

type Claims struct {
	jwt.RegisteredClaims
	Role string `json:"role"`
}

type Verifier struct {
	key ed25519.PublicKey
	now func() time.Time
}

func NewVerifier(publicKey ed25519.PublicKey, now func() time.Time) (*Verifier, error) {
	if len(publicKey) != ed25519.PublicKeySize {
		return nil, errors.New("invalid Ed25519 verification key")
	}
	if now == nil {
		now = time.Now
	}
	return &Verifier{key: append(ed25519.PublicKey(nil), publicKey...), now: now}, nil
}

func (v *Verifier) Verify(raw string) (Claims, error) {
	var claims Claims
	token, err := jwt.ParseWithClaims(raw, &claims, func(t *jwt.Token) (any, error) {
		if t.Method != jwt.SigningMethodEdDSA {
			return nil, ErrInvalidToken
		}
		return v.key, nil
	}, jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}),
		jwt.WithIssuer(Issuer), jwt.WithAudience(Audience), jwt.WithExpirationRequired(), jwt.WithIssuedAt(), jwt.WithTimeFunc(v.now))
	if err != nil || token == nil || !token.Valid {
		return Claims{}, ErrInvalidToken
	}
	id, err := uuid.Parse(claims.Subject)
	if err != nil || id == uuid.Nil || claims.IssuedAt == nil || claims.ExpiresAt == nil ||
		!claims.ExpiresAt.After(claims.IssuedAt.Time) || claims.ExpiresAt.Sub(claims.IssuedAt.Time) > Lifetime {
		return Claims{}, ErrInvalidToken
	}
	switch claims.Role {
	case Customer, RestaurantOwner, Driver:
		return claims, nil
	default:
		return Claims{}, ErrInvalidToken
	}
}

func LoadPublicKey(path string) (ed25519.PublicKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("read JWT public key")
	}
	block, rest := pem.Decode(raw)
	if block == nil || block.Type != "PUBLIC KEY" || len(rest) != 0 {
		return nil, errors.New("JWT public key must be a PEM public key")
	}
	value, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, errors.New("parse JWT public key")
	}
	key, ok := value.(ed25519.PublicKey)
	if !ok {
		return nil, errors.New("JWT public key must use Ed25519")
	}
	return key, nil
}
