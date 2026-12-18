// Package fixtures creates ephemeral signed JWTs for contract and downstream tests.
package fixtures

import (
	"crypto/ed25519"
	"crypto/rand"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

type Set struct {
	PublicKey     ed25519.PublicKey
	Subject       string
	Valid         string
	Expired       string
	WrongAudience string
	WrongIssuer   string
	privateKey    ed25519.PrivateKey
	now           time.Time
}

func New(now time.Time) (*Set, error) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	set := &Set{PublicKey: public, Subject: uuid.NewString(), privateKey: private, now: now}
	set.Valid, err = set.Issue(set.Subject, auth.Customer)
	if err != nil {
		return nil, err
	}
	claims := set.claims(set.Subject, auth.Customer)
	claims.IssuedAt = jwt.NewNumericDate(now.Add(-auth.Lifetime))
	claims.ExpiresAt = jwt.NewNumericDate(now)
	set.Expired, err = set.Sign(claims)
	if err != nil {
		return nil, err
	}
	claims = set.claims(set.Subject, auth.Customer)
	claims.Audience = jwt.ClaimStrings{"wrong-audience"}
	set.WrongAudience, err = set.Sign(claims)
	if err != nil {
		return nil, err
	}
	claims = set.claims(set.Subject, auth.Customer)
	claims.Issuer = "wrong-issuer"
	set.WrongIssuer, err = set.Sign(claims)
	if err != nil {
		return nil, err
	}
	return set, nil
}
func (s *Set) claims(subject, role string) auth.Claims {
	return auth.Claims{Role: role, RegisteredClaims: jwt.RegisteredClaims{
		Subject: subject, Issuer: auth.Issuer, Audience: jwt.ClaimStrings{auth.Audience},
		IssuedAt: jwt.NewNumericDate(s.now), ExpiresAt: jwt.NewNumericDate(s.now.Add(auth.Lifetime)),
	}}
}
func (s *Set) Issue(subject, role string) (string, error) { return s.Sign(s.claims(subject, role)) }
func (s *Set) Sign(claims auth.Claims) (string, error) {
	return jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims).SignedString(s.privateKey)
}
