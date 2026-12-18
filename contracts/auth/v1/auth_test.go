package auth_test

import (
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/contracts/auth/v1/fixtures"
	"github.com/golang-jwt/jwt/v5"
)

func TestJWTFixtures(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	set, err := fixtures.New(now)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(set.PublicKey, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	claims, err := verifier.Verify(set.Valid)
	if err != nil || claims.Subject != set.Subject || claims.Role != auth.Customer {
		t.Fatalf("valid fixture: %v", err)
	}
	forged, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(set.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	invalidRole, err := set.Issue(set.Subject, "ADMIN")
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{set.Expired, set.WrongAudience, set.WrongIssuer, forged, invalidRole, "not-a-token"} {
		if _, err := verifier.Verify(raw); err == nil {
			t.Fatal("accepted invalid token")
		}
	}
}
