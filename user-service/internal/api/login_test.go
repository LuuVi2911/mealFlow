package api_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/user-service/internal/api"
	"github.com/LuuVi2911/mealFlow/user-service/internal/application"
	"github.com/LuuVi2911/mealFlow/user-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/user-service/internal/testutil"
)

func TestLoginJWT(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db := testutil.NewDatabase(t, ctx)
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	login, err := application.NewLogin(db.Store, private, clock)
	if err != nil {
		t.Fatal(err)
	}
	router := api.NewRouter(application.NewRegistration(db.Store), login, db.Store.Ready)
	call := func(path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req-login")
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		if response.Code != want {
			t.Fatalf("%s: status %d want %d", path, response.Code, want)
		}
		return response
	}
	registered := call("/auth/register", `{"email":"login@example.test","password":"demo-password"}`, 201)
	var user domain.User
	if err := json.Unmarshal(registered.Body.Bytes(), &user); err != nil {
		t.Fatal(err)
	}
	response := call("/auth/login", `{"email":" LOGIN@example.test ","password":"demo-password"}`, 200)
	var token application.LoginResult
	if err := json.Unmarshal(response.Body.Bytes(), &token); err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewVerifier(public, clock)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := verifier.Verify(token.AccessToken)
	if err != nil || claims.Subject != user.ID.String() || claims.Role != auth.Customer || claims.Issuer != auth.Issuer || !claims.ExpiresAt.Time.Equal(now.Add(auth.Lifetime)) {
		t.Fatalf("invalid issued claims: %v", err)
	}
	if token.TokenType != "Bearer" || token.ExpiresIn != int64(auth.Lifetime/time.Second) {
		t.Fatal("wrong token metadata")
	}
	bad := call("/auth/login", `{"email":"login@example.test","password":"wrong-password"}`, 401)
	unknown := call("/auth/login", `{"email":"unknown@example.test","password":"wrong-password"}`, 401)
	if !bytes.Equal(bad.Body.Bytes(), unknown.Body.Bytes()) {
		t.Fatal("bad credential responses differ")
	}
	now = now.Add(auth.Lifetime)
	if _, err := verifier.Verify(token.AccessToken); err == nil {
		t.Fatal("accepted expired JWT at equality")
	}
	db.AssertCount(t, ctx, "SELECT count(*) FROM users", 1)
	db.AssertCount(t, ctx, "SELECT count(*) FROM outbox_events", 1)
}
