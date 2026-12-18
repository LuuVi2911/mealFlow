package api_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/user-service/internal/api"
	"github.com/LuuVi2911/mealFlow/user-service/internal/application"
	"github.com/LuuVi2911/mealFlow/user-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/user-service/internal/testutil"
	"github.com/google/uuid"
)

func TestRegisterHTTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db := testutil.NewDatabase(t, ctx)
	driverID := uuid.New()
	db.SeedInvitation(t, ctx, "synthetic-driver-token", driverID, domain.Driver, time.Now().Add(time.Hour))
	db.SeedInvitation(t, ctx, "synthetic-expired-token", uuid.New(), domain.Driver, time.Now().Add(-time.Hour))
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	login, err := application.NewLogin(db.Store, key, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	router := api.NewRouter(application.NewRegistration(db.Store), login, db.Store.Ready)
	fixture := func(name string) string {
		t.Helper()
		raw, err := os.ReadFile("testdata/" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		return strings.NewReplacer("<synthetic-password>", "demo-password", "<synthetic-invitation>", "synthetic-driver-token").Replace(string(raw))
	}
	request := func(body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/auth/register", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req-registration-test")
		got := httptest.NewRecorder()
		router.ServeHTTP(got, req)
		if got.Code != status {
			t.Fatalf("expected status %d, got %d: %s", status, got.Code, got.Body)
		}
		for _, secret := range []string{"demo-password", "synthetic-driver-token", "synthetic-expired-token", "passwordHash", "invitationToken"} {
			if strings.Contains(got.Body.String(), secret) {
				t.Fatalf("response leaked a secret or secret field")
			}
		}
		if got.Header().Get("X-Request-ID") != "req-registration-test" {
			t.Fatal("missing request ID")
		}
		return got
	}
	customer := request(fixture("register_customer"), http.StatusCreated)
	driver := request(fixture("register_invited_driver"), http.StatusCreated)
	var customerUser, driverUser domain.User
	if err := json.Unmarshal(customer.Body.Bytes(), &customerUser); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(driver.Body.Bytes(), &driverUser); err != nil {
		t.Fatal(err)
	}
	if customerUser.Role != domain.Customer || driverUser.Role != domain.Driver || driverUser.ID != driverID {
		t.Fatal("unexpected server-assigned roles")
	}
	for _, user := range []domain.User{customerUser, driverUser} {
		var role string
		if err := db.Admin.QueryRow(ctx, "SELECT role FROM users WHERE id=$1", user.ID).Scan(&role); err != nil || role != string(user.Role) {
			t.Fatalf("persisted role: %v", err)
		}
		db.AssertRegisteredEvent(t, ctx, user.ID, user.Role)
	}
	request(fixture("register_customer"), http.StatusConflict)
	request(strings.Replace(fixture("register_invited_driver"), "driver@example.test", "other@example.test", 1), http.StatusUnprocessableEntity)
	request(`{"email":"expired@example.test","password":"demo-password","invitationToken":"synthetic-expired-token"}`, http.StatusUnprocessableEntity)
	request(`{"email":"forged@example.test","password":"demo-password","role":"DRIVER"}`, http.StatusBadRequest)
	request(`{"email":"invalid","password":"demo-password"}`, http.StatusUnprocessableEntity)
	request(`{"email":"missing@example.test"}`, http.StatusBadRequest)
	request(`{"email":`, http.StatusBadRequest)
	request(`{"email":"other@example.test","password":"demo-password"} {}`, http.StatusBadRequest)
	db.AssertCount(t, ctx, "SELECT count(*) FROM users", 2)
	db.AssertCount(t, ctx, "SELECT count(*) FROM outbox_events", 2)
}
