package application_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/user-service/internal/application"
	"github.com/LuuVi2911/mealFlow/user-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/user-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/user-service/internal/testutil"
	"github.com/google/uuid"
)

func TestRegistrationAtomicity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	db := testutil.NewDatabase(t, ctx)
	service := application.NewRegistration(db.Store)
	const invitation = "synthetic-race-invitation-token"
	reservedID := uuid.New()
	db.SeedInvitation(t, ctx, invitation, reservedID, domain.Driver, time.Now().Add(time.Hour))

	lock, err := db.Admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	digest := sha256.Sum256([]byte(invitation))
	if _, err := lock.Exec(ctx, "SELECT 1 FROM account_invitations WHERE token_hash = $1 FOR UPDATE", digest[:]); err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	results := make(chan error, 2)
	for _, email := range []string{"driver-a@example.test", "driver-b@example.test"} {
		go func(email string) {
			<-start
			_, err := service.Register(ctx, application.RegisterInput{Email: email, Password: "demo-password", InvitationToken: invitation})
			results <- err
		}(email)
	}
	close(start)
	// The test transaction holds the target row until both independent contenders
	// are waiting in PostgreSQL. The result is not dependent on client timing.
	db.WaitForLockWaiters(t, ctx, 2)
	if err := lock.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	successes := 0
	for range 2 {
		err := <-results
		if err == nil {
			successes++
		} else if !errors.Is(err, domain.ErrInvalidInvitation) {
			t.Fatalf("unexpected race result: %v", err)
		}
	}
	if successes != 1 {
		t.Fatalf("expected one successful claim, got %d", successes)
	}
	db.AssertCount(t, ctx, "SELECT count(*) FROM users", 1)
	db.AssertCount(t, ctx, "SELECT count(*) FROM account_invitations WHERE consumed_at IS NOT NULL", 1)
	db.AssertCount(t, ctx, "SELECT count(*) FROM outbox_events", 1)
	db.AssertRegisteredEvent(t, ctx, reservedID, domain.Driver)

	if _, err := service.Register(ctx, application.RegisterInput{Email: "customer@example.test", Password: "demo-password"}); err != nil {
		t.Fatal(err)
	}
	secondID := uuid.New()
	const secondInvite = "synthetic-owner-invitation-token"
	db.SeedInvitation(t, ctx, secondInvite, secondID, domain.RestaurantOwner, time.Now().Add(time.Hour))
	_, err = service.Register(ctx, application.RegisterInput{Email: " CUSTOMER@example.test ", Password: "demo-password", InvitationToken: secondInvite})
	if !errors.Is(err, domain.ErrEmailConflict) {
		t.Fatalf("duplicate email: %v", err)
	}
	db.AssertCount(t, ctx, "SELECT count(*) FROM account_invitations WHERE consumed_at IS NOT NULL", 1)
	db.AssertCount(t, ctx, "SELECT count(*) FROM outbox_events", 2)
	owner, err := service.Register(ctx, application.RegisterInput{Email: "owner@example.test", Password: "demo-password", InvitationToken: secondInvite})
	if err != nil || owner.ID != secondID || owner.Role != domain.RestaurantOwner {
		t.Fatalf("invitation not reusable: %v", err)
	}
	db.AssertCount(t, ctx, "SELECT count(*) FROM users", 3)
	db.AssertCount(t, ctx, "SELECT count(*) FROM outbox_events", 3)
	db.AssertRegisteredEvent(t, ctx, secondID, domain.RestaurantOwner)
	if err := migrations.Up(db.MigrationURL); err != nil {
		t.Fatalf("reapply migration to existing fixture: %v", err)
	}
	db.SeedInvitation(t, ctx, secondInvite, secondID, domain.RestaurantOwner, time.Now().Add(time.Hour))
	db.AssertCount(t, ctx, "SELECT count(*) FROM users", 3)
	db.AssertCount(t, ctx, "SELECT count(*) FROM account_invitations WHERE consumed_at IS NOT NULL", 2)
	db.AssertCount(t, ctx, "SELECT count(*) FROM outbox_events", 3)
}
