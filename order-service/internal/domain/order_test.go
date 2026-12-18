package domain_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/google/uuid"
)

func TestOrderTransitions(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	orderID, customerID, restaurantID := uuid.New(), uuid.New(), uuid.New()
	attemptID, ticketID, deliveryID, assignmentID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	draft, err := domain.NewDraft(domain.DraftIdentity{
		ID: orderID, CustomerID: customerID, RestaurantID: restaurantID, CorrelationID: "corr-o01",
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if draft.Status != domain.Draft || draft.Version != 1 || !draft.ExpiresAt.Equal(now.Add(5*time.Minute)) {
		t.Fatalf("unexpected draft: %+v", draft)
	}

	checkout := domain.Transition{Kind: domain.Checkout, At: now.Add(time.Second), PaymentAttemptID: attemptID}
	authorize := domain.Transition{Kind: domain.PaymentAuthorized, At: now.Add(2 * time.Second), PaymentAttemptID: attemptID}
	accept := domain.Transition{Kind: domain.RestaurantAccepted, At: now.Add(3 * time.Second), TicketID: ticketID}
	prepare := domain.Transition{Kind: domain.PreparationStarted, At: now.Add(4 * time.Second), TicketID: ticketID}
	ready := domain.Transition{Kind: domain.FoodReady, At: now.Add(5 * time.Second), TicketID: ticketID}
	assign := domain.Transition{Kind: domain.DriverAssigned, At: now.Add(5 * time.Second), DeliveryID: deliveryID, AssignmentID: assignmentID}
	pickup := domain.Transition{Kind: domain.PickedUpFact, At: now.Add(6 * time.Second), DeliveryID: deliveryID, AssignmentID: assignmentID}
	start := domain.Transition{Kind: domain.DeliveryStarted, At: now.Add(7 * time.Second), DeliveryID: deliveryID, AssignmentID: assignmentID}
	complete := domain.Transition{Kind: domain.DeliveryCompleted, At: now.Add(8 * time.Second), DeliveryID: deliveryID, AssignmentID: assignmentID}

	apply := func(t *testing.T, state domain.State, transition domain.Transition) domain.Result {
		t.Helper()
		result, err := domain.Apply(state, transition)
		if err != nil {
			t.Fatalf("%s from %s: %v", transition.Kind, state.Status, err)
		}
		if !result.Changed || result.State.Version != state.Version+1 {
			t.Fatalf("%s: expected one version increase, got %+v", transition.Kind, result)
		}
		if !slices.Contains(result.Events, domain.ProgressUpdated) {
			t.Fatalf("%s: missing progress event decision", transition.Kind)
		}
		return result
	}
	payment := apply(t, draft, checkout)
	restaurant := apply(t, payment.State, authorize)
	confirmed := apply(t, restaurant.State, accept)
	preparing := apply(t, confirmed.State, prepare)
	if !slices.Contains(payment.Events, domain.PaymentRequested) ||
		!slices.Contains(restaurant.Events, domain.RestaurantRequested) ||
		!slices.Contains(confirmed.Events, domain.DeliveryRequested) {
		t.Fatal("missing handoff decisions")
	}

	for _, test := range []struct {
		name          string
		first, second domain.Transition
		firstKitchen  domain.KitchenStatus
		firstDelivery domain.DeliveryStatus
	}{
		{name: "food first", first: ready, second: assign, firstKitchen: domain.KitchenReady, firstDelivery: domain.WaitingForDriver},
		{name: "driver first", first: assign, second: ready, firstKitchen: domain.KitchenPreparing, firstDelivery: domain.DeliveryDriverAssigned},
	} {
		t.Run(test.name, func(t *testing.T) {
			first := apply(t, preparing.State, test.first)
			if first.State.Status != domain.Confirmed || first.State.KitchenStatus != test.firstKitchen ||
				first.State.DeliveryStatus != test.firstDelivery || slices.Contains(first.Events, domain.PickupAuthorized) {
				t.Fatalf("one fact must not authorize pickup: %+v", first)
			}
			second := apply(t, first.State, test.second)
			if second.State.Status != domain.ReadyForPickup || second.State.AssignmentID != assignmentID ||
				!slices.Contains(second.Events, domain.PickupAuthorized) {
				t.Fatalf("both facts must authorize: %+v", second)
			}
			replay, err := domain.Apply(second.State, test.second)
			if err != nil || replay.Changed || len(replay.Events) != 0 || replay.State != second.State {
				t.Fatalf("duplicate fact must not authorize again: %+v %v", replay, err)
			}
			picked := apply(t, second.State, pickup)
			delivering := apply(t, picked.State, start)
			delivered := apply(t, delivering.State, complete)
			if delivered.State.Status != domain.Delivered || delivered.State.DeliveryStatus != domain.DeliveryDelivered ||
				!slices.Contains(delivered.Events, domain.OrderDelivered) {
				t.Fatalf("unexpected delivery: %+v", delivered)
			}
		})
	}

	failures := []struct {
		name       string
		before     domain.State
		transition domain.Transition
		status     domain.Status
		event      domain.EventType
	}{
		{name: "expire at equality", before: draft, transition: domain.Transition{Kind: domain.Expire, At: draft.ExpiresAt}, status: domain.Expired, event: domain.DraftExpired},
		{name: "cancel draft", before: draft, transition: domain.Transition{Kind: domain.Cancel, At: now}, status: domain.Cancelled, event: domain.OrderCancelled},
		{name: "cancel payment", before: payment.State, transition: domain.Transition{Kind: domain.Cancel, At: now.Add(time.Second)}, status: domain.Cancelled, event: domain.OrderCancelled},
		{name: "payment decline", before: payment.State, transition: domain.Transition{Kind: domain.PaymentDeclined, At: now, PaymentAttemptID: attemptID}, status: domain.PaymentFailed},
		{name: "restaurant rejects", before: restaurant.State, transition: domain.Transition{Kind: domain.RestaurantRejectedFact, At: now, TicketID: ticketID}, status: domain.RestaurantRejected},
		{name: "dispatch fails before pickup", before: confirmed.State, transition: domain.Transition{Kind: domain.DeliveryFailedFact, At: now, DeliveryID: deliveryID, Reason: "NO_DRIVER"}, status: domain.DeliveryFailed, event: domain.KitchenCancellationRequested},
	}
	for _, test := range failures {
		t.Run(test.name, func(t *testing.T) {
			result := apply(t, test.before, test.transition)
			if result.State.Status != test.status || !result.State.Status.Terminal() {
				t.Fatalf("expected terminal %s, got %+v", test.status, result)
			}
			if test.event != "" && !slices.Contains(result.Events, test.event) {
				t.Fatalf("missing %s", test.event)
			}
			stale, err := domain.Apply(result.State, authorize)
			if err != nil || stale.Changed || stale.State != result.State {
				t.Fatalf("terminal reopened: %+v %v", stale, err)
			}
			if test.status == domain.DeliveryFailed {
				ack := apply(t, result.State, domain.Transition{Kind: domain.TicketCancelled, At: now, TicketID: ticketID})
				if ack.State.Status != domain.DeliveryFailed || ack.State.KitchenStatus != domain.KitchenCancelled || ack.State.KitchenCancellationPending {
					t.Fatalf("bad cancellation acknowledgement: %+v", ack)
				}
			}
		})
	}

	assigned := apply(t, preparing.State, assign)
	handoff := apply(t, assigned.State, ready)
	picked := apply(t, handoff.State, pickup)
	// A failure after assignment must refer to that assignment, while an early
	// failure carrying an assignment ID waits for the assignment fact.
	for _, tc := range []struct {
		name       string
		state      domain.State
		assignment uuid.UUID
		want       error
	}{
		{name: "assigned failure missing assignment", state: assigned.State, want: domain.ErrInvalidTransition},
		{name: "assigned failure wrong assignment", state: assigned.State, assignment: uuid.New(), want: domain.ErrInvalidTransition},
		{name: "failure before assignment fact", state: preparing.State, assignment: assignmentID, want: domain.ErrMissingPredecessor},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := domain.Apply(tc.state, domain.Transition{Kind: domain.DeliveryFailedFact, At: now, DeliveryID: deliveryID, AssignmentID: tc.assignment, Reason: "SIMULATED"})
			if !errors.Is(err, tc.want) || result.Changed || result.State != tc.state {
				t.Fatalf("failure guard: %+v %v, want %v", result, err, tc.want)
			}
		})
	}
	prePickupFailure := apply(t, handoff.State, domain.Transition{Kind: domain.DeliveryFailedFact, At: now, DeliveryID: deliveryID, AssignmentID: assignmentID, Reason: "SIMULATED"})
	if prePickupFailure.State.Status != domain.DeliveryFailed || !prePickupFailure.State.KitchenCancellationPending || !prePickupFailure.HasEvent(domain.KitchenCancellationRequested) {
		t.Fatalf("assigned pre-pickup failure did not request kitchen cancellation: %+v", prePickupFailure)
	}

	for _, state := range []domain.State{picked.State, apply(t, picked.State, start).State} {
		result := apply(t, state, domain.Transition{Kind: domain.DeliveryFailedFact, At: now, DeliveryID: deliveryID, AssignmentID: assignmentID, Reason: "SIMULATED", PickupOccurred: true})
		if result.State.Status != domain.DeliveryFailed || !result.State.ReviewRequired || result.State.KitchenCancellationPending ||
			slices.Contains(result.Events, domain.KitchenCancellationRequested) {
			t.Fatalf("post-pickup failure must record review only: %+v", result)
		}
	}

	for _, test := range []struct {
		name       string
		before     domain.State
		transition domain.Transition
	}{
		{name: "expiry early", before: draft, transition: domain.Transition{Kind: domain.Expire, At: now}},
		{name: "authorization before checkout", before: draft, transition: authorize},
		{name: "wrong attempt", before: payment.State, transition: domain.Transition{Kind: domain.PaymentAuthorized, At: now, PaymentAttemptID: uuid.New()}},
		{name: "restaurant acceptance before authorization", before: payment.State, transition: accept},
		{name: "cancel after approval", before: restaurant.State, transition: domain.Transition{Kind: domain.Cancel, At: now}},
		{name: "food ready before preparation", before: confirmed.State, transition: ready},
		{name: "assignment before acceptance", before: restaurant.State, transition: assign},
		{name: "pickup before both facts", before: assigned.State, transition: pickup},
		{name: "start before pickup", before: handoff.State, transition: start},
		{name: "complete before start", before: picked.State, transition: complete},
		{name: "unsolicited kitchen cancellation", before: confirmed.State, transition: domain.Transition{Kind: domain.TicketCancelled, At: now, TicketID: ticketID}},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := domain.Apply(test.before, test.transition)
			if !errors.Is(err, domain.ErrInvalidTransition) && !errors.Is(err, domain.ErrMissingPredecessor) {
				t.Fatalf("expected invalid transition, got %+v %v", result, err)
			}
			if result.Changed || result.State != test.before || len(result.Events) != 0 {
				t.Fatalf("invalid transition changed state %+v", result)
			}
		})
	}
}
