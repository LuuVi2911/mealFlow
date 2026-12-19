package domain

import (
	"errors"
	"testing"
)

func TestKitchenTransition(t *testing.T) {
	for _, test := range []struct {
		name   string
		status KitchenStatus
		action KitchenAction
		want   KitchenStatus
		reason string
		loss   bool
	}{
		{"accept", Pending, Accept, Accepted, "", false},
		{"reject", Pending, Reject, Rejected, "OWNER_REJECTED", false},
		{"expire", Pending, ExpireTicket, Rejected, "TIMEOUT", false},
		{"prepare", Accepted, StartPreparation, Preparing, "", false},
		{"ready", Preparing, MarkReady, Ready, "", false},
		{"cancel accepted", Accepted, CancelTicket, Cancelled, "NO_DRIVER", false},
		{"cancel preparing", Preparing, CancelTicket, Cancelled, "NO_DRIVER", false},
		{"cancel ready", Ready, CancelTicket, Cancelled, "NO_DRIVER", true},
		{"ready before preparation", Accepted, MarkReady, "", "", false},
		{"prepare before acceptance", Pending, StartPreparation, "", "", false},
		{"expire accepted", Accepted, ExpireTicket, "", "", false},
		{"cancel pending", Pending, CancelTicket, "", "", false},
		{"accept rejected", Rejected, Accept, "", "", false},
		{"ready cancelled", Cancelled, MarkReady, "", "", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := test.status.Transition(test.action, "NO_DRIVER")
			if test.want == "" {
				if !errors.Is(err, ErrKitchenConflict) {
					t.Fatalf("expected conflict: %v", err)
				}
				return
			}
			if err != nil || got.Status != test.want || got.Reason != test.reason || got.PreparedLoss != test.loss {
				t.Fatalf("transition %+v %v", got, err)
			}
			if test.action == CancelTicket && got.PreviousStatus != test.status {
				t.Fatal("lost previous kitchen state")
			}
		})
	}
}
