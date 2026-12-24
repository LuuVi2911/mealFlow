package dbpool

import "testing"

func TestBudget(t *testing.T) {
	for _, tc := range []struct {
		owner                string
		peak, jobs, reserved int
		valid                bool
	}{
		{"ORDER", 6, 4, 3, true}, {"ORDER", 7, 4, 3, false},
		{"USER", 8, 8, 3, true}, {"USER", 8, 9, 3, false},
		{"SEARCH", 9, 8, 3, true}, {"SEARCH", 9, 8, 21, false},
		{"PAYMENT", 1, 100, 3, false}, {"DELIVERY", 0, 4, 3, false}, {"RESTAURANT", 2, 3, 3, false},
		{"NOTIFICATION", int(^uint(0) >> 1), 4, 3, false},
	} {
		t.Run(tc.owner, func(t *testing.T) {
			if err := checkBudget(tc.owner, 8, tc.peak, tc.jobs, 100, tc.reserved); (err == nil) != tc.valid {
				t.Errorf("%+v: %v", tc, err)
			}
		})
	}
}
