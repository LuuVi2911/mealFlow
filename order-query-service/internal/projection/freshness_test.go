package projection

import (
	"testing"
	"time"
)

func TestFreshnessWindow(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name string
		at   time.Time
		want bool
	}{
		{"missing", time.Time{}, false},
		{"future", now.Add(time.Nanosecond), false},
		{"inside", now.Add(-time.Second), true},
		{"boundary", now.Add(-2 * time.Second), true},
		{"expired", now.Add(-2*time.Second - time.Nanosecond), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := validProof(tc.at, now); got != tc.want {
				t.Fatalf("validProof=%v, want %v", got, tc.want)
			}
		})
	}
}
