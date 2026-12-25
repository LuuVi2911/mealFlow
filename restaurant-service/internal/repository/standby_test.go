package repository

import (
	"testing"
	"time"
)

func TestBrowseLag(t *testing.T) {
	for _, tc := range []struct {
		age      time.Duration
		eligible bool
	}{
		{-1, false}, {1999 * time.Millisecond, true}, {2 * time.Second, true}, {2*time.Second + 1, false},
	} {
		if got := freshHeartbeat(tc.age); got != tc.eligible {
			t.Errorf("age %s eligible %t", tc.age, got)
		}
	}
}
