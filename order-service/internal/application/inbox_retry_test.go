package application

import (
	"testing"
	"time"
)

func TestRetryWindow(t *testing.T) {
	inbox := Inbox{policy: DefaultReplayPolicy()}
	for attempt, ceiling := range []time.Duration{250, 500, 1000, 2000, 4000, 8000, 10000, 10000} {
		varied := false
		for range 64 {
			wait := inbox.retryDelay(int32(attempt))
			if wait < 0 || wait > ceiling*time.Millisecond {
				t.Fatalf("attempt %d delay %v", attempt+1, wait)
			}
			if wait < ceiling*time.Millisecond {
				varied = true
			}
		}
		if !varied {
			t.Fatalf("attempt %d lacks jitter", attempt+1)
		}
	}
}
