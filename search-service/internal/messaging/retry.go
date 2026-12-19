package messaging

import (
	"context"
	"math/rand/v2"
	"time"
)

const (
	defaultPollInterval = 250 * time.Millisecond
	maxRetryDelay       = 5 * time.Second
	queryTimeout        = 3 * time.Second
)

func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
func jitter(delay time.Duration) time.Duration {
	return min(delay/2+time.Duration(rand.Int64N(int64(delay/2)+1)), maxRetryDelay)
}
