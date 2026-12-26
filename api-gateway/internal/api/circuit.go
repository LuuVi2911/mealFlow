package api

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"sync"
	"time"
)

type circuitState int

const (
	closed circuitState = iota
	open
	halfOpen
)

type outcome int

const (
	neutral outcome = iota
	success
	failure
)

type permit struct {
	generation uint64
	probe      bool
}
type circuit struct {
	mu                  sync.Mutex
	service             Service
	state               circuitState
	generation          uint64
	failures, threshold int
	openUntil           time.Time
	openFor             time.Duration
}

func (c *circuit) admit(now time.Time) (permit, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch c.state {
	case closed:
		return permit{generation: c.generation}, true
	case open:
		if now.Before(c.openUntil) {
			return permit{}, false
		}
		c.state = halfOpen
		c.generation++
		slog.Info("gateway circuit transition", "upstream", c.service, "state", "half-open")
		return permit{generation: c.generation, probe: true}, true
	default:
		return permit{}, false
	}
}

func (c *circuit) complete(p permit, result outcome, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p.generation != c.generation {
		return
	}
	if p.probe {
		if c.state != halfOpen {
			return
		}
		switch result {
		case success:
			c.state = closed
			c.failures = 0
			c.generation++
			slog.Info("gateway circuit transition", "upstream", c.service, "state", "closed")
		case failure:
			c.trip(now)
		default:
			// A client-aborted or rejected probe permits the next eligible request.
			c.state = open
			c.openUntil = now
			c.generation++
			slog.Info("gateway circuit probe abandoned", "upstream", c.service)
		}
		return
	}
	if c.state != closed {
		return
	}
	switch result {
	case success:
		c.failures = 0
	case failure:
		c.failures++
		if c.failures >= c.threshold {
			c.trip(now)
		}
	}
}

func (c *circuit) trip(now time.Time) {
	c.state = open
	c.openUntil = now.Add(c.openFor)
	c.generation++
	slog.Warn("gateway circuit transition", "upstream", c.service, "state", "open", "failures", c.failures)
}

func (c *circuit) retryAfter(now time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return max(1, int(math.Ceil(c.openUntil.Sub(now).Seconds())))
}

type attemptKey struct{}
type proxyAttempt struct {
	readAttempts int
	once         sync.Once
	gate         *upstreamGate
	breaker      *circuit
	permit       permit
	now          func() time.Time
	stream       bool
}

func (a *proxyAttempt) finish(result outcome) {
	a.once.Do(func() { a.breaker.complete(a.permit, result, a.now()) })
}

type circuitTransport struct {
	service Service
	base    http.RoundTripper
}

func (t *circuitTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	started := time.Now()
	response, err := t.base.RoundTrip(request)
	attempt := request.Context().Value(attemptKey{}).(*proxyAttempt)
	result := neutral
	status := 0
	switch {
	case errors.Is(request.Context().Err(), context.Canceled):
	case attempt.stream && request.Context().Err() != nil:
		// The stream's context deadline is the recipient's JWT expiration.
	case err != nil:
		result = failure
		if isTimeout(err) || errors.Is(request.Context().Err(), context.DeadlineExceeded) {
			slog.Warn("gateway upstream timeout", "upstream", t.service, "timeouts", attempt.gate.timeouts.Add(1))
		}
	case response != nil:
		status = response.StatusCode
		if status >= 500 {
			result = failure
		} else if status < 400 {
			result = success
		}
	}
	attempt.finish(result)
	slog.Info("gateway upstream result", "upstream", t.service, "requestId", info(request).id, "status", status, "durationMs", time.Since(started).Milliseconds())
	return response, err
}
