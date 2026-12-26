package api

import (
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type RateLimit struct {
	PerMinute int
	Burst     int
}
type TrafficConfig struct {
	Auth, Public, Checkout, Commands, Stream, ProtectedIP, Other RateLimit
	BucketCapacity                                               int
	BucketIdle                                                   time.Duration
	OrdinaryConcurrency, StreamConcurrency, RecipientStreams     int
	BreakerFailures                                              int
	BreakerOpen                                                  time.Duration
	StreamWriteTimeout                                           time.Duration
	TrustedProxies                                               []netip.Prefix
}

func DefaultTrafficConfig() TrafficConfig {
	return TrafficConfig{
		Auth: RateLimit{5, 5}, Public: RateLimit{60, 10}, Checkout: RateLimit{6, 2}, Commands: RateLimit{30, 5},
		Stream: RateLimit{6, 3}, ProtectedIP: RateLimit{120, 30}, Other: RateLimit{60, 10},
		BucketCapacity: 4096, BucketIdle: 10 * time.Minute, OrdinaryConcurrency: 32, StreamConcurrency: 64,
		RecipientStreams: 2, BreakerFailures: 5, BreakerOpen: 10 * time.Second, StreamWriteTimeout: 5 * time.Second,
	}
}

func (c TrafficConfig) validate() error {
	for _, rate := range []RateLimit{c.Auth, c.Public, c.Checkout, c.Commands, c.Stream, c.ProtectedIP, c.Other} {
		if rate.PerMinute <= 0 || rate.Burst <= 0 {
			return errors.New("invalid gateway rate settings")
		}
	}
	if c.BucketCapacity <= 0 || c.BucketIdle <= 0 || c.OrdinaryConcurrency <= 0 || c.StreamConcurrency <= 0 ||
		c.RecipientStreams <= 0 || c.BreakerFailures <= 0 || c.BreakerOpen <= 0 || c.StreamWriteTimeout <= 0 {
		return errors.New("invalid gateway traffic limits")
	}
	for _, prefix := range c.TrustedProxies {
		if !prefix.IsValid() {
			return errors.New("invalid trusted proxy range")
		}
	}
	return nil
}

type bucket struct {
	tokens        float64
	updated, seen time.Time
}
type bucketRegistry struct {
	mu       sync.Mutex
	entries  map[string]bucket
	capacity int
	idle     time.Duration
	swept    time.Time
}

func (b *bucketRegistry) take(now time.Time, key string, rate RateLimit) (bool, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.swept.IsZero() || now.Sub(b.swept) >= b.idle/2 {
		for k, entry := range b.entries {
			if now.Sub(entry.seen) >= b.idle {
				delete(b.entries, k)
			}
		}
		b.swept = now
	}
	entry, exists := b.entries[key]
	if !exists {
		if len(b.entries) >= b.capacity {
			return false, 1
		}
		entry = bucket{tokens: float64(rate.Burst), updated: now, seen: now}
	}
	if elapsed := now.Sub(entry.updated); elapsed > 0 {
		entry.tokens = math.Min(float64(rate.Burst), entry.tokens+elapsed.Minutes()*float64(rate.PerMinute))
		entry.updated = now
	}
	if now.After(entry.seen) {
		entry.seen = now
	}
	if entry.tokens < 1 {
		b.entries[key] = entry
		return false, max(1, int(math.Ceil((1-entry.tokens)*60/float64(rate.PerMinute))))
	}
	entry.tokens--
	b.entries[key] = entry
	return true, 0
}

type upstreamGate struct {
	ordinary, stream chan struct{}
	circuit          *circuit
	streamCircuit    *circuit
	timeouts         atomic.Uint64
}
type traffic struct {
	config        TrafficConfig
	now           func() time.Time
	buckets       bucketRegistry
	upstreams     map[Service]*upstreamGate
	streamMu      sync.Mutex
	streamUsers   map[string]int
	activeStreams atomic.Int64
	rejections    atomic.Uint64
}

func newTraffic(config TrafficConfig, now func() time.Time) *traffic {
	t := &traffic{config: config, now: now, upstreams: make(map[Service]*upstreamGate),
		buckets:     bucketRegistry{entries: make(map[string]bucket), capacity: config.BucketCapacity, idle: config.BucketIdle},
		streamUsers: make(map[string]int)}
	for _, service := range Services() {
		t.upstreams[service] = &upstreamGate{
			ordinary: make(chan struct{}, config.OrdinaryConcurrency), stream: make(chan struct{}, config.StreamConcurrency),
			circuit:       &circuit{service: service, threshold: config.BreakerFailures, openFor: config.BreakerOpen},
			streamCircuit: &circuit{service: service, threshold: config.BreakerFailures, openFor: config.BreakerOpen},
		}
	}
	return t
}
func (t *traffic) rateFor(group string) RateLimit {
	switch group {
	case "auth":
		return t.config.Auth
	case "public":
		return t.config.Public
	case "protected-ip":
		return t.config.ProtectedIP
	case "checkout":
		return t.config.Checkout
	case "driver", "kitchen":
		return t.config.Commands
	case "stream":
		return t.config.Stream
	default:
		return t.config.Other
	}
}
func (t *traffic) limit(w http.ResponseWriter, r *http.Request, group, identity string) bool {
	allowed, retry := t.buckets.take(t.now(), group+"|"+identity, t.rateFor(group))
	if !allowed {
		t.rejectRate(w, r, group, retry)
	}
	return allowed
}
func (t *traffic) rejectRate(w http.ResponseWriter, r *http.Request, group string, retry int) {
	w.Header().Set("Retry-After", strconv.Itoa(retry))
	slog.Info("gateway rate limited", "requestId", info(r).id, "group", group, "rejections", t.rejections.Add(1))
	writeError(w, r, http.StatusTooManyRequests, "RATE_LIMITED")
}

func writeUnavailable(w http.ResponseWriter, r *http.Request, code string, retry int) {
	w.Header().Set("Retry-After", strconv.Itoa(max(1, retry)))
	writeError(w, r, http.StatusServiceUnavailable, code)
}

func (t *traffic) reserve(w http.ResponseWriter, r *http.Request, route policy) (func(), bool) {
	gate := t.upstreams[route.service]
	slot := gate.ordinary
	if route.stream {
		slot = gate.stream
	}
	select {
	case slot <- struct{}{}:
	default:
		writeUnavailable(w, r, "UPSTREAM_BUSY", 1)
		return nil, false
	}
	if !route.stream {
		return func() { <-slot }, true
	}
	subject := info(r).subject
	t.streamMu.Lock()
	if t.streamUsers[subject] >= t.config.RecipientStreams {
		t.streamMu.Unlock()
		<-slot
		t.rejectRate(w, r, "active-stream", 1)
		return nil, false
	}
	t.streamUsers[subject]++
	t.streamMu.Unlock()
	slog.Info("gateway stream admitted", "activeStreams", t.activeStreams.Add(1))
	return func() {
		t.streamMu.Lock()
		t.streamUsers[subject]--
		if t.streamUsers[subject] == 0 {
			delete(t.streamUsers, subject)
		}
		t.streamMu.Unlock()
		<-slot
		slog.Info("gateway stream released", "activeStreams", t.activeStreams.Add(-1))
	}, true
}

func clientIP(r *http.Request, trusted []netip.Prefix) string {
	peer, err := netip.ParseAddrPort(r.RemoteAddr)
	var address netip.Addr
	if err == nil {
		address = peer.Addr()
	} else {
		address, _ = netip.ParseAddr(r.RemoteAddr)
	}
	if !address.IsValid() {
		return "unknown"
	}
	address = address.Unmap()
	isTrusted := func(candidate netip.Addr) bool {
		for _, prefix := range trusted {
			if prefix.Contains(candidate) {
				return true
			}
		}
		return false
	}
	if !isTrusted(address) {
		return address.String()
	}
	chain := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	candidate := address
	for i := len(chain) - 1; i >= 0; i-- {
		next, err := netip.ParseAddr(strings.TrimSpace(chain[i]))
		if err != nil {
			return address.String()
		}
		candidate = next.Unmap()
		if !isTrusted(candidate) {
			return candidate.String()
		}
	}
	return candidate.String()
}
