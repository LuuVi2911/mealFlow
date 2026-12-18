package api

import (
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"
)

func TestBoundedBucketsAndTrustedClientIP(t *testing.T) {
	now := time.Now()
	buckets := bucketRegistry{entries: map[string]bucket{}, capacity: 2, idle: time.Minute}
	rate := RateLimit{PerMinute: 6, Burst: 2}
	for _, key := range []string{"a", "a", "b"} {
		if allowed, _ := buckets.take(now, key, rate); !allowed {
			t.Fatal("valid token unexpectedly denied")
		}
	}
	if allowed, retry := buckets.take(now, "a", rate); allowed || retry != 10 {
		t.Fatalf("expected 10-second refill, got %d", retry)
	}
	if allowed, _ := buckets.take(now, "c", rate); allowed {
		t.Fatal("full registry evicted active bucket")
	}
	if allowed, _ := buckets.take(now.Add(time.Minute), "c", rate); !allowed || len(buckets.entries) != 1 {
		t.Fatal("idle buckets not evicted")
	}
	req := httptest.NewRequest("GET", "/search", nil)
	req.RemoteAddr = "192.0.2.1:1234"
	req.Header.Set("X-Forwarded-For", "198.51.100.1, 203.0.113.9")
	trusted := []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}
	if got := clientIP(req, trusted); got != "192.0.2.1" {
		t.Fatal("untrusted header was used")
	}
	req.RemoteAddr = "127.0.0.1:1234"
	if got := clientIP(req, trusted); got != "203.0.113.9" {
		t.Fatal("trusted peer did not select rightmost untrusted client")
	}
}

func TestCircuitNeutralAndStaleResults(t *testing.T) {
	now := time.Now()
	c := &circuit{service: Order, threshold: 2, openFor: 10 * time.Second}
	stale, _ := c.admit(now)
	first, _ := c.admit(now)
	c.complete(first, failure, now)
	clientError, _ := c.admit(now)
	c.complete(clientError, neutral, now)
	second, _ := c.admit(now)
	c.complete(second, failure, now)
	if _, ok := c.admit(now); ok {
		t.Fatal("breaker did not open")
	}
	c.complete(stale, success, now)
	if _, ok := c.admit(now); ok {
		t.Fatal("stale success reset open circuit")
	}
	probe, ok := c.admit(now.Add(10 * time.Second))
	if !ok {
		t.Fatal("missing probe")
	}
	if _, ok := c.admit(now.Add(10 * time.Second)); ok {
		t.Fatal("two probes admitted")
	}
	c.complete(probe, neutral, now.Add(10*time.Second))
	retry, ok := c.admit(now.Add(10 * time.Second))
	if !ok {
		t.Fatal("neutral probe consumed recovery slot")
	}
	c.complete(retry, failure, now.Add(10*time.Second))
	if _, ok := c.admit(now.Add(19 * time.Second)); ok {
		t.Fatal("failed probe did not reopen")
	}
}
