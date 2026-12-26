package api

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"
)

const (
	orderQuery            Service = "order-query"
	orderQueryFreshHeader         = "X-Order-Query-Fresh"
)

type queryFallbackKey struct{}

func (g *Gateway) configureOrderQuery(target *url.URL) {
	config := g.traffic.config
	g.queryGate = &upstreamGate{
		ordinary: make(chan struct{}, config.OrdinaryConcurrency),
		circuit:  &circuit{service: orderQuery, threshold: config.BreakerFailures, openFor: config.BreakerOpen},
	}
	copyURL := *target
	timeout := min(g.requestTimeout/4, 250*time.Millisecond)
	proxy := newProxy(orderQuery, &copyURL, &circuitTransport{
		service: orderQuery, base: newTransport(timeout, config.OrdinaryConcurrency),
	}, false)
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.StatusCode != http.StatusOK || response.Header.Get(orderQueryFreshHeader) != "true" {
			return errors.New("Order Query did not confirm a fresh read")
		}
		response.Header.Del(orderQueryFreshHeader)
		response.Header.Del("X-Order-Query-Source")
		response.Header.Del("X-Request-ID")
		return nil
	}
	proxy.ErrorHandler = func(_ http.ResponseWriter, r *http.Request, _ error) {
		*r.Context().Value(queryFallbackKey{}).(*bool) = true
	}
	g.queryProxy = proxy
}

func (g *Gateway) tryOrderQuery(w http.ResponseWriter, r *http.Request) bool {
	if g.queryProxy == nil {
		return false
	}
	gate := g.queryGate
	select {
	case gate.ordinary <- struct{}{}:
		defer func() { <-gate.ordinary }()
	default:
		return false
	}
	permit, allowed := gate.circuit.admit(g.traffic.now())
	if !allowed {
		return false
	}
	attempt := &proxyAttempt{gate: gate, breaker: gate.circuit, permit: permit, now: g.traffic.now}
	defer attempt.finish(neutral)
	var fallback bool
	ctx := context.WithValue(r.Context(), attemptKey{}, attempt)
	ctx = context.WithValue(ctx, queryFallbackKey{}, &fallback)
	g.queryProxy.ServeHTTP(w, r.WithContext(ctx))
	return !fallback
}
