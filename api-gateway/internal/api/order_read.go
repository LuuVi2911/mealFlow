package api

import (
	"context"
	"errors"
	"log/slog"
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
		reason := ""
		if response.StatusCode != http.StatusOK {
			reason = "query_status"
		} else if response.Header.Get(orderQueryFreshHeader) != "true" {
			reason = "unconfirmed"
		}
		if reason != "" {
			*response.Request.Context().Value(queryFallbackKey{}).(*string) = reason
			return errors.New("Order Query did not confirm a fresh read")
		}
		source := response.Header.Get("X-Order-Query-Source")
		if source != "standby" && source != "primary" {
			source = "unknown"
		}
		slog.Info("order read route", "requestId", info(response.Request).id, "source", source)
		response.Header.Del(orderQueryFreshHeader)
		response.Header.Del("X-Order-Query-Source")
		response.Header.Del("X-Request-ID")
		return nil
	}
	proxy.ErrorHandler = func(_ http.ResponseWriter, r *http.Request, _ error) {
		reason := r.Context().Value(queryFallbackKey{}).(*string)
		if *reason == "" {
			*reason = "transport"
		}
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
		slog.Info("order read route", "requestId", info(r).id, "source", "command", "reason", "busy")
		return false
	}
	permit, allowed := gate.circuit.admit(g.traffic.now())
	if !allowed {
		slog.Info("order read route", "requestId", info(r).id, "source", "command", "reason", "circuit_open")
		return false
	}
	attempt := &proxyAttempt{gate: gate, breaker: gate.circuit, permit: permit, now: g.traffic.now}
	defer attempt.finish(neutral)
	var fallback string
	ctx := context.WithValue(r.Context(), attemptKey{}, attempt)
	ctx = context.WithValue(ctx, queryFallbackKey{}, &fallback)
	g.queryProxy.ServeHTTP(w, r.WithContext(ctx))
	if fallback != "" {
		slog.Info("order read route", "requestId", info(r).id, "source", "command", "reason", fallback)
		return false
	}
	return true
}
