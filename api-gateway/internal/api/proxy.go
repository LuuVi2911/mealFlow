package api

import (
	"context"
	"errors"
	"io"
	"log"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/http/httputil"
	"net/url"
	"time"
)

// Fresh HTTP/1 connections make the observed attempt count explicit. In particular,
// a mutation with an idempotency key cannot be replayed by a reused-connection retry
// inside net/http. The number of active connections remains bounded per transport.
func newTransport(headerTimeout time.Duration, maxConnections int) *http.Transport {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	return &http.Transport{
		DialContext:           (&net.Dialer{Timeout: headerTimeout, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   headerTimeout,
		ResponseHeaderTimeout: headerTimeout,
		MaxConnsPerHost:       maxConnections,
		DisableKeepAlives:     true,
		Protocols:             protocols,
	}
}

type retryTransport struct {
	fresh, reads *http.Transport
}

func newRetryTransport(timeout time.Duration, limit int) *retryTransport {
	fresh := newTransport(timeout, limit)
	reads := fresh.Clone()
	reads.DisableKeepAlives = false
	reads.MaxIdleConnsPerHost = limit
	reads.IdleConnTimeout = 30 * time.Second
	return &retryTransport{fresh: fresh, reads: reads}
}

// net/http can retry a failed reused connection internally. Count both its
// attempts and our explicit retry against the same request budget.
func (a *proxyAttempt) limitReadAttempts(ctx context.Context, cancel context.CancelFunc) context.Context {
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn: func(string) {
			a.readAttempts++
			if a.readAttempts > 2 {
				cancel()
			}
		},
	})
}

func (t *retryTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.Method != http.MethodGet || (request.Body != nil && request.Body != http.NoBody) {
		return t.fresh.RoundTrip(request)
	}
	response, err := t.reads.RoundTrip(request)
	if err == nil || request.Context().Err() != nil || request.Context().Value(attemptKey{}).(*proxyAttempt).readAttempts >= 2 {
		return response, err
	}
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	timer := time.NewTimer(time.Duration(10+rand.IntN(21)) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-request.Context().Done():
		return nil, request.Context().Err()
	case <-timer.C:
	}
	return t.fresh.RoundTrip(request.Clone(request.Context()))
}

func isTimeout(err error) bool {
	var networkError net.Error
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &networkError) && networkError.Timeout())
}

func validUpstream(target *url.URL) bool {
	return target != nil && (target.Scheme == "http" || target.Scheme == "https") &&
		target.Hostname() != "" && target.User == nil && (target.Path == "" || target.Path == "/") &&
		target.RawQuery == "" && target.Fragment == "" && target.Opaque == ""
}

// Copy long-lived SSE bodies in 4 KiB chunks to limit memory per admitted stream.
type streamCopyBuffer struct{}

func (streamCopyBuffer) Get() []byte { return make([]byte, 4*1024) }
func (streamCopyBuffer) Put([]byte)  {}

func newProxy(service Service, target *url.URL, transport http.RoundTripper, stream bool) *httputil.ReverseProxy {
	proxy := &httputil.ReverseProxy{
		Transport: transport,
		ErrorLog:  log.New(io.Discard, "", 0),
		Rewrite: func(request *httputil.ProxyRequest) {
			request.SetURL(target)
			stripIdentity(request.Out.Header)
			request.Out.Header.Del(orderQueryFreshHeader)
			request.SetXForwarded()
			identity := info(request.In)
			if identity.clientIP != "unknown" {
				request.Out.Header.Set("X-Forwarded-For", identity.clientIP)
			}
			request.Out.Header.Set("X-Request-ID", identity.id)
			request.Out.Header.Set("X-Correlation-ID", identity.correlationID)
			if identity.token != "" {
				request.Out.Header.Set("Authorization", "Bearer "+identity.token)
			}
		},
		ModifyResponse: func(response *http.Response) error {
			response.Header.Del("X-Request-ID")
			if response.StatusCode == http.StatusServiceUnavailable && response.Header.Get("Retry-After") == "" {
				response.Header.Set("Retry-After", "1")
			}
			if response.StatusCode >= 500 {
				slog.Warn("gateway upstream response", "upstream", service, "requestId", info(response.Request).id, "status", response.StatusCode)
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			identity := info(r)
			if errors.Is(r.Context().Err(), context.Canceled) {
				slog.Info("gateway client disconnected", "upstream", service, "requestId", identity.id)
				return
			}
			if stream && errors.Is(r.Context().Err(), context.DeadlineExceeded) {
				writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
				return
			}
			status, code := http.StatusBadGateway, "UPSTREAM_ERROR"
			if isTimeout(err) || errors.Is(r.Context().Err(), context.DeadlineExceeded) {
				status, code = http.StatusGatewayTimeout, "UPSTREAM_TIMEOUT"
			}
			slog.Warn("gateway upstream failure", "upstream", service, "requestId", identity.id, "errorClass", code)
			writeError(w, r, status, code)
		},
	}
	if stream {
		proxy.FlushInterval = -1
		proxy.BufferPool = streamCopyBuffer{}
	}
	return proxy
}
