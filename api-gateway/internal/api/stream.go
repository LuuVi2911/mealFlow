package api

import (
	"context"
	"net/http"
	"time"
)

// streamWriter limits each write/flush while leaving the connection lifetime
// independent of the ordinary request budget. The upstream owns SSE heartbeats.
type streamWriter struct {
	http.ResponseWriter
	ctx     context.Context
	timeout time.Duration
}

func (s *streamWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }
func (s *streamWriter) withDeadline() func() {
	controller := http.NewResponseController(s.ResponseWriter)
	deadline := time.Now().Add(s.timeout)
	if expiry, ok := s.ctx.Deadline(); ok && expiry.Before(deadline) {
		deadline = expiry
	}
	if err := controller.SetWriteDeadline(deadline); err != nil {
		return func() {}
	}
	return func() { _ = controller.SetWriteDeadline(time.Time{}) }
}
func (s *streamWriter) Write(data []byte) (int, error) {
	reset := s.withDeadline()
	defer reset()
	return s.ResponseWriter.Write(data)
}
func (s *streamWriter) FlushError() error {
	reset := s.withDeadline()
	defer reset()
	return http.NewResponseController(s.ResponseWriter).Flush()
}
