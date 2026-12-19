package api

import (
	"context"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"
)

type slowWriter struct {
	header   http.Header
	deadline time.Time
	writes   int
	flushes  int
}

func (w *slowWriter) Header() http.Header                       { return w.header }
func (w *slowWriter) WriteHeader(int)                           {}
func (w *slowWriter) Write([]byte) (int, error)                 { w.writes++; return 0, os.ErrDeadlineExceeded }
func (w *slowWriter) SetWriteDeadline(deadline time.Time) error { w.deadline = deadline; return nil }
func (w *slowWriter) FlushError() error                         { w.flushes++; return nil }
func TestStreamWriteDeadline(t *testing.T) {
	writer := &slowWriter{header: make(http.Header)}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	output := streamOutput{writer: writer, controller: http.NewResponseController(writer), timeout: 5 * time.Second}
	if err := output.write(ctx, ": heartbeat\n\n"); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("slow client write: %v", err)
	}
	expiry, _ := ctx.Deadline()
	if writer.writes != 1 || writer.flushes != 0 || !writer.deadline.Equal(expiry) {
		t.Fatalf("slow write not bounded by session: %+v", writer)
	}
}

func TestLastEventID(t *testing.T) {
	for _, test := range []struct {
		name           string
		headers        []string
		want           int64
		fresh, invalid bool
	}{
		{name: "fresh", fresh: true},
		{name: "zero", headers: []string{"0"}},
		{name: "valid", headers: []string{"42"}, want: 42},
		{name: "negative", headers: []string{"-1"}, invalid: true},
		{name: "signed", headers: []string{"+1"}, invalid: true},
		{name: "empty", headers: []string{""}, invalid: true},
		{name: "overflow", headers: []string{"9223372036854775808"}, invalid: true},
		{name: "multiple", headers: []string{"1", "2"}, invalid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			request, err := http.NewRequest("GET", "http://example.test/notifications/stream", nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, value := range test.headers {
				request.Header.Add("Last-Event-ID", value)
			}
			got, fresh, err := lastEventID(request)
			if got != test.want || fresh != test.fresh || (err != nil) != test.invalid {
				t.Fatalf("cursor %d fresh %t err %v", got, fresh, err)
			}
		})
	}
}
