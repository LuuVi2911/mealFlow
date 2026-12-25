package api

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/application"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/domain"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type handler struct {
	notifications *application.Notifications
	verifier      *auth.Verifier
}

func NewRouter(notifications *application.Notifications, verifier *auth.Verifier, ready func(context.Context) error) *chi.Mux {
	return NewRouterWithStreamPolicy(notifications, verifier, ready, DefaultStreamPolicy())
}

func NewRouterWithStreamPolicy(notifications *application.Notifications, verifier *auth.Verifier, ready func(context.Context) error, policy StreamPolicy) *chi.Mux {
	defaults := DefaultStreamPolicy()
	if policy.PollInterval <= 0 {
		policy.PollInterval = defaults.PollInterval
	}
	if policy.HeartbeatInterval <= 0 {
		policy.HeartbeatInterval = defaults.HeartbeatInterval
	}
	if policy.WriteTimeout <= 0 {
		policy.WriteTimeout = defaults.WriteTimeout
	}
	if policy.MaxConnections <= 0 {
		policy.MaxConnections = defaults.MaxConnections
	}
	if policy.Reader == nil {
		policy.Reader = notifications
	}
	h := handler{notifications: notifications, verifier: verifier}
	router := chi.NewRouter()
	router.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get("X-Request-ID")
			if !validRequestID(id) {
				id = rand.Text()
			}
			w.Header().Set("X-Request-ID", id)
			next.ServeHTTP(w, r)
		})
	})
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	router.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if ready != nil {
			ctx, cancel := context.WithTimeout(r.Context(), time.Second)
			defer cancel()
			if err := ready(ctx); err != nil {
				writeError(w, http.StatusServiceUnavailable, "NOT_READY")
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	router.Get("/notifications", h.list)
	router.Post("/notifications/{id}/read", h.read)
	router.Get("/notifications/stream", h.stream(policy))
	return router
}

func validRequestID(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for _, c := range value {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == ':') {
			return false
		}
	}
	return true
}

func (h handler) authenticate(w http.ResponseWriter, r *http.Request) (uuid.UUID, auth.Claims, bool) {
	var claims auth.Claims
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, claims, false
	}
	parts := strings.Fields(headers[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, claims, false
	}
	claims, err := h.verifier.Verify(parts[1])
	if err != nil {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, claims, false
	}
	recipient, err := uuid.Parse(claims.Subject)
	if err != nil || recipient == uuid.Nil {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, claims, false
	}
	return recipient, claims, true
}

func (h handler) list(w http.ResponseWriter, r *http.Request) {
	recipient, _, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	var after int64
	var err error
	limit := int64(100)
	if raw := r.URL.Query().Get("after"); raw != "" {
		after, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || after < 0 {
			writeError(w, http.StatusBadRequest, "INVALID_CURSOR")
			return
		}
	}
	if raw := r.URL.Query().Get("limit"); raw != "" {
		limit, err = strconv.ParseInt(raw, 10, 32)
		if err != nil || limit < 1 || limit > 100 {
			writeError(w, http.StatusBadRequest, "INVALID_LIMIT")
			return
		}
	}
	rows, err := h.notifications.List(r.Context(), recipient, after, int32(limit))
	if err != nil {
		writeFailure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rows)
}

func (h handler) read(w http.ResponseWriter, r *http.Request) {
	recipient, _, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil || id == uuid.Nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST")
		return
	}
	result, err := h.notifications.MarkRead(r.Context(), recipient, id)
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, result)
	case errors.Is(err, domain.ErrNotificationNotFound):
		writeError(w, http.StatusNotFound, "NOTIFICATION_NOT_FOUND")
	default:
		writeFailure(w, err)
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Warn("write notification response failed", "status", status, "requestId", w.Header().Get("X-Request-ID"))
	}
}
func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "requestId": w.Header().Get("X-Request-ID")}})
}

func writeFailure(w http.ResponseWriter, err error) {
	if errors.Is(err, dbpool.ErrUnavailable) {
		writeError(w, http.StatusServiceUnavailable, "NOTIFICATION_UNAVAILABLE")
		return
	}
	writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR")
}
