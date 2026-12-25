package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/order-query-service/internal/projection"
	"github.com/google/uuid"
)

func NewRouter(store *projection.Store, verifier *auth.Verifier) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := store.Ready(r.Context()); err != nil {
			reply(w, http.StatusServiceUnavailable, map[string]string{"code": "ORDER_QUERY_UNAVAILABLE"})
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	read := func(w http.ResponseWriter, r *http.Request) {
		headers := r.Header.Values("Authorization")
		if len(headers) != 1 {
			reply(w, http.StatusUnauthorized, map[string]string{"code": "UNAUTHENTICATED"})
			return
		}
		fields := strings.Fields(headers[0])
		if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
			reply(w, http.StatusUnauthorized, map[string]string{"code": "UNAUTHENTICATED"})
			return
		}
		claims, err := verifier.Verify(fields[1])
		if err != nil {
			reply(w, http.StatusUnauthorized, map[string]string{"code": "UNAUTHENTICATED"})
			return
		}
		if claims.Role != auth.Customer {
			reply(w, http.StatusForbidden, map[string]string{"code": "FORBIDDEN"})
			return
		}
		customer, err := uuid.Parse(claims.Subject)
		if err != nil || customer == uuid.Nil {
			reply(w, http.StatusUnauthorized, map[string]string{"code": "UNAUTHENTICATED"})
			return
		}
		if id := r.PathValue("id"); id != "" {
			order, err := uuid.Parse(id)
			if err != nil || order == uuid.Nil {
				reply(w, http.StatusBadRequest, map[string]string{"code": "INVALID_ORDER_ID"})
				return
			}
			history, err := store.History(r.Context(), customer, order)
			readResult(w, map[string]any{"history": history}, err)
			return
		}
		limit := 20
		if r.URL.Query().Has("limit") {
			limit, _ = strconv.Atoi(r.URL.Query().Get("limit"))
		}
		page, err := store.List(r.Context(), customer, limit, r.URL.Query().Get("cursor"))
		readResult(w, page, err)
	}
	mux.HandleFunc("GET /orders", read)
	mux.HandleFunc("GET /orders/{id}/history", read)
	return mux
}

func readResult(w http.ResponseWriter, value any, err error) {
	switch {
	case err == nil:
		reply(w, http.StatusOK, value)
	case errors.Is(err, projection.ErrInvalidPage):
		reply(w, http.StatusBadRequest, map[string]string{"code": "INVALID_PAGE"})
	case errors.Is(err, projection.ErrNotFound):
		reply(w, http.StatusNotFound, map[string]string{"code": "ORDER_NOT_FOUND"})
	default:
		reply(w, http.StatusServiceUnavailable, map[string]string{"code": "ORDER_QUERY_UNAVAILABLE"})
	}
}

func reply(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Warn("Order Query response interrupted", "status", status)
	}
}
