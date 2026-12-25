package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	orderquery "github.com/LuuVi2911/mealFlow/contracts/orderquery/v1"
	"github.com/LuuVi2911/mealFlow/order-query-service/internal/projection"
	"github.com/google/uuid"
)

func NewRouter(store *projection.Store, verifier *auth.Verifier, freshness *projection.Freshness) http.Handler {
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
		var order uuid.UUID
		if id := r.PathValue("id"); id != "" {
			order, err = uuid.Parse(id)
			if err != nil || order == uuid.Nil {
				reply(w, http.StatusBadRequest, map[string]string{"code": "INVALID_ORDER_ID"})
				return
			}
		}
		minimum, err := orderquery.ParseMinimum(r.URL.Query(), order)
		if err != nil {
			reply(w, http.StatusBadRequest, map[string]string{"code": "INVALID_MIN_VERSION"})
			return
		}
		readView := func(ctx context.Context, selected *projection.Store) (any, error) {
			if minimum.Version > 0 {
				version, err := selected.ReadVersion(ctx, customer, minimum.OrderID)
				if err != nil {
					return nil, err
				}
				if version < minimum.Version {
					return nil, errMinimumUnavailable
				}
			}
			if order != uuid.Nil {
				history, err := selected.History(ctx, customer, order)
				return map[string]any{"history": history}, err
			}
			limit := 20
			if r.URL.Query().Has("limit") {
				limit, _ = strconv.Atoi(r.URL.Query().Get("limit"))
			}
			return selected.List(ctx, customer, limit, r.URL.Query().Get("cursor"))
		}
		if freshness != nil {
			value, replica, err := freshness.Read(r.Context(), readView)
			if err == nil {
				w.Header().Set("X-Order-Query-Fresh", "true")
				if replica {
					w.Header().Set("X-Order-Query-Source", "standby")
				} else {
					w.Header().Set("X-Order-Query-Source", "primary")
				}
			}
			readResult(w, value, err)
			return
		}
		value, err := readView(r.Context(), store)
		readResult(w, value, err)
	}
	mux.HandleFunc("GET /orders", read)
	mux.HandleFunc("GET /orders/{id}/history", read)
	return mux
}

var errMinimumUnavailable = errors.New("order version unavailable")

func readResult(w http.ResponseWriter, value any, err error) {
	switch {
	case err == nil:
		reply(w, http.StatusOK, value)
	case errors.Is(err, projection.ErrInvalidPage):
		reply(w, http.StatusBadRequest, map[string]string{"code": "INVALID_PAGE"})
	case errors.Is(err, projection.ErrNotFound):
		reply(w, http.StatusNotFound, map[string]string{"code": "ORDER_NOT_FOUND"})
	case errors.Is(err, errMinimumUnavailable):
		reply(w, http.StatusServiceUnavailable, map[string]string{"code": "ORDER_VERSION_UNAVAILABLE"})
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
