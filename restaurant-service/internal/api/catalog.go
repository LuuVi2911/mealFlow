// Package api exposes Restaurant's HTTP boundary.
package api

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/application"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type Handler struct {
	store          *repository.Store
	catalog        *application.Catalog
	verifier       *auth.Verifier
	quotes         *application.Quotes
	kitchen        *application.Kitchen
	orderTokenHash [sha256.Size]byte
}

func NewRouter(store *repository.Store, verifier *auth.Verifier, orderToken string, clock func() time.Time, kitchen *application.Kitchen) (http.Handler, error) {
	if err := validateOrderToken(orderToken); err != nil {
		return nil, err
	}
	h := &Handler{store: store, catalog: application.NewCatalog(store), kitchen: kitchen, verifier: verifier, quotes: application.NewQuotes(store, clock), orderTokenHash: sha256.Sum256([]byte(orderToken))}
	router := chi.NewRouter()
	router.Use(requestIdentity)
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	router.Get("/readyz", h.ready)
	router.Get("/restaurants/{id}", h.profile)
	router.Get("/restaurants/{id}/menu", h.menu)
	router.Get("/owner/restaurants", h.ownerRestaurants)
	router.Patch("/owner/restaurants/{id}", h.updateDescription)
	router.Get("/owner/restaurants/{id}/foods", h.ownerFoods)
	router.Post("/owner/restaurants/{id}/foods", h.createFood)
	router.Patch("/owner/restaurants/{id}/foods/{foodId}", h.updateFood)
	router.Delete("/owner/restaurants/{id}/foods/{foodId}", h.archiveFood)
	router.Get("/owner/restaurants/{id}/orders", h.ownerTickets)
	router.Post("/owner/restaurants/{id}/orders/{orderId}/{action}", h.kitchenAction)
	router.Post("/internal/restaurants/{id}/quote", h.restaurantQuote)
	router.Get("/internal/restaurants/orders/{orderId}/recovery/{requestId}", h.kitchenRecovery)
	return router, nil
}

type identityKey struct{}
type identity struct{ requestID, correlationID string }

func requestIdentity(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := validID(r.Header.Get("X-Request-ID"))
		if requestID == "" {
			requestID = uuid.NewString()
		}
		correlationID := validID(r.Header.Get("X-Correlation-ID"))
		if correlationID == "" {
			correlationID = requestID
		}
		w.Header().Set("X-Request-ID", requestID)
		ctx := context.WithValue(r.Context(), identityKey{}, identity{requestID: requestID, correlationID: correlationID})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func validID(value string) string {
	if len(value) == 0 || len(value) > 128 {
		return ""
	}
	for _, c := range value {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == ':') {
			return ""
		}
	}
	return value
}

func requestIDs(r *http.Request) identity { return r.Context().Value(identityKey{}).(identity) }

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Warn("write restaurant response failed", "status", status)
	}
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "requestId": requestIDs(r).requestID}})
}

func (h *Handler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := h.store.Ready(ctx); err != nil {
		writeError(w, r, http.StatusServiceUnavailable, "NOT_READY")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func restaurantID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil || id == uuid.Nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_RESTAURANT_ID")
		return uuid.Nil, false
	}
	return id, true
}

func pageFromRequest(w http.ResponseWriter, r *http.Request) (domain.Page, bool) {
	page := domain.Page{Limit: domain.DefaultPageSize}
	values := r.URL.Query()
	if values.Has("limit") {
		limit, err := strconv.ParseInt(values.Get("limit"), 10, 32)
		if err != nil || limit < 1 || limit > domain.MaxPageSize {
			writeError(w, r, http.StatusBadRequest, "INVALID_PAGE")
			return domain.Page{}, false
		}
		page.Limit = int32(limit)
	}
	if values.Has("cursor") {
		cursor, err := uuid.Parse(values.Get("cursor"))
		if err != nil || cursor == uuid.Nil {
			writeError(w, r, http.StatusBadRequest, "INVALID_PAGE")
			return domain.Page{}, false
		}
		page.Cursor = cursor
	}
	return page, true
}

func respondCatalog(w http.ResponseWriter, r *http.Request, value any, err error) {
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, value)
	case errors.Is(err, domain.ErrRestaurantNotFound):
		writeError(w, r, http.StatusNotFound, "RESTAURANT_NOT_FOUND")
	case errors.Is(err, dbpool.ErrUnavailable):
		writeError(w, r, http.StatusServiceUnavailable, "RESTAURANT_UNAVAILABLE")
	default:
		slog.Error("restaurant catalog read failed", "requestId", requestIDs(r).requestID)
		writeError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR")
	}
}

func (h *Handler) profile(w http.ResponseWriter, r *http.Request) {
	id, ok := restaurantID(w, r)
	if !ok {
		return
	}
	restaurant, err := h.store.PublicRestaurant(r.Context(), id)
	respondCatalog(w, r, restaurant, err)
}

func (h *Handler) menu(w http.ResponseWriter, r *http.Request) {
	id, ok := restaurantID(w, r)
	if !ok {
		return
	}
	page, ok := pageFromRequest(w, r)
	if !ok {
		return
	}
	menu, err := h.store.PublicMenu(r.Context(), id, page)
	respondCatalog(w, r, menu, err)
}

// owner verifies the JWT at the service boundary; caller-supplied identity headers
// never establish owner identity, even when requests arrive via the gateway.
func (h *Handler) owner(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, false
	}
	fields := strings.Fields(headers[0])
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, false
	}
	claims, err := h.verifier.Verify(fields[1])
	if err != nil {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, false
	}
	if claims.Role != auth.RestaurantOwner {
		writeError(w, r, http.StatusForbidden, "FORBIDDEN")
		return uuid.Nil, false
	}
	id, err := uuid.Parse(claims.Subject)
	if err != nil {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, false
	}
	return id, true
}

func (h *Handler) ownerRestaurants(w http.ResponseWriter, r *http.Request) {
	ownerID, ok := h.owner(w, r)
	if !ok {
		return
	}
	page, ok := pageFromRequest(w, r)
	if !ok {
		return
	}
	result, err := h.store.OwnerRestaurants(r.Context(), ownerID, page)
	respondCatalog(w, r, result, err)
}
