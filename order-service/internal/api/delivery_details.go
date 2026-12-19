package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
	"unicode"

	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func RegisterDeliveryDetails(router *chi.Mux, store *repository.Store, token string) error {
	if token == "" || strings.ContainsFunc(token, func(c rune) bool { return unicode.IsSpace(c) || unicode.IsControl(c) }) {
		return errors.New("ORDER_DELIVERY_SERVICE_TOKEN must be one non-empty token")
	}
	handler := deliveryDetailsHandler{store: store, tokenHash: sha256.Sum256([]byte(token))}
	router.Get("/internal/orders/{id}/delivery-details", handler.get)
	return nil
}

type deliveryDetailsHandler struct {
	store     *repository.Store
	tokenHash [sha256.Size]byte
}

func (h deliveryDetailsHandler) get(w http.ResponseWriter, r *http.Request) {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return
	}
	parts := strings.Fields(headers[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return
	}
	presented := sha256.Sum256([]byte(parts[1]))
	if subtle.ConstantTimeCompare(presented[:], h.tokenHash[:]) != 1 {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return
	}
	id, ok := orderID(w, r)
	if !ok {
		return
	}
	refs := r.URL.Query()["deliveryRef"]
	if len(refs) != 1 {
		writeError(w, r, http.StatusBadRequest, "INVALID_DELIVERY_REFERENCE")
		return
	}
	ref, err := uuid.Parse(refs[0])
	if err != nil || ref == uuid.Nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_DELIVERY_REFERENCE")
		return
	}
	result, err := h.store.FrozenDeliveryDetails(r.Context(), id, ref)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, r, http.StatusNotFound, "DELIVERY_DETAILS_NOT_FOUND")
		return
	}
	if err != nil {
		writeError(w, r, http.StatusServiceUnavailable, "DELIVERY_DETAILS_UNAVAILABLE")
		return
	}
	writeJSON(w, http.StatusOK, result)
}
