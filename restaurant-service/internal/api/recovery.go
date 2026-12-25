package api

import (
	"errors"
	"net/http"

	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/application"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

func (h *Handler) kitchenRecovery(w http.ResponseWriter, r *http.Request) {
	if !h.authenticatedOrder(r) {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return
	}
	order, err := uuid.Parse(chi.URLParam(r, "orderId"))
	request := chi.URLParam(r, "requestId")
	if err != nil || order == uuid.Nil || validID(request) == "" {
		writeError(w, r, http.StatusBadRequest, "INVALID_RECOVERY_ID")
		return
	}
	if h.kitchen == nil {
		writeError(w, r, http.StatusServiceUnavailable, "RESTAURANT_UNAVAILABLE")
		return
	}
	result, err := h.kitchen.Lookup(r.Context(), order, request)
	if errors.Is(err, application.ErrRecoveryMismatch) {
		writeError(w, r, http.StatusConflict, "RECOVERY_MISMATCH")
		return
	}
	respondCatalog(w, r, result, err)
}
