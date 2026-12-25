package api

import (
	"errors"
	"net/http"

	"github.com/LuuVi2911/mealFlow/delivery-service/internal/application"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

func (h *handler) deliveryRecovery(w http.ResponseWriter, r *http.Request) {
	if !h.authenticatedOrder(r) {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return
	}
	order, err := uuid.Parse(chi.URLParam(r, "orderId"))
	request := chi.URLParam(r, "requestId")
	if err != nil || order == uuid.Nil || !validRequestID(request) {
		writeError(w, http.StatusBadRequest, "INVALID_RECOVERY_ID")
		return
	}
	if h.intake == nil {
		writeError(w, http.StatusServiceUnavailable, "DELIVERY_UNAVAILABLE")
		return
	}
	result, err := h.intake.Lookup(r.Context(), order, request)
	if errors.Is(err, application.ErrRecoveryMismatch) {
		writeError(w, http.StatusConflict, "RECOVERY_MISMATCH")
		return
	}
	if err != nil {
		writeFailure(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
