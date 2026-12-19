package api

import (
	"errors"
	"net/http"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/application"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type fulfilmentHandler struct {
	driverHandler
	fulfilment *application.Fulfilment
}

func RegisterFulfilment(router *chi.Mux, fulfilment *application.Fulfilment, verifier *auth.Verifier) {
	h := fulfilmentHandler{driverHandler: driverHandler{verifier: verifier}, fulfilment: fulfilment}
	router.Get("/driver/delivery", h.active)
	for _, action := range []string{"pickup", "start", "complete", "fail"} {
		router.Post("/driver/deliveries/{id}/"+action, h.action(action))
	}
}

func (h fulfilmentHandler) active(w http.ResponseWriter, r *http.Request) {
	driver, ok := h.driver(w, r)
	if !ok {
		return
	}
	result, err := h.fulfilment.Active(r.Context(), driver)
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, result)
	case errors.Is(err, domain.ErrDeliveryNotFound):
		writeError(w, http.StatusNotFound, "DELIVERY_NOT_FOUND")
	case errors.Is(err, domain.ErrDetailsUnavailable):
		writeError(w, http.StatusServiceUnavailable, "DELIVERY_DETAILS_UNAVAILABLE")
	default:
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR")
	}
}

func (h fulfilmentHandler) action(action string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		driver, ok := h.driver(w, r)
		if !ok {
			return
		}
		delivery, err := uuid.Parse(chi.URLParam(r, "id"))
		if err != nil || delivery == uuid.Nil {
			writeError(w, http.StatusBadRequest, "INVALID_REQUEST")
			return
		}
		key, ok := driverCommandKey(w, r)
		if !ok {
			return
		}
		var reason string
		if action == "fail" {
			var body struct {
				Reason string `json:"reason"`
			}
			if !decodeBody(w, r, &body) {
				return
			}
			reason = body.Reason
		} else if !decodeEmptyCommand(w, r) {
			return
		}
		result, err := h.fulfilment.Action(r.Context(), driver, delivery, action, reason, key)
		switch {
		case err == nil:
			writeJSON(w, http.StatusOK, result)
		case errors.Is(err, domain.ErrDeliveryNotFound):
			writeError(w, http.StatusNotFound, "DELIVERY_NOT_FOUND")
		case errors.Is(err, domain.ErrDeliveryConflict):
			writeError(w, http.StatusConflict, "DELIVERY_CONFLICT")
		case errors.Is(err, domain.ErrCommandConflict):
			writeError(w, http.StatusConflict, "IDEMPOTENCY_CONFLICT")
		case errors.Is(err, domain.ErrInvalidFailureReason):
			writeError(w, http.StatusUnprocessableEntity, "INVALID_FAILURE_REASON")
		default:
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR")
		}
	}
}
