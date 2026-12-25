package api

import (
	"errors"
	"net/http"
	"strings"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/application"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type driverHandler struct {
	availability *application.Availability
	verifier     *auth.Verifier
}

func RegisterAvailability(router *chi.Mux, availability *application.Availability, verifier *auth.Verifier) {
	h := driverHandler{availability: availability, verifier: verifier}
	router.Get("/driver/availability", h.get)
	router.Put("/driver/availability", h.set)
}

func (h driverHandler) driver(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, false
	}
	parts := strings.Fields(headers[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, false
	}
	claims, err := h.verifier.Verify(parts[1])
	if err != nil {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, false
	}
	if claims.Role != auth.Driver {
		writeError(w, http.StatusForbidden, "FORBIDDEN")
		return uuid.Nil, false
	}
	id, err := uuid.Parse(claims.Subject)
	if err != nil || id == uuid.Nil {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return uuid.Nil, false
	}
	return id, true
}

func (h driverHandler) get(w http.ResponseWriter, r *http.Request) {
	id, ok := h.driver(w, r)
	if !ok {
		return
	}
	result, err := h.availability.Get(r.Context(), id)
	h.respond(w, result, err)
}

func (h driverHandler) set(w http.ResponseWriter, r *http.Request) {
	id, ok := h.driver(w, r)
	if !ok {
		return
	}
	var body struct {
		Status domain.AvailabilityStatus `json:"status"`
	}
	if !decodeBody(w, r, &body) {
		return
	}
	cause := w.Header().Get("X-Request-ID")
	correlation := r.Header.Get("X-Correlation-ID")
	if !validRequestID(correlation) {
		correlation = cause
	}
	result, err := h.availability.SetFromCommand(r.Context(), id, body.Status, correlation, cause)
	h.respond(w, result, err)
}

func (h driverHandler) respond(w http.ResponseWriter, result domain.DriverView, err error) {
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, result)
	case errors.Is(err, domain.ErrDriverNotFound):
		writeError(w, http.StatusNotFound, "DRIVER_NOT_FOUND")
	case errors.Is(err, domain.ErrAvailabilityConflict):
		writeError(w, http.StatusConflict, "AVAILABILITY_CONFLICT")
	case errors.Is(err, domain.ErrInvalidAvailability):
		writeError(w, http.StatusUnprocessableEntity, "INVALID_AVAILABILITY")
	default:
		writeFailure(w, err)
	}
}
