package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/application"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type offerHandler struct {
	driverHandler
	consent *application.Consent
}

func RegisterOffers(router *chi.Mux, consent *application.Consent, verifier *auth.Verifier) {
	h := offerHandler{driverHandler: driverHandler{verifier: verifier}, consent: consent}
	router.Get("/driver/offers", h.list)
	router.Post("/driver/offers/{offerId}/accept", h.decision("accept"))
	router.Post("/driver/offers/{offerId}/decline", h.decision("decline"))
}

func (h offerHandler) list(w http.ResponseWriter, r *http.Request) {
	driver, ok := h.driver(w, r)
	if !ok {
		return
	}
	offers, err := h.consent.List(r.Context(), driver)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR")
		return
	}
	writeJSON(w, http.StatusOK, offers)
}

func (h offerHandler) decision(action string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		driver, ok := h.driver(w, r)
		if !ok {
			return
		}
		offer, err := uuid.Parse(chi.URLParam(r, "offerId"))
		if err != nil || offer == uuid.Nil {
			writeError(w, http.StatusBadRequest, "INVALID_REQUEST")
			return
		}
		key, ok := driverCommandKey(w, r)
		if !ok || !decodeEmptyCommand(w, r) {
			return
		}
		result, err := h.consent.Decide(r.Context(), driver, offer, action, key)
		switch {
		case err == nil:
			writeJSON(w, http.StatusOK, result)
		case errors.Is(err, domain.ErrOfferNotFound):
			writeError(w, http.StatusNotFound, "OFFER_NOT_FOUND")
		case errors.Is(err, domain.ErrOfferConflict):
			writeError(w, http.StatusConflict, "OFFER_CONFLICT")
		case errors.Is(err, domain.ErrCommandConflict):
			writeError(w, http.StatusConflict, "IDEMPOTENCY_CONFLICT")
		default:
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR")
		}
	}
}

func emptyObject(raw []byte) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return true
	}
	var fields map[string]json.RawMessage
	return json.Unmarshal(raw, &fields) == nil && fields != nil && len(fields) == 0
}

func driverCommandKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) > 1 || len(keys) == 1 && !validRequestID(keys[0]) {
		writeError(w, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY")
		return "", false
	}
	if len(keys) == 1 {
		return keys[0], true
	}
	return "", true
}

func decodeEmptyCommand(w http.ResponseWriter, r *http.Request) bool {
	if r.ContentLength == 0 {
		return true
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1024))
	if err != nil || !emptyObject(body) {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST")
		return false
	}
	return true
}
