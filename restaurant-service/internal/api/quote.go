package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"
	"unicode"

	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
)

func validateOrderToken(token string) error {
	if token == "" || strings.ContainsFunc(token, func(c rune) bool { return unicode.IsSpace(c) || unicode.IsControl(c) }) {
		return errors.New("RESTAURANT_ORDER_SERVICE_TOKEN must be one non-empty token")
	}
	return nil
}

func (h *Handler) authenticatedOrder(r *http.Request) bool {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		return false
	}
	parts := strings.Fields(headers[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return false
	}
	presented := sha256.Sum256([]byte(parts[1]))
	return subtle.ConstantTimeCompare(presented[:], h.orderTokenHash[:]) == 1
}

func (h *Handler) restaurantQuote(w http.ResponseWriter, r *http.Request) {
	if !h.authenticatedOrder(r) {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return
	}
	id, ok := restaurantID(w, r)
	if !ok {
		return
	}
	var request quotes.RestaurantRequest
	if !decodeCommand(w, r, &request) {
		return
	}
	quote, err := h.quotes.Quote(r.Context(), id, request)
	switch {
	case errors.Is(err, domain.ErrRestaurantClosed):
		writeError(w, r, http.StatusUnprocessableEntity, "RESTAURANT_CLOSED")
	case errors.Is(err, domain.ErrQuoteItems):
		writeError(w, r, http.StatusUnprocessableEntity, "INVALID_ITEMS")
	case errors.Is(err, domain.ErrQuoteOptions):
		writeError(w, r, http.StatusUnprocessableEntity, "INVALID_OPTIONS")
	case errors.Is(err, domain.ErrQuoteCurrency):
		writeError(w, r, http.StatusUnprocessableEntity, "CURRENCY_MISMATCH")
	case errors.Is(err, domain.ErrQuoteAmount):
		writeError(w, r, http.StatusUnprocessableEntity, "INVALID_AMOUNT")
	default:
		respondCatalog(w, r, quote, err)
	}
}
