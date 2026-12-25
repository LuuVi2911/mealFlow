package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"unicode"

	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/google/uuid"
)

func (h *Handler) checkout(w http.ResponseWriter, r *http.Request) {
	actor, ok := h.customer(w, r)
	if !ok {
		return
	}
	id, ok := orderID(w, r)
	if !ok {
		return
	}
	key, ok := idempotencyKey(w, r, false)
	if !ok {
		return
	}
	var input domain.CheckoutRequest
	if !decodeJSON(w, r, &input) {
		return
	}
	if input.QuoteID == uuid.Nil || input.ExpectedVersion < 1 {
		writeError(w, r, http.StatusBadRequest, "INVALID_CHECKOUT")
		return
	}
	result, err := h.quotes.Checkout(r.Context(), actor, id, key, input)
	respond(w, r, result.Status, json.RawMessage(result.Body), err)
}

func idempotencyKey(w http.ResponseWriter, r *http.Request, optional bool) (string, bool) {
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) == 0 && optional {
		return "", true
	}
	if len(keys) != 1 || keys[0] == "" || len(keys[0]) > 256 || strings.ContainsFunc(keys[0], func(c rune) bool { return unicode.IsControl(c) || unicode.IsSpace(c) }) {
		writeError(w, r, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY")
		return "", false
	}
	return keys[0], true
}
