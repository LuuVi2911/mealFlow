package api

import (
	"io"
	"net/http"
	"strings"
	"unicode"

	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

func (h *Handler) ownerTickets(w http.ResponseWriter, r *http.Request) {
	cmd, ok := h.ownerCommand(w, r)
	if !ok {
		return
	}
	page, ok := pageFromRequest(w, r)
	if !ok {
		return
	}
	result, err := h.kitchen.Queue(r.Context(), cmd, page)
	respondOwner(w, r, http.StatusOK, result, err)
}

func (h *Handler) kitchenAction(w http.ResponseWriter, r *http.Request) {
	cmd, ok := h.ownerCommand(w, r)
	if !ok {
		return
	}
	orderID, err := uuid.Parse(chi.URLParam(r, "orderId"))
	if err != nil || orderID == uuid.Nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_ORDER_ID")
		return
	}
	action := domain.KitchenAction(chi.URLParam(r, "action"))
	if !action.OwnerAction() {
		writeError(w, r, http.StatusNotFound, "INVALID_KITCHEN_ACTION")
		return
	}
	var key string
	headers := r.Header.Values("Idempotency-Key")
	if len(headers) > 0 {
		if len(headers) != 1 || headers[0] == "" || len(headers[0]) > 256 || strings.ContainsFunc(headers[0], func(c rune) bool { return unicode.IsControl(c) || unicode.IsSpace(c) }) {
			writeError(w, r, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY")
			return
		}
		key = headers[0]
	}
	if r.Body != nil {
		var first [1]byte
		n, err := io.ReadFull(r.Body, first[:])
		if n != 0 || err != io.EOF {
			writeError(w, r, http.StatusBadRequest, "INVALID_BODY")
			return
		}
	}
	result, err := h.kitchen.Action(r.Context(), cmd, orderID, action, key)
	respondOwner(w, r, http.StatusOK, result, err)
}
