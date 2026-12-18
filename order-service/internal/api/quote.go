package api

import (
	"io"
	"net/http"
)

func (h *Handler) quote(w http.ResponseWriter, r *http.Request) {
	actor, ok := h.customer(w, r)
	if !ok {
		return
	}
	id, ok := orderID(w, r)
	if !ok {
		return
	}
	if !requireEmptyBody(w, r) {
		return
	}
	result, err := h.quotes.Quote(r.Context(), actor, id)
	respond(w, r, http.StatusOK, result, err)
}

// Commands with no input reject any nonempty body even if it is chunked.
func requireEmptyBody(w http.ResponseWriter, r *http.Request) bool {
	if r.Body == nil {
		return true
	}
	var first [1]byte
	n, err := io.ReadFull(r.Body, first[:])
	if n != 0 || err != io.EOF {
		writeError(w, r, http.StatusBadRequest, "INVALID_BODY")
		return false
	}
	return true
}
