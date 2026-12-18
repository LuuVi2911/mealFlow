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
	// Quote has no client-supplied terms. Reject a nonempty body even if chunked.
	if r.Body != nil {
		var first [1]byte
		n, err := io.ReadFull(r.Body, first[:])
		if n != 0 || err != io.EOF {
			writeError(w, r, http.StatusBadRequest, "INVALID_BODY")
			return
		}
	}
	result, err := h.quotes.Quote(r.Context(), actor, id)
	respond(w, r, http.StatusOK, result, err)
}
