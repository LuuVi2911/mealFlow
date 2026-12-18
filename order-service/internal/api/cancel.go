package api

import "net/http"

func (h *Handler) cancel(w http.ResponseWriter, r *http.Request) {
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
	result, err := h.drafts.Cancel(r.Context(), actor, id)
	respond(w, r, http.StatusOK, result, err)
}
