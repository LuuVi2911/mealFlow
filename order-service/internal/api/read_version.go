package api

import (
	"net/http"

	orderquery "github.com/LuuVi2911/mealFlow/contracts/orderquery/v1"
	"github.com/google/uuid"
)

func (h *Handler) checkReadVersion(w http.ResponseWriter, r *http.Request, customer, pathID uuid.UUID) bool {
	minimum, err := orderquery.ParseMinimum(r.URL.Query(), pathID)
	if err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_MIN_VERSION")
		return false
	}
	if minimum.Version == 0 {
		return true
	}
	version, err := h.drafts.ReadVersion(r.Context(), customer, minimum.OrderID)
	if err != nil {
		respond(w, r, 0, nil, err)
		return false
	}
	if version < minimum.Version {
		writeError(w, r, http.StatusServiceUnavailable, "ORDER_VERSION_UNAVAILABLE")
		return false
	}
	return true
}
