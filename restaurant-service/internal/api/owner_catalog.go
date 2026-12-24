package api

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/application"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/domain"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

func (h *Handler) ownerCommand(w http.ResponseWriter, r *http.Request) (application.Command, bool) {
	owner, ok := h.owner(w, r)
	if !ok {
		return application.Command{}, false
	}
	restaurant, ok := restaurantID(w, r)
	if !ok {
		return application.Command{}, false
	}
	ids := requestIDs(r)
	return application.Command{OwnerID: owner, RestaurantID: restaurant, RequestID: ids.requestID, CorrelationID: ids.correlationID}, true
}

func foodID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "foodId"))
	if err != nil || id == uuid.Nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_FOOD_ID")
		return uuid.Nil, false
	}
	return id, true
}

func decodeCommand(w http.ResponseWriter, r *http.Request, body any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(body); err != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_BODY")
		return false
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		writeError(w, r, http.StatusBadRequest, "INVALID_BODY")
		return false
	}
	return true
}

func respondOwner(w http.ResponseWriter, r *http.Request, status int, value any, err error) {
	switch {
	case err == nil:
		writeJSON(w, status, value)
	case errors.Is(err, domain.ErrRestaurantNotFound):
		writeError(w, r, http.StatusNotFound, "RESTAURANT_NOT_FOUND")
	case errors.Is(err, domain.ErrFoodNotFound):
		writeError(w, r, http.StatusNotFound, "FOOD_NOT_FOUND")
	case errors.Is(err, domain.ErrTicketNotFound):
		writeError(w, r, http.StatusNotFound, "TICKET_NOT_FOUND")
	case errors.Is(err, domain.ErrKitchenConflict):
		writeError(w, r, http.StatusConflict, "KITCHEN_CONFLICT")
	case errors.Is(err, domain.ErrKitchenIdempotencyConflict):
		writeError(w, r, http.StatusConflict, "IDEMPOTENCY_CONFLICT")
	case errors.Is(err, domain.ErrCatalogConflict):
		writeError(w, r, http.StatusConflict, "CATALOG_CONFLICT")
	case errors.Is(err, domain.ErrInvalidFood):
		writeError(w, r, http.StatusUnprocessableEntity, "INVALID_CATALOG_INPUT")
	case errors.Is(err, dbpool.ErrUnavailable):
		writeError(w, r, http.StatusServiceUnavailable, "RESTAURANT_UNAVAILABLE")
	default:
		slog.Error("owner catalog operation failed", "requestId", requestIDs(r).requestID)
		writeError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR")
	}
}

func (h *Handler) ownerFoods(w http.ResponseWriter, r *http.Request) {
	cmd, ok := h.ownerCommand(w, r)
	if !ok {
		return
	}
	page, ok := pageFromRequest(w, r)
	if !ok {
		return
	}
	result, err := h.store.OwnerMenu(r.Context(), cmd.RestaurantID, cmd.OwnerID, page)
	respondOwner(w, r, http.StatusOK, result, err)
}

func (h *Handler) createFood(w http.ResponseWriter, r *http.Request) {
	cmd, ok := h.ownerCommand(w, r)
	if !ok {
		return
	}
	body := struct {
		FoodID         uuid.UUID       `json:"foodId"`
		CategoryID     uuid.UUID       `json:"categoryId"`
		Name           string          `json:"name"`
		Description    string          `json:"description"`
		UnitPriceMinor *int64          `json:"unitPriceMinor"`
		Currency       string          `json:"currency"`
		Options        json.RawMessage `json:"options"`
		Available      bool            `json:"available"`
	}{Available: true, Options: json.RawMessage("[]")}
	if !decodeCommand(w, r, &body) {
		return
	}
	if body.UnitPriceMinor == nil {
		writeError(w, r, http.StatusBadRequest, "MISSING_PRICE")
		return
	}
	fields := domain.FoodFields{CategoryID: body.CategoryID, Name: body.Name, Description: body.Description, UnitPriceMinor: *body.UnitPriceMinor, Currency: body.Currency, Options: body.Options, Available: body.Available}
	result, err := h.catalog.Create(r.Context(), cmd, body.FoodID, fields)
	respondOwner(w, r, http.StatusCreated, result, err)
}

func (h *Handler) updateFood(w http.ResponseWriter, r *http.Request) {
	cmd, ok := h.ownerCommand(w, r)
	if !ok {
		return
	}
	id, ok := foodID(w, r)
	if !ok {
		return
	}
	var patch domain.FoodPatch
	if !decodeCommand(w, r, &patch) {
		return
	}
	if patch.ExpectedVersion < 1 {
		writeError(w, r, http.StatusBadRequest, "INVALID_VERSION")
		return
	}
	result, err := h.catalog.Update(r.Context(), cmd, id, patch)
	respondOwner(w, r, http.StatusOK, result, err)
}

func (h *Handler) archiveFood(w http.ResponseWriter, r *http.Request) {
	cmd, ok := h.ownerCommand(w, r)
	if !ok {
		return
	}
	id, ok := foodID(w, r)
	if !ok {
		return
	}
	var body struct {
		ExpectedVersion int64 `json:"expectedVersion"`
	}
	if !decodeCommand(w, r, &body) {
		return
	}
	if body.ExpectedVersion < 1 {
		writeError(w, r, http.StatusBadRequest, "INVALID_VERSION")
		return
	}
	result, err := h.catalog.Archive(r.Context(), cmd, id, body.ExpectedVersion)
	respondOwner(w, r, http.StatusOK, result, err)
}

func (h *Handler) updateDescription(w http.ResponseWriter, r *http.Request) {
	cmd, ok := h.ownerCommand(w, r)
	if !ok {
		return
	}
	var body struct {
		ExpectedVersion int64   `json:"expectedVersion"`
		Description     *string `json:"description"`
	}
	if !decodeCommand(w, r, &body) {
		return
	}
	if body.ExpectedVersion < 1 || body.Description == nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_BODY")
		return
	}
	result, err := h.catalog.UpdateDescription(r.Context(), cmd, *body.Description, body.ExpectedVersion)
	respondOwner(w, r, http.StatusOK, result, err)
}
