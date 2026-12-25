package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/order-service/internal/application"
	"github.com/LuuVi2911/mealFlow/order-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type Handler struct {
	drafts   *application.Drafts
	quotes   *application.Quotes
	verifier *auth.Verifier
	ready    func(context.Context) error
}

type requestKey struct{}
type identity struct{ requestID, correlationID string }

func NewRouter(drafts *application.Drafts, verifier *auth.Verifier, ready func(context.Context) error, quotes *application.Quotes) *chi.Mux {
	h := &Handler{drafts: drafts, verifier: verifier, ready: ready, quotes: quotes}
	router := chi.NewRouter()
	router.Use(requestIdentity)
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	router.Get("/readyz", h.readiness)
	router.Post("/orders", h.create)
	router.Patch("/orders/{id}", h.edit)
	router.Post("/orders/{id}/quote", h.quote)
	router.Post("/orders/{id}/checkout", h.checkout)
	router.Post("/orders/{id}/cancel", h.cancel)
	router.Get("/orders", h.list)
	router.Get("/orders/{id}", h.get)
	router.Get("/orders/{id}/history", h.history)
	return router
}

func requestIdentity(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := validID(r.Header.Get("X-Request-ID"))
		if requestID == "" {
			requestID = uuid.NewString()
		}
		correlation := validID(r.Header.Get("X-Correlation-ID"))
		if correlation == "" {
			correlation = requestID
		}
		w.Header().Set("X-Request-ID", requestID)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestKey{}, identity{requestID, correlation})))
	})
}

func validID(s string) string {
	if len(s) == 0 || len(s) > 128 {
		return ""
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == ':') {
			return ""
		}
	}
	return s
}

func ids(r *http.Request) identity { return r.Context().Value(requestKey{}).(identity) }

func (h *Handler) customer(w http.ResponseWriter, r *http.Request) (application.RequestIdentity, bool) {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return application.RequestIdentity{}, false
	}
	parts := strings.Fields(headers[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return application.RequestIdentity{}, false
	}
	claims, err := h.verifier.Verify(parts[1])
	if err != nil {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return application.RequestIdentity{}, false
	}
	if claims.Role != auth.Customer {
		writeError(w, r, http.StatusForbidden, "FORBIDDEN")
		return application.RequestIdentity{}, false
	}
	subject, err := uuid.Parse(claims.Subject)
	if err != nil {
		writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
		return application.RequestIdentity{}, false
	}
	identity := ids(r)
	return application.RequestIdentity{CustomerID: subject, RequestID: identity.requestID, CorrelationID: identity.correlationID}, true
}

func orderID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil || id == uuid.Nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_ORDER_ID")
		return uuid.Nil, false
	}
	return id, true
}

func (h *Handler) readiness(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := h.ready(ctx); err != nil {
		writeError(w, r, http.StatusServiceUnavailable, "NOT_READY")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Warn("write order response failed", "status", status)
	}
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "requestId": ids(r).requestID}})
}

func respond(w http.ResponseWriter, r *http.Request, status int, value any, err error) {
	var rejected *domain.QuoteRejected
	switch {
	case errors.As(err, &rejected):
		writeError(w, r, http.StatusUnprocessableEntity, rejected.Code)
	case errors.Is(err, repository.ErrPoolUnavailable):
		writeError(w, r, http.StatusServiceUnavailable, "ORDER_UNAVAILABLE")
	case errors.Is(err, domain.ErrQuoteDependency):
		writeError(w, r, http.StatusServiceUnavailable, "QUOTE_DEPENDENCY_UNAVAILABLE")
	case errors.Is(err, domain.ErrIdempotencyConflict):
		writeError(w, r, http.StatusConflict, "IDEMPOTENCY_CONFLICT")
	case errors.Is(err, domain.ErrQuoteChanged):
		writeError(w, r, http.StatusConflict, "QUOTE_CHANGED")
	case err == nil:
		writeJSON(w, status, value)
	case errors.Is(err, domain.ErrOrderNotFound):
		writeError(w, r, http.StatusNotFound, "ORDER_NOT_FOUND")
	case errors.Is(err, domain.ErrDraftExpired):
		writeError(w, r, http.StatusGone, "DRAFT_EXPIRED")
	case errors.Is(err, domain.ErrDraftConflict):
		writeError(w, r, http.StatusConflict, "DRAFT_CONFLICT")
	case errors.Is(err, domain.ErrInvalidDraft):
		writeError(w, r, http.StatusUnprocessableEntity, "INVALID_DRAFT")
	default:
		slog.Error("order operation failed", "requestId", ids(r).requestID)
		writeError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR")
	}
}

func decodeJSON(w http.ResponseWriter, r *http.Request, body any) bool {
	content, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || content != "application/json" {
		writeError(w, r, http.StatusBadRequest, "INVALID_BODY")
		return false
	}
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

func (h *Handler) create(w http.ResponseWriter, r *http.Request) {
	actor, ok := h.customer(w, r)
	if !ok {
		return
	}
	actor.IdempotencyKey, ok = idempotencyKey(w, r, true)
	if !ok {
		return
	}
	var data *domain.DraftData
	if !decodeJSON(w, r, &data) {
		return
	}
	if data == nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_BODY")
		return
	}
	result, err := h.drafts.Create(r.Context(), actor, *data)
	respond(w, r, http.StatusCreated, result, err)
}

func (h *Handler) edit(w http.ResponseWriter, r *http.Request) {
	actor, ok := h.customer(w, r)
	if !ok {
		return
	}
	id, ok := orderID(w, r)
	if !ok {
		return
	}
	var input struct {
		ExpectedVersion int64               `json:"expectedVersion"`
		RestaurantID    json.RawMessage     `json:"restaurantId"`
		Items           *[]domain.DraftLine `json:"items"`
		RestaurantNote  *string             `json:"restaurantNote"`
		Delivery        json.RawMessage     `json:"delivery"`
	}
	if !decodeJSON(w, r, &input) {
		return
	}
	if input.ExpectedVersion < 1 {
		writeError(w, r, http.StatusBadRequest, "INVALID_VERSION")
		return
	}
	patch := domain.DraftPatch{ExpectedVersion: input.ExpectedVersion, Items: input.Items, RestaurantNote: input.RestaurantNote, SetRestaurant: input.RestaurantID != nil, SetDelivery: input.Delivery != nil}
	if patch.SetRestaurant && json.Unmarshal(input.RestaurantID, &patch.RestaurantID) != nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_RESTAURANT_ID")
		return
	}
	if patch.SetDelivery {
		decoder := json.NewDecoder(bytes.NewReader(input.Delivery))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&patch.Delivery); err != nil {
			writeError(w, r, http.StatusBadRequest, "INVALID_DELIVERY")
			return
		}
	}
	result, err := h.drafts.Edit(r.Context(), actor, id, patch)
	respond(w, r, http.StatusOK, result, err)
}

func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
	actor, ok := h.customer(w, r)
	if !ok {
		return
	}
	id, ok := orderID(w, r)
	if !ok {
		return
	}
	result, err := h.drafts.Get(r.Context(), actor.CustomerID, id)
	respond(w, r, http.StatusOK, result, err)
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	actor, ok := h.customer(w, r)
	if !ok {
		return
	}
	if !h.checkReadVersion(w, r, actor.CustomerID, uuid.Nil) {
		return
	}
	limit := int64(20)
	if r.URL.Query().Has("limit") {
		value, err := strconv.ParseInt(r.URL.Query().Get("limit"), 10, 32)
		if err != nil || value < 1 || value > 100 {
			writeError(w, r, http.StatusBadRequest, "INVALID_PAGE")
			return
		}
		limit = value
	}
	cursor := r.URL.Query().Get("cursor")
	if len(cursor) > 256 {
		writeError(w, r, http.StatusBadRequest, "INVALID_PAGE")
		return
	}
	result, err := h.drafts.List(r.Context(), actor.CustomerID, int32(limit), cursor)
	if errors.Is(err, domain.ErrInvalidDraft) {
		writeError(w, r, http.StatusBadRequest, "INVALID_PAGE")
		return
	}
	respond(w, r, http.StatusOK, result, err)
}

func (h *Handler) history(w http.ResponseWriter, r *http.Request) {
	actor, ok := h.customer(w, r)
	if !ok {
		return
	}
	id, ok := orderID(w, r)
	if !ok {
		return
	}
	if !h.checkReadVersion(w, r, actor.CustomerID, id) {
		return
	}
	history, err := h.drafts.History(r.Context(), actor.CustomerID, id)
	respond(w, r, http.StatusOK, map[string]any{"history": history}, err)
}
