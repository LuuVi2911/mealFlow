package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strings"
	"time"
	"unicode"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/application"
	"github.com/LuuVi2911/mealFlow/delivery-service/internal/domain"
	"github.com/go-chi/chi/v5"
)

const maxQuoteBody = 64 * 1024

type handler struct {
	intake         *application.Intake
	routes         *domain.RouteTable
	orderTokenHash [sha256.Size]byte
}

func NewRouter(routes *domain.RouteTable, orderToken string, ready func(context.Context) error, intake *application.Intake) (*chi.Mux, error) {
	if routes == nil {
		return nil, errors.New("missing route table")
	}
	invalidToken := strings.ContainsFunc(orderToken, func(c rune) bool {
		return unicode.IsSpace(c) || unicode.IsControl(c)
	})
	if orderToken == "" || invalidToken {
		return nil, errors.New("DELIVERY_ORDER_SERVICE_TOKEN must be one non-empty token")
	}

	h := &handler{
		intake:         intake,
		routes:         routes,
		orderTokenHash: sha256.Sum256([]byte(orderToken)),
	}
	router := chi.NewRouter()
	router.Use(requestIdentity)
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	router.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if ready != nil {
			ctx, cancel := context.WithTimeout(r.Context(), time.Second)
			defer cancel()
			if err := ready(ctx); err != nil {
				writeError(w, http.StatusServiceUnavailable, "NOT_READY")
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	router.Post("/internal/delivery/quote", h.quote)
	router.Get("/internal/delivery/orders/{orderId}/recovery/{requestId}", h.deliveryRecovery)
	return router, nil
}

func requestIdentity(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := r.Header.Get("X-Request-ID")
		if !validRequestID(requestID) {
			requestID = rand.Text()
		}
		w.Header().Set("X-Request-ID", requestID)
		next.ServeHTTP(w, r)
	})
}

func validRequestID(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for _, c := range value {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			c == '-' || c == '_' || c == '.' || c == ':') {
			return false
		}
	}
	return true
}

func (h *handler) authenticatedOrder(r *http.Request) bool {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		return false
	}
	parts := strings.Fields(headers[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return false
	}
	// Hash both sides to fixed-length digests before comparison. Public JWTs,
	// caller-supplied identity headers and other service tokens grant no access.
	presented := sha256.Sum256([]byte(parts[1]))
	return subtle.ConstantTimeCompare(presented[:], h.orderTokenHash[:]) == 1
}

type quoteRequest struct {
	PickupID      string `json:"pickupId"`
	DestinationID string `json:"destinationId"`
}

func (h *handler) quote(w http.ResponseWriter, r *http.Request) {
	if !h.authenticatedOrder(r) {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return
	}

	var request quoteRequest
	if !decodeBody(w, r, &request) {
		return
	}
	if request.PickupID == "" || request.DestinationID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST")
		return
	}

	quote, err := h.routes.Quote(request.PickupID, request.DestinationID)
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, quote)
	case errors.Is(err, domain.ErrInvalidLocation):
		writeError(w, http.StatusUnprocessableEntity, "INVALID_LOCATION")
	case errors.Is(err, domain.ErrOutsideDeliveryZone):
		writeError(w, http.StatusUnprocessableEntity, "OUTSIDE_DELIVERY_ZONE")
	default:
		slog.Error("route quote failed", "requestId", w.Header().Get("X-Request-ID"))
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR")
	}
}

func decodeBody(w http.ResponseWriter, r *http.Request, request any) bool {
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxQuoteBody)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(request); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE")
			return false
		}
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST")
		return false
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE")
			return false
		}
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST")
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Warn("write delivery response failed", "status", status, "requestId", w.Header().Get("X-Request-ID"))
	}
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]string{
			"code":      code,
			"requestId": w.Header().Get("X-Request-ID"),
		},
	})
}

func writeFailure(w http.ResponseWriter, err error) {
	if errors.Is(err, dbpool.ErrUnavailable) {
		writeError(w, http.StatusServiceUnavailable, "DELIVERY_UNAVAILABLE")
		return
	}
	writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR")
}
