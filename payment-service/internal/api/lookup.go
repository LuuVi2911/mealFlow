package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"unicode"

	"github.com/LuuVi2911/mealFlow/payment-service/internal/repository"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Lookup struct {
	store     *repository.Store
	tokenHash [sha256.Size]byte
}

func NewLookup(store *repository.Store, token string) (*Lookup, error) {
	if token == "" || strings.ContainsFunc(token, func(c rune) bool { return unicode.IsSpace(c) || unicode.IsControl(c) }) {
		return nil, errors.New("PAYMENT_ORDER_SERVICE_TOKEN must be one non-empty token")
	}
	return &Lookup{store: store, tokenHash: sha256.Sum256([]byte(token))}, nil
}

func (h *Lookup) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return
	}
	parts := strings.Fields(headers[0])
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return
	}
	presented := sha256.Sum256([]byte(parts[1]))
	if subtle.ConstantTimeCompare(presented[:], h.tokenHash[:]) != 1 {
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
		return
	}
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil || id == uuid.Nil {
		writeError(w, http.StatusBadRequest, "INVALID_ORDER_ID")
		return
	}
	raw, err := h.store.OutcomeByOrder(r.Context(), id)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, "PAYMENT_NOT_FOUND")
		return
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "PAYMENT_UNAVAILABLE")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(raw); err != nil {
		slog.Warn("write payment outcome failed")
	}
}

func writeError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": code}}); err != nil {
		slog.Warn("write payment lookup error failed")
	}
}
