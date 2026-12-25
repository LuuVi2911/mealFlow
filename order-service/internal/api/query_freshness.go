package api

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"

	"github.com/LuuVi2911/mealFlow/order-service/internal/repository"
	"github.com/go-chi/chi/v5"
)

// RegisterQueryFreshness serves a private publication check for the Query projector.
func RegisterQueryFreshness(router *chi.Mux, store *repository.Store, token string) error {
	if token == "" {
		return nil
	}
	if strings.ContainsAny(token, " \t\r\n") {
		return errors.New("invalid Order Query service token")
	}
	router.Get("/internal/order-query/publication", func(w http.ResponseWriter, r *http.Request) {
		headers := r.Header.Values("Authorization")
		if len(headers) != 1 || subtle.ConstantTimeCompare([]byte(headers[0]), []byte("Bearer "+token)) != 1 {
			writeError(w, r, http.StatusUnauthorized, "UNAUTHENTICATED")
			return
		}
		current, err := store.ViewPublicationReady(r.Context())
		if err != nil || !current {
			writeError(w, r, http.StatusServiceUnavailable, "ORDER_PUBLICATION_UNAVAILABLE")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return nil
}
