package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/user-service/internal/application"
	"github.com/LuuVi2911/mealFlow/user-service/internal/domain"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

const maxAuthBody = 64 * 1024

type Handler struct {
	registration *application.Registration
	login        *application.Login
}

func NewRouter(registration *application.Registration, login *application.Login, ready func(context.Context) error) http.Handler {
	handler := &Handler{registration: registration, login: login}
	router := chi.NewRouter()
	router.Use(requestIdentity)
	router.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	router.Get("/readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := ready(ctx); err != nil {
			writeError(w, r, http.StatusServiceUnavailable, "NOT_READY")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	router.Post("/auth/register", handler.register)
	router.Post("/auth/login", handler.authenticate)
	return router
}

type identityKey struct{}
type identity struct{ requestID, correlationID string }

func requestIdentity(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := validID(r.Header.Get("X-Request-ID"))
		if requestID == "" {
			requestID = uuid.NewString()
		}
		correlationID := validID(r.Header.Get("X-Correlation-ID"))
		if correlationID == "" {
			correlationID = requestID
		}
		w.Header().Set("X-Request-ID", requestID)
		ctx := context.WithValue(r.Context(), identityKey{}, identity{requestID, correlationID})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func validID(value string) string {
	if len(value) == 0 || len(value) > 128 {
		return ""
	}
	for _, c := range value {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == ':') {
			return ""
		}
	}
	return value
}

func requestIDs(r *http.Request) identity { return r.Context().Value(identityKey{}).(identity) }

func decodeJSON(w http.ResponseWriter, r *http.Request, value any) bool {
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		writeError(w, r, http.StatusBadRequest, "INVALID_REQUEST")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxAuthBody)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, r, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE")
		} else {
			writeError(w, r, http.StatusBadRequest, "INVALID_REQUEST")
		}
		return false
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		writeError(w, r, http.StatusBadRequest, "INVALID_REQUEST")
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Warn("write user response failed", "status", status)
	}
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "requestId": requestIDs(r).requestID}})
}

type registerRequest struct {
	Email           *string `json:"email"`
	Password        *string `json:"password"`
	InvitationToken string  `json:"invitationToken,omitempty"`
}

func (h *Handler) register(w http.ResponseWriter, r *http.Request) {
	var input registerRequest
	if !decodeJSON(w, r, &input) {
		return
	}
	if input.Email == nil || input.Password == nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_REQUEST")
		return
	}
	ids := requestIDs(r)
	user, err := h.registration.Register(r.Context(), application.RegisterInput{
		Email: *input.Email, Password: *input.Password, InvitationToken: input.InvitationToken,
		RequestID: ids.requestID, CorrelationID: ids.correlationID,
	})
	switch {
	case err == nil:
		writeJSON(w, http.StatusCreated, user)
	case errors.Is(err, domain.ErrInvalidInput):
		writeError(w, r, http.StatusUnprocessableEntity, "INVALID_INPUT")
	case errors.Is(err, domain.ErrInvalidInvitation):
		writeError(w, r, http.StatusUnprocessableEntity, "INVALID_INVITATION")
	case errors.Is(err, domain.ErrEmailConflict):
		writeError(w, r, http.StatusConflict, "EMAIL_CONFLICT")
	case errors.Is(err, dbpool.ErrUnavailable):
		writeError(w, r, http.StatusServiceUnavailable, "USER_UNAVAILABLE")
	default:
		slog.Error("registration failed", "requestId", ids.requestID)
		writeError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR")
	}
}

type loginRequest struct {
	Email    *string `json:"email"`
	Password *string `json:"password"`
}

func (h *Handler) authenticate(w http.ResponseWriter, r *http.Request) {
	var input loginRequest
	if !decodeJSON(w, r, &input) {
		return
	}
	if input.Email == nil || input.Password == nil {
		writeError(w, r, http.StatusBadRequest, "INVALID_REQUEST")
		return
	}
	result, err := h.login.Authenticate(r.Context(), *input.Email, *input.Password)
	switch {
	case err == nil:
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, result)
	case errors.Is(err, domain.ErrBadCredentials):
		writeError(w, r, http.StatusUnauthorized, "INVALID_CREDENTIALS")
	case errors.Is(err, dbpool.ErrUnavailable):
		writeError(w, r, http.StatusServiceUnavailable, "USER_UNAVAILABLE")
	default:
		slog.Error("login failed", "requestId", requestIDs(r).requestID)
		writeError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR")
	}
}
