package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/ravikirankb/payflow/internal/model"
	"github.com/ravikirankb/payflow/internal/repository"
	"github.com/ravikirankb/payflow/internal/service"
)

var (
	ErrMethodNotAllowed    = errors.New("method not allowed")
	ErrInvalidBody         = errors.New("invalid request body")
	ErrRequestBodyTooLarge = errors.New("request body too large")
)

type ErrorResponse struct {
	Error APIError `json:"error"`
}

type APIError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details any    `json:"details,omitempty"`
}

func writeError(w http.ResponseWriter, status int, message APIError, header http.Header) {
	for key, values := range header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(ErrorResponse{
		Error: message,
	})
}

func respondError(w http.ResponseWriter, r *http.Request, err error) {
	status, apiErr, header := mapError(err)
	if status >= 500 {
		slog.ErrorContext(r.Context(), "request failed",
			"method", r.Method,
			"path", r.URL.Path,
			"status", status,
			"error", err,
		)
	}
	writeError(w, status, apiErr, header)
}

func mapError(err error) (int, APIError, http.Header) {
	if errors.Is(err, context.Canceled) {
		return 499, APIError{Code: "request_cancelled", Message: "request cancelled"}, nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusGatewayTimeout, APIError{Code: "timeout", Message: "request timeout"}, nil
	}

	if errors.Is(err, ErrInvalidBody) {
		return http.StatusBadRequest, APIError{Code: "invalid_request_body", Message: "invalid request body"}, nil
	}
	if errors.Is(err, ErrRequestBodyTooLarge) {
		return http.StatusRequestEntityTooLarge, APIError{Code: "request_body_too_large", Message: "request body too large"}, nil
	}
	if errors.Is(err, ErrMethodNotAllowed) {
		return http.StatusMethodNotAllowed, APIError{Code: "method_not_allowed", Message: "method not allowed"}, nil
	}

	var validationErrs model.ValidationErrors
	if errors.As(err, &validationErrs) {
		return http.StatusBadRequest, APIError{
			Code:    "validation_failed",
			Message: "request validation failed",
			Details: validationErrs.Errors,
		}, nil
	}

	if errors.Is(err, service.PaymentConflictError) {
		return http.StatusConflict, APIError{
			Code:    "payment_conflict",
			Message: "payment conflict",
			Details: "the payment has already been processed",
		}, nil
	}

	if errors.Is(err, repository.ErrAlreadyExists) {
		return http.StatusConflict, APIError{Code: "already_exists", Message: "payment already exists"}, nil
	}
	if errors.Is(err, repository.ErrNotFound) {
		return http.StatusNotFound, APIError{Code: "not_found", Message: "payment not found"}, nil
	}
	if errors.Is(err, repository.ErrConstraintViolation) {
		return http.StatusUnprocessableEntity, APIError{Code: "constraint_violation", Message: "the request violates a data rule"}, nil
	}

	if errors.Is(err, repository.ErrDatabaseUnavailable) || errors.Is(err, repository.ErrDatabaseTimeout) {
		return http.StatusServiceUnavailable,
			APIError{Code: "service_unavailable", Message: "service temporarily unavailable"},
			http.Header{"Retry-After": {"5"}}
	}

	return http.StatusInternalServerError, APIError{Code: "internal_error", Message: "internal server error"}, nil
}
