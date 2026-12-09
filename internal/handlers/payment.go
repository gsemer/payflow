package handlers

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/ravikirankb/payflow/internal/model"
	"github.com/ravikirankb/payflow/internal/service"
)

type CreatePaymentRequest struct {
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

func (req CreatePaymentRequest) Validate() error {
	var validationErrors model.ValidationErrors

	if req.Amount <= 0 {
		validationErrors.Add("amount", "must be greater than zero")
	}

	if len(req.Currency) != 3 {
		validationErrors.Add("currency", "must be a 3-letter ISO code")
	}

	if strings.ToUpper(req.Currency) != req.Currency {
		validationErrors.Add("currency", "must be uppercase")
	}

	if len(validationErrors.Errors) > 0 {
		return validationErrors
	}
	return nil
}

type IdempotencyKey string

func (k IdempotencyKey) Validate() error {
	var validationErrors model.ValidationErrors

	if len(k) == 0 {
		validationErrors.Add("idempotency_key", "is required")
	}

	if len(k) > 255 {
		validationErrors.Add("idempotency_key", "must not exceed 255 bytes")
	}

	if len(validationErrors.Errors) > 0 {
		return validationErrors
	}

	return nil
}

func CreatePayment(svc *service.PaymentService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {

		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}

		key := IdempotencyKey(r.Header.Get("Idempotency-Key"))
		if err := key.Validate(); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}

		var req CreatePaymentRequest
		if err := DecodeJSON(w, r, &req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid request body")
			return
		}

		if err := req.Validate(); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}

		payment, err := svc.CreatePayment(
			r.Context(),
			req.Amount,
			req.Currency,
			string(key),
		)

		if err != nil {
			writeError(w, http.StatusInternalServerError, "failed to create payment")
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(payment)
	}
}
