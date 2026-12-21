package handlers

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/ravikirankb/payflow/internal/model"
	"github.com/ravikirankb/payflow/internal/service"
	"github.com/ravikirankb/payflow/internal/utils"
)

var supportedCurrencies = map[string]bool{
	"EUR": true, // Euro
	"USD": true, // US Dollar
	"GBP": true, // British Pound
	"JPY": true, // Japanese Yen
	"CHF": true, // Swiss Franc
	"CAD": true, // Canadian Dollar
	"AUD": true, // Australian Dollar
	"NZD": true, // New Zealand Dollar
	"CNY": true, // Chinese Yuan
	"HKD": true, // Hong Kong Dollar
	"SGD": true, // Singapore Dollar
	"INR": true, // Indian Rupee
	"KRW": true, // South Korean Won
	"SEK": true, // Swedish Krona
	"NOK": true, // Norwegian Krone
	"DKK": true, // Danish Krone
	"PLN": true, // Polish Zloty
	"CZK": true, // Czech Koruna
	"HUF": true, // Hungarian Forint
	"RON": true, // Romanian Leu
	"BGN": true, // Bulgarian Lev
	"TRY": true, // Turkish Lira
	"BRL": true, // Brazilian Real
	"MXN": true, // Mexican Peso
	"ZAR": true, // South African Rand
	"AED": true, // UAE Dirham
	"SAR": true, // Saudi Riyal
	"ILS": true, // Israeli New Shekel
	"THB": true, // Thai Baht
	"IDR": true, // Indonesian Rupiah
	"MYR": true, // Malaysian Ringgit
	"PHP": true, // Philippine Peso
	"VND": true, // Vietnamese Dong
	"ISK": true, // Icelandic Krona
	"UAH": true, // Ukrainian Hryvnia
	"CLP": true, // Chilean Peso
	"COP": true, // Colombian Peso
	"ARS": true, // Argentine Peso
	"EGP": true, // Egyptian Pound
	"PKR": true, // Pakistani Rupee
	"BDT": true, // Bangladeshi Taka
}

const maxPaymentAmount int64 = 100_000

type CreatePaymentRequest struct {
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

func (req CreatePaymentRequest) Validate() error {
	var validationErrors model.ValidationErrors

	if req.Amount <= 0 {
		validationErrors.Add("amount", "must be greater than zero")
	}
	if req.Amount > maxPaymentAmount {
		validationErrors.Add("amount", "exceeds maximum allowed amount")
	}

	if len(req.Currency) != 3 {
		validationErrors.Add("currency", "must be a 3-letter ISO code")
	}
	if strings.ToUpper(req.Currency) != req.Currency {
		validationErrors.Add("currency", "must be uppercase")
	}

	currency := strings.ToUpper(strings.TrimSpace(req.Currency))
	if !supportedCurrencies[currency] {
		validationErrors.Add("currency", "is not supported")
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
			respondError(w, r, ErrMethodNotAllowed)
			return
		}

		key := IdempotencyKey(r.Header.Get("Idempotency-Key"))
		if err := key.Validate(); err != nil {
			respondError(w, r, err)
			return
		}

		var req CreatePaymentRequest
		if err := DecodeJSON(w, r, &req); err != nil {
			respondError(w, r, err)
			return
		}

		if err := req.Validate(); err != nil {
			respondError(w, r, err)
			return
		}

		payment, err := svc.CreatePayment(
			r.Context(),
			req.Amount,
			req.Currency,
			string(key),
			utils.GenerateRequestHash(req.Amount, req.Currency),
		)

		if err == service.PaymentConflictError {
			respondError(w, r, err)
			return
		}

		if err != nil {
			respondError(w, r, err)
			return
		}

		status := http.StatusCreated
		replayed := "false"

		if payment.Replayed {
			status = http.StatusOK
			replayed = "true"
		}

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Idempotency-Replayed", replayed)
		w.WriteHeader(status)

		_ = json.NewEncoder(w).Encode(payment.Payment)
	}
}
