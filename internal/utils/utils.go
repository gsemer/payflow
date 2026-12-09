package utils

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// paymentRequestPayload gives request hashing a fixed field order, so
// semantically identical requests with differently-ordered JSON keys
// (e.g. {"amount":100,"currency":"INR"} vs {"currency":"INR","amount":100})
// hash to the same value instead of being treated as a payload mismatch.
type paymentRequestPayload struct {
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

func GenerateRequestHash(amount int64, currency string) string {
	data, _ := json.Marshal(paymentRequestPayload{Amount: amount, Currency: currency})

	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}
