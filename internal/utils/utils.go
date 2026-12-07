package utils

import (
	"crypto/sha256"
	"encoding/hex"
)

func GenerateRequestHash(body []byte) string {
	hash := sha256.Sum256(body)
	return hex.EncodeToString(hash[:])
}