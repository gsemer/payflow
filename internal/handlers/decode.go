package handlers

import (
	"encoding/json"
	"net/http"
)

// maxBodyBytes bounds request bodies so a client can't exhaust memory with
// a huge payload. 16 KB is generous for a payment record.
const maxBodyBytes = 1 << 14 // 16KB

func DecodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields() // reject unexpected fields
	return decoder.Decode(dst)
}
