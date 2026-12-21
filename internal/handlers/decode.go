package handlers

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// maxBodyBytes bounds request bodies so a client can't exhaust memory with
// a huge payload. 16 KB is generous for a payment record.
const maxBodyBytes = 1 << 14 // 16KB

func DecodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields() // reject unexpected fields

	if err := decoder.Decode(dst); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return ErrRequestBodyTooLarge
		}

		return fmt.Errorf("%w: %v", ErrInvalidBody, err)
	}

	if err := decoder.Decode(dst); err != io.EOF {
		return fmt.Errorf("%w: request body must contain only a single JSON value", ErrInvalidBody)
	}

	return nil
}
