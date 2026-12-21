package model

// Validator defines an interface for types/requests that can validate their
// own state and report validation errors.
type Validator interface {
	Validate() error
}
