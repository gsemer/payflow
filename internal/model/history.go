package model

import (
	"context"
	"database/sql"
	"time"
)

type PaymentStatusHistory struct {
	ID         string    `json:"id"`
	PaymentID  string    `json:"payment_id"`
	FromStatus string    `json:"from_status"`
	ToStatus   string    `json:"to_status"`
	Reason     string    `json:"reason,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

type HistoryRepository interface {
	CreateTx(ctx context.Context, tx *sql.Tx, h *PaymentStatusHistory) error
	GetByPaymentIDTx(ctx context.Context, tx *sql.Tx, payment_id string) (*PaymentStatusHistory, error)
}
