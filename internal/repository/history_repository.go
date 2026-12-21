package repository

import (
	"context"
	"database/sql"

	"github.com/ravikirankb/payflow/internal/model"
)

type HistoryRepository struct {
	db *sql.DB
}

func NewHistoryRepository(db *sql.DB) *HistoryRepository {
	return &HistoryRepository{db: db}
}

func (hr *HistoryRepository) CreateTx(
	ctx context.Context,
	tx *sql.Tx,
	h *model.PaymentStatusHistory) error {

	query := `
			INSERT INTO payment_status_history (id, payment_id, from_status, to_status, reason)
			VALUES ($1, $2, $3, $4, $5)
			RETURNING created_at 
		`

	return ClassifyError(tx.QueryRowContext(
		ctx,
		query,
		&h.ID,
		&h.PaymentID,
		&h.FromStatus,
		&h.ToStatus,
		&h.Reason,
	).Scan(&h.CreatedAt))
}

func (hr *HistoryRepository) GetByPaymentIDTx(
	ctx context.Context,
	tx *sql.Tx,
	payment_id string) (*model.PaymentStatusHistory, error) {

	query := `
			SELECT id, payment_id, from_status, to_status, reason, created_at
			FROM payment_status_history
			WHERE payment_id = $1
		`

	var h model.PaymentStatusHistory

	err := tx.QueryRowContext(ctx, query, payment_id).Scan(
		&h.ID,
		&h.PaymentID,
		&h.FromStatus,
		&h.ToStatus,
		&h.Reason,
		&h.CreatedAt,
	)
	if err != nil {
		return nil, ClassifyError(err)
	}

	return &h, nil
}
