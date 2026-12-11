package repository

import (
	"context"
	"database/sql"

	"github.com/ravikirankb/payflow/internal/model"
)

type IdempotencyRepository struct {
	db *sql.DB
}

func NewIdempotencyRepository(db *sql.DB) *IdempotencyRepository {
	return &IdempotencyRepository{db: db}
}

func (r *IdempotencyRepository) GetPaymentDetails(ctx context.Context, tx *sql.Tx, key string) (*model.IdempotencyKeys, error) {
	var obj model.IdempotencyKeys

	err := tx.QueryRowContext(
		ctx,
		`SELECT payment_id, request_hash FROM idempotency_keys WHERE idempotency_key = $1`,
		key,
	).Scan(&obj.PaymentId, &obj.RequestHash)

	if err == sql.ErrNoRows {
		return &model.IdempotencyKeys{}, nil
	}

	return &obj, ClassifyError(err)
}

func (r *IdempotencyRepository) Save(ctx context.Context, tx *sql.Tx, key, paymentID, requestHash string) error {
	_, err := tx.ExecContext(
		ctx,
		`INSERT INTO idempotency_keys (idempotency_key, payment_id, request_hash)
         VALUES ($1, $2, $3)`,
		key,
		paymentID,
		requestHash,
	)

	return ClassifyError(err)
}
