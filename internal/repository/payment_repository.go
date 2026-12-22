package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/ravikirankb/payflow/internal/model"
)

type PaymentRepository struct {
	db *sql.DB
}

func NewPaymentRepository(db *sql.DB) *PaymentRepository {
	return &PaymentRepository{db: db}
}

func (r *PaymentRepository) Ping(ctx context.Context) error {
	return r.db.PingContext(ctx)
}

var (
	// resource errors
	ErrNotFound      = errors.New("payment not found")
	ErrAlreadyExists = errors.New("payment already exists")

	// infrastructure errors
	ErrDatabaseUnavailable = errors.New("database unavailable")
	ErrDatabaseTimeout     = errors.New("database timeout")
	ErrDatabaseError       = errors.New("database error")
	ErrConstraintViolation = errors.New("constraint violation")
)

func ClassifyError(err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	}

	// Connection died or was already closed.
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: %w", ErrDatabaseUnavailable, err)
	}

	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return fmt.Errorf("%w: %w", ErrDatabaseUnavailable, err)
	}

	// PostgreSQL errors.
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505":
			return fmt.Errorf("%w: %w", ErrAlreadyExists, err)
		case "23514", "23502":
			return fmt.Errorf("%w: %w", ErrConstraintViolation, err)
		}

		return fmt.Errorf("%w: %w", ErrDatabaseError, err)
	}

	// Network errors.
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return fmt.Errorf("%w: %w", ErrDatabaseTimeout, err)
		}

		return fmt.Errorf("%w: %w", ErrDatabaseUnavailable, err)
	}

	return err
}

func (r *PaymentRepository) BeginTx(ctx context.Context) (*sql.Tx, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, ClassifyError(err)
	}
	return tx, nil
}

func (r *PaymentRepository) CreateTx(
	ctx context.Context,
	tx *sql.Tx,
	p *model.Payment,
) error {
	query := `
        INSERT INTO payments (id, amount, currency, status)
        VALUES ($1, $2, $3, $4)
        RETURNING created_at
    `

	return ClassifyError(tx.QueryRowContext(
		ctx,
		query,
		p.ID,
		p.Amount,
		p.Currency,
		p.Status,
	).Scan(&p.CreatedAt))
}

func (r *PaymentRepository) GetByIDTx(ctx context.Context, tx *sql.Tx, id string) (*model.Payment, error) {
	query := `
        SELECT id, amount, currency, status, created_at
        FROM payments
        WHERE id = $1
    `

	var p model.Payment

	err := tx.QueryRowContext(ctx, query, id).Scan(
		&p.ID,
		&p.Amount,
		&p.Currency,
		&p.Status,
		&p.CreatedAt,
	)

	if err != nil {
		return nil, ClassifyError(err)
	}

	return &p, nil
}
