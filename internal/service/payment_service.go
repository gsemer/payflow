package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"

	"github.com/ravikirankb/payflow/internal/cache"
	"github.com/ravikirankb/payflow/internal/metrics"
	"github.com/ravikirankb/payflow/internal/model"
	"github.com/ravikirankb/payflow/internal/repository"
)

var PaymentConflictError = errors.New("request hash mismatch for idempotency key")

// Interfaces are defined here, where they are used, so tests can supply fakes.
type txBeginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

type paymentStore interface {
	CreateTx(ctx context.Context, tx *sql.Tx, payment *model.Payment) error
	GetByIDTx(ctx context.Context, tx *sql.Tx, id string) (*model.Payment, error)
}

type idempotencyStore interface {
	GetPaymentDetails(ctx context.Context, tx *sql.Tx, key string) (*model.IdempotencyKeys, error)
	Save(ctx context.Context, tx *sql.Tx, key, paymentID, requestHash string) error
}

type outboxStore interface {
	CreateTx(ctx context.Context, tx *sql.Tx, event *model.OutboxEvent) error
}

type idCache interface {
	GetPaymentID(ctx context.Context, key string) (string, error)
	SetPaymentID(ctx context.Context, key string, paymentID string) error
}

type PaymentService struct {
	db              txBeginner
	paymentRepo     paymentStore
	idempotencyRepo idempotencyStore
	outboxRepo      outboxStore
	paymentCache    idCache
}

func NewPaymentService(
	db *sql.DB,
	paymentRepo *repository.PaymentRepository,
	idempotencyRepo *repository.IdempotencyRepository,
	outboxRepo *repository.OutboxRepository,
) *PaymentService {
	return &PaymentService{
		db:              db,
		paymentRepo:     paymentRepo,
		idempotencyRepo: idempotencyRepo,
		outboxRepo:      outboxRepo,
	}
}

func (s *PaymentService) SetPaymentCache(c *cache.PaymentCache) {
	// Avoid storing a typed-nil pointer in the interface, which would defeat nil checks.
	if c == nil {
		s.paymentCache = nil
		return
	}
	s.paymentCache = c
}

func cacheKey(idempotencyKey string) string {
	return "payflow:idempotency:" + idempotencyKey
}

func (s *PaymentService) cachePaymentID(
	ctx context.Context,
	key string,
	paymentID string,
) {
	if s.paymentCache == nil {
		return
	}

	if err := s.paymentCache.SetPaymentID(ctx, cacheKey(key), paymentID); err != nil {
		slog.Warn("failed to cache payment ID",
			"error", err,
		)
	}
}

type PaymentResult struct {
	Payment  *model.Payment `json:"payment"`
	Replayed bool
}

func (s *PaymentService) CreatePayment(
	ctx context.Context,
	amount int64,
	currency string,
	idempotencyKey string,
	requestHash string,
) (*PaymentResult, error) {
	// Redis is an optimization. PostgreSQL remains authoritative.
	if s.paymentCache != nil {
		paymentID, err := s.paymentCache.GetPaymentID(
			ctx,
			cacheKey(idempotencyKey),
		)

		if err == nil && paymentID != "" {
			tx, txErr := s.db.BeginTx(ctx, nil)
			if txErr != nil {
				return nil, fmt.Errorf("begin tx: %w", repository.ClassifyError(err))
			}

			idemObj, idemErr := s.idempotencyRepo.GetPaymentDetails(ctx, tx, idempotencyKey)
			if idemErr != nil {
				_ = tx.Rollback()
				return nil, idemErr
			}

			if idemObj.RequestHash != "" && requestHash != idemObj.RequestHash {
				_ = tx.Rollback()
				return nil, PaymentConflictError
			}

			payment, getErr := s.paymentRepo.GetByIDTx(ctx, tx, paymentID)
			_ = tx.Rollback()

			if getErr == nil {
				return &PaymentResult{payment, true}, nil
			}

			if !errors.Is(getErr, sql.ErrNoRows) {
				return nil, getErr
			}

			// Stale cache entry: continue through PostgreSQL lookup.
		} else if err != nil && !errors.Is(err, redis.Nil) {
			slog.Warn("Redis lookup failed; falling back to PostgreSQL",
				"error", err,
			)
		}
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", repository.ClassifyError(err))
	}
	defer tx.Rollback()

	idemObj, err := s.idempotencyRepo.GetPaymentDetails(ctx, tx, idempotencyKey)

	if err != nil {
		return nil, err
	}

	if idemObj.PaymentId != "" {

		if idemObj.RequestHash != "" && requestHash != idemObj.RequestHash {
			return nil, PaymentConflictError
		}

		payment, err := s.paymentRepo.GetByIDTx(ctx, tx, idemObj.PaymentId)
		if err != nil {
			return nil, err
		}

		s.cachePaymentID(ctx, idempotencyKey, payment.ID)
		return &PaymentResult{payment, true}, nil
	}

	payment := &model.Payment{
		ID:       uuid.NewString(),
		Amount:   amount,
		Currency: currency,
		Status:   "PENDING",
	}

	if err := s.paymentRepo.CreateTx(ctx, tx, payment); err != nil {
		return nil, err
	}

	payload, err := json.Marshal(payment)
	if err != nil {
		return nil, err
	}

	event := &model.OutboxEvent{
		ID:          uuid.NewString(),
		EventType:   "PaymentCreated",
		AggregateID: payment.ID,
		Payload:     payload,
	}

	if err := s.outboxRepo.CreateTx(ctx, tx, event); err != nil {
		return nil, err
	}

	if err := s.idempotencyRepo.Save(
		ctx, tx, idempotencyKey, payment.ID, requestHash,
	); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			// Another request inserted this key first.
			_ = tx.Rollback()

			tx2, err := s.db.BeginTx(ctx, nil)
			if err != nil {
				return nil, fmt.Errorf("begin tx: %w", repository.ClassifyError(err))
			}
			defer tx2.Rollback()

			idemObj, err := s.idempotencyRepo.GetPaymentDetails(ctx, tx2, idempotencyKey)
			if err != nil {
				return nil, err
			}

			if idemObj.RequestHash != "" && requestHash != idemObj.RequestHash {
				return nil, PaymentConflictError
			}

			if idemObj.PaymentId == "" {
				return nil, errors.New(
					"idempotency key conflict but payment ID was not found",
				)
			}

			existingPayment, err := s.paymentRepo.GetByIDTx(
				ctx, tx2, idemObj.PaymentId,
			)
			if err != nil {
				return nil, err
			}

			s.cachePaymentID(ctx, idempotencyKey, existingPayment.ID)
			return &PaymentResult{existingPayment, true}, nil
		}

		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	metrics.PaymentsCreated.Inc()
	s.cachePaymentID(ctx, idempotencyKey, payment.ID)

	return &PaymentResult{payment, false}, nil
}
