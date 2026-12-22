package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/joho/godotenv"

	"github.com/ravikirankb/payflow/internal/cache"
	"github.com/ravikirankb/payflow/internal/repository"
	"github.com/ravikirankb/payflow/internal/utils"
)

// defaultTestDSN points at the payflow_test database created by `make infra-up`.
// Tests never fall back to the payflow development database.
const defaultTestDSN = "postgres://postgres:postgres@localhost:5432/payflow_test?sslmode=disable"

func setupIntegrationTestService(t *testing.T) (*PaymentService, *sql.DB) {
	t.Helper()

	_ = godotenv.Load()

	dsn := os.Getenv("PAYFLOW_TEST_DSN")
	if dsn == "" {
		dsn = defaultTestDSN
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}

	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetConnMaxIdleTime(1 * time.Minute)

	if err := db.Ping(); err != nil {
		db.Close()
		t.Fatalf("postgres unavailable: %v", err)
	}

	paymentRepo := repository.NewPaymentRepository(db)
	idempotencyRepo := repository.NewIdempotencyRepository(db)
	outboxRepo := repository.NewOutboxRepository(db)

	svc := NewPaymentService(
		db,
		paymentRepo,
		idempotencyRepo,
		outboxRepo,
	)

	return svc, db
}

func setupIntegrationTestServiceWithCache(t *testing.T) (*PaymentService, *sql.DB) {
	t.Helper()

	svc, db := setupIntegrationTestService(t)

	redisAddr := os.Getenv("PAYFLOW_TEST_REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	paymentCache := cache.NewPaymentCache(redisAddr)

	pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := paymentCache.Ping(pingCtx); err != nil {
		_ = paymentCache.Close()
		db.Close()
		t.Skipf("redis not available at %s: %v", redisAddr, err)
	}

	t.Cleanup(func() { _ = paymentCache.Close() })

	svc.SetPaymentCache(paymentCache)

	return svc, db
}

// cleanupByIdempotencyKey deletes every row created by CreatePayment for
// idempotency keys matching keyPattern (a LIKE pattern; pass the exact key
// with no wildcards to match a single key). Best-effort: logs on failure
// instead of failing the test, since this runs during teardown.
func cleanupByIdempotencyKey(t *testing.T, db *sql.DB, keyPattern string) {
	t.Helper()

	ctx := context.Background()

	if _, err := db.ExecContext(ctx,
		`DELETE FROM outbox_events WHERE aggregate_id IN (
			SELECT payment_id FROM idempotency_keys WHERE idempotency_key LIKE $1
		)`, keyPattern,
	); err != nil {
		t.Logf("cleanup: failed to delete outbox events: %v", err)
	}

	rows, err := db.QueryContext(ctx,
		`SELECT payment_id FROM idempotency_keys WHERE idempotency_key LIKE $1`, keyPattern,
	)
	if err != nil {
		t.Logf("cleanup: failed to list payment IDs: %v", err)
		return
	}

	var paymentIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Logf("cleanup: failed to scan payment ID: %v", err)
			continue
		}
		paymentIDs = append(paymentIDs, id)
	}
	rows.Close()

	if _, err := db.ExecContext(ctx,
		`DELETE FROM idempotency_keys WHERE idempotency_key LIKE $1`, keyPattern,
	); err != nil {
		t.Logf("cleanup: failed to delete idempotency keys: %v", err)
	}

	for _, id := range paymentIDs {
		if _, err := db.ExecContext(ctx,
			`DELETE FROM payments WHERE id = $1`, id,
		); err != nil {
			t.Logf("cleanup: failed to delete payment %s: %v", id, err)
		}
	}
}

func TestCreatePayment_IdempotentConcurrency(t *testing.T) {
	svc, db := setupIntegrationTestServiceWithCache(t)
	defer db.Close()

	runIdempotentConcurrency(t, svc, db)
}

func TestCreatePayment_IdempotentConcurrency_WithCache(t *testing.T) {
	svc, db := setupIntegrationTestServiceWithCache(t)
	defer db.Close()

	runIdempotentConcurrency(t, svc, db)
}

// Every Redis call fails (nothing listens on port 1), so CreatePayment must
// fall back to PostgreSQL and still create exactly one payment.
func TestCreatePayment_IdempotentConcurrency_RedisUnreachable(t *testing.T) {
	svc, db := setupIntegrationTestService(t)
	defer db.Close()

	unreachable := cache.NewPaymentCache("127.0.0.1:1")
	t.Cleanup(func() { _ = unreachable.Close() })
	svc.SetPaymentCache(unreachable)

	runIdempotentConcurrency(t, svc, db)
}

// runIdempotentConcurrency sends 100 concurrent requests with the same
// idempotency key and asserts they all return one payment.
func runIdempotentConcurrency(t *testing.T, svc *PaymentService, db *sql.DB) {
	ctx := context.Background()

	const workers = 100
	key := fmt.Sprintf("concurrency-test-%d", time.Now().UnixNano())
	defer cleanupByIdempotencyKey(t, db, key)

	var wg sync.WaitGroup
	wg.Add(workers)

	start := make(chan struct{})
	results := make(chan string, workers)
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()

			<-start

			payment, err := svc.CreatePayment(
				ctx,
				5000,
				"INR",
				key,
				utils.GenerateRequestHash(5000, "INR"),
			)

			if err != nil {
				errs <- err
				return
			}

			results <- payment.Payment.ID
		}()
	}

	// Release all workers at approximately the same time.
	close(start)

	wg.Wait()
	close(results)
	close(errs)

	ids := make(map[string]int)

	for id := range results {
		ids[id]++
	}

	for err := range errs {
		t.Errorf("REQUEST ERROR: %v", err)
	}

	t.Logf("Successful results: %d", len(ids))

	if len(ids) != 1 {
		t.Fatalf("expected exactly one payment ID, got %d: %v", len(ids), ids)
	}

	total := 0
	for _, count := range ids {
		total += count
	}

	if total != workers {
		t.Fatalf("expected %d successful results, got %d", workers, total)
	}

	var paymentID string
	for id := range ids {
		paymentID = id
	}

	var paymentCount int
	err := db.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM payments WHERE id = $1",
		paymentID,
	).Scan(&paymentCount)
	if err != nil {
		t.Fatalf("failed to count payments: %v", err)
	}

	if paymentCount != 1 {
		t.Fatalf("expected 1 payment row for this test, got %d", paymentCount)
	}

	var outboxCount int
	err = db.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = $1",
		paymentID,
	).Scan(&outboxCount)
	if err != nil {
		t.Fatalf("failed to count outbox events: %v", err)
	}

	if outboxCount != 1 {
		t.Fatalf("expected 1 outbox event for this payment, got %d", outboxCount)
	}

	assertSinglePaymentForKey(t, ctx, db, key, paymentID)
}

func TestCreatePayment_ConcurrentDifferentKeys(t *testing.T) {
	svc, db := setupIntegrationTestService(t)
	defer db.Close()

	ctx := context.Background()

	const workers = 100
	const keyCount = 10

	baseKey := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	defer cleanupByIdempotencyKey(t, db, baseKey+"-key-%")

	type result struct {
		key       string
		paymentID string
	}

	var wg sync.WaitGroup
	wg.Add(workers)

	start := make(chan struct{})
	results := make(chan result, workers)
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		key := fmt.Sprintf("%s-key-%d", baseKey, i%keyCount)

		go func(key string) {
			defer wg.Done()

			<-start

			payment, err := svc.CreatePayment(ctx, 5000, "INR", key, utils.GenerateRequestHash(5000, "INR"))
			if err != nil {
				errs <- fmt.Errorf("key %s: %w", key, err)
				return
			}

			results <- result{
				key:       key,
				paymentID: payment.Payment.ID,
			}
		}(key)
	}

	close(start)
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		t.Errorf("REQUEST ERROR: %v", err)
	}

	paymentsByKey := make(map[string]map[string]int)
	total := 0

	for r := range results {
		total++

		if paymentsByKey[r.key] == nil {
			paymentsByKey[r.key] = make(map[string]int)
		}

		paymentsByKey[r.key][r.paymentID]++
	}

	if total != workers {
		t.Fatalf("expected %d successful requests, got %d", workers, total)
	}

	if len(paymentsByKey) != keyCount {
		t.Fatalf("expected %d keys, got %d", keyCount, len(paymentsByKey))
	}

	for key, ids := range paymentsByKey {
		if len(ids) != 1 {
			t.Errorf("key %s produced %d payment IDs: %v", key, len(ids), ids)
			continue
		}

		var paymentID string
		for id := range ids {
			paymentID = id
		}

		var count int

		err := db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM idempotency_keys WHERE idempotency_key = $1 AND payment_id = $2",
			key, paymentID,
		).Scan(&count)
		if err != nil {
			t.Fatalf("failed to count idempotency records: %v", err)
		}
		if count != 1 {
			t.Errorf("key %s: expected 1 idempotency record, got %d", key, count)
		}

		err = db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM payments WHERE id = $1",
			paymentID,
		).Scan(&count)
		if err != nil {
			t.Fatalf("failed to count payments: %v", err)
		}
		if count != 1 {
			t.Errorf("key %s: expected 1 payment, got %d", key, count)
		}

		err = db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = $1",
			paymentID,
		).Scan(&count)
		if err != nil {
			t.Fatalf("failed to count outbox events: %v", err)
		}
		if count != 1 {
			t.Errorf("key %s: expected 1 outbox event, got %d", key, count)
		}
	}

	t.Logf("Successfully processed %d requests across %d idempotency keys",
		total, keyCount)
}

func TestCreatePayment_PayloadMismatch_WithoutCache(t *testing.T) {
	svc, db := setupIntegrationTestService(t)
	defer db.Close()

	ctx := context.Background()
	key := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	defer cleanupByIdempotencyKey(t, db, key)

	hashA := utils.GenerateRequestHash(5000, "INR")
	hashB := utils.GenerateRequestHash(9999, "USD")

	original, err := svc.CreatePayment(ctx, 5000, "INR", key, hashA)
	if err != nil {
		t.Fatalf("initial CreatePayment failed: %v", err)
	}

	// Same key, same payload: must return the original payment unchanged.
	replay, err := svc.CreatePayment(ctx, 5000, "INR", key, hashA)
	if err != nil {
		t.Fatalf("replay with matching payload failed: %v", err)
	}
	if replay.Payment.ID != original.Payment.ID {
		t.Fatalf("expected replay to return original payment %s, got %s", original.Payment.ID, replay.Payment.ID)
	}

	// Same key, different payload: must be rejected, not silently accepted.
	_, err = svc.CreatePayment(ctx, 9999, "USD", key, hashB)
	if !errors.Is(err, PaymentConflictError) {
		t.Fatalf("expected PaymentConflictError for mismatched payload, got %v", err)
	}

	var paymentCount int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM payments WHERE id = $1", original.Payment.ID,
	).Scan(&paymentCount); err != nil {
		t.Fatalf("failed to count payments: %v", err)
	}
	if paymentCount != 1 {
		t.Fatalf("expected exactly 1 payment row, got %d", paymentCount)
	}

	var idempotencyCount int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM idempotency_keys WHERE idempotency_key = $1", key,
	).Scan(&idempotencyCount); err != nil {
		t.Fatalf("failed to count idempotency rows: %v", err)
	}
	if idempotencyCount != 1 {
		t.Fatalf("expected exactly 1 idempotency row, got %d", idempotencyCount)
	}
}

func TestCreatePayment_PayloadMismatch_WithCache(t *testing.T) {
	svc, db := setupIntegrationTestServiceWithCache(t)
	defer db.Close()

	ctx := context.Background()
	key := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	defer cleanupByIdempotencyKey(t, db, key)

	hashA := utils.GenerateRequestHash(5000, "INR")
	hashB := utils.GenerateRequestHash(9999, "USD")

	original, err := svc.CreatePayment(ctx, 5000, "INR", key, hashA)
	if err != nil {
		t.Fatalf("initial CreatePayment failed: %v", err)
	}

	// Cache is now warm for this key. Same payload must hit the cache path
	// and still return the original payment.
	replay, err := svc.CreatePayment(ctx, 5000, "INR", key, hashA)
	if err != nil {
		t.Fatalf("cached replay with matching payload failed: %v", err)
	}
	if replay.Payment.ID != original.Payment.ID {
		t.Fatalf("expected cached replay to return original payment %s, got %s", original.Payment.ID, replay.Payment.ID)
	}

	// Cache is warm; a mismatched payload must be rejected on the cache-hit path too.
	_, err = svc.CreatePayment(ctx, 9999, "USD", key, hashB)
	if !errors.Is(err, PaymentConflictError) {
		t.Fatalf("expected PaymentConflictError for mismatched payload on cache path, got %v", err)
	}
}

func TestCreatePayment_LegacyKeyWithoutHash_NoFalseConflict(t *testing.T) {
	svc, db := setupIntegrationTestService(t)
	defer db.Close()

	ctx := context.Background()
	key := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	paymentID := uuid.NewString()

	// Simulate a row created before the request_hash column existed:
	// payment and idempotency key present, but request_hash is empty.
	if _, err := db.ExecContext(ctx,
		`INSERT INTO payments (id, amount, currency, status) VALUES ($1, $2, $3, $4)`,
		paymentID, 4200, "GBP", "PENDING",
	); err != nil {
		t.Fatalf("failed to seed legacy payment: %v", err)
	}
	defer func() {
		if _, err := db.ExecContext(context.Background(),
			`DELETE FROM payments WHERE id = $1`, paymentID,
		); err != nil {
			t.Logf("cleanup: failed to delete seeded payment: %v", err)
		}
	}()

	if _, err := db.ExecContext(ctx,
		`INSERT INTO idempotency_keys (idempotency_key, payment_id, request_hash) VALUES ($1, $2, '')`,
		key, paymentID,
	); err != nil {
		t.Fatalf("failed to seed legacy idempotency row: %v", err)
	}
	defer func() {
		if _, err := db.ExecContext(context.Background(),
			`DELETE FROM idempotency_keys WHERE idempotency_key = $1`, key,
		); err != nil {
			t.Logf("cleanup: failed to delete seeded idempotency row: %v", err)
		}
	}()

	// Replaying this pre-migration key with a freshly computed hash, even for
	// a different payload, must not be treated as a conflict: there is nothing
	// recorded to compare against, so the original payment is returned as-is.
	hash := utils.GenerateRequestHash(1, "USD")

	payment, err := svc.CreatePayment(ctx, 1, "USD", key, hash)
	if err != nil {
		t.Fatalf("expected legacy key replay to succeed, got error: %v", err)
	}

	if payment.Payment.ID != paymentID {
		t.Fatalf("expected legacy payment %s, got %s", paymentID, payment.Payment.ID)
	}
	if payment.Payment.Amount != 4200 || payment.Payment.Currency != "GBP" {
		t.Fatalf("expected original legacy payload (4200 GBP), got %d %s", payment.Payment.Amount, payment.Payment.Currency)
	}
}

func TestCreatePayment_ConcurrentMismatchedPayloads(t *testing.T) {
	svc, db := setupIntegrationTestService(t)
	defer db.Close()

	ctx := context.Background()
	key := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	defer cleanupByIdempotencyKey(t, db, key)

	const perGroup = 10

	hashA := utils.GenerateRequestHash(5000, "INR")
	hashB := utils.GenerateRequestHash(9999, "USD")

	type request struct {
		amount   int64
		currency string
		hash     string
	}

	requests := make([]request, 0, perGroup*2)
	for i := 0; i < perGroup; i++ {
		requests = append(requests,
			request{5000, "INR", hashA},
			request{9999, "USD", hashB},
		)
	}

	var wg sync.WaitGroup
	wg.Add(len(requests))

	start := make(chan struct{})
	results := make(chan string, len(requests))
	errs := make(chan error, len(requests))

	for _, req := range requests {
		go func(req request) {
			defer wg.Done()
			<-start

			payment, err := svc.CreatePayment(ctx, req.amount, req.currency, key, req.hash)
			if err != nil {
				errs <- err
				return
			}
			results <- payment.Payment.ID
		}(req)
	}

	close(start)
	wg.Wait()
	close(results)
	close(errs)

	successIDs := make(map[string]int)
	for id := range results {
		successIDs[id]++
	}

	conflictCount := 0
	for err := range errs {
		if !errors.Is(err, PaymentConflictError) {
			t.Fatalf("unexpected error (expected only PaymentConflictError): %v", err)
		}
		conflictCount++
	}

	if len(successIDs) != 1 {
		t.Fatalf("expected exactly one winning payment ID, got %d: %v", len(successIDs), successIDs)
	}

	successCount := 0
	for _, count := range successIDs {
		successCount += count
	}

	if successCount != perGroup {
		t.Fatalf("expected %d successful requests (the winning payload's group), got %d", perGroup, successCount)
	}
	if conflictCount != perGroup {
		t.Fatalf("expected %d conflicts (the losing payload's group), got %d", perGroup, conflictCount)
	}

	var winningID string
	for id := range successIDs {
		winningID = id
	}

	var paymentCount int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM payments WHERE id = $1", winningID,
	).Scan(&paymentCount); err != nil {
		t.Fatalf("failed to count payments: %v", err)
	}
	if paymentCount != 1 {
		t.Fatalf("expected exactly 1 payment row, got %d", paymentCount)
	}

	var outboxCount int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = $1", winningID,
	).Scan(&outboxCount); err != nil {
		t.Fatalf("failed to count outbox events: %v", err)
	}
	if outboxCount != 1 {
		t.Fatalf("expected exactly 1 outbox event, got %d", outboxCount)
	}

	var idempotencyCount int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM idempotency_keys WHERE idempotency_key = $1", key,
	).Scan(&idempotencyCount); err != nil {
		t.Fatalf("failed to count idempotency rows: %v", err)
	}
	if idempotencyCount != 1 {
		t.Fatalf("expected exactly 1 idempotency row, got %d", idempotencyCount)
	}
}
