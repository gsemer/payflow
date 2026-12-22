package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/ravikirankb/payflow/internal/model"
	"github.com/ravikirankb/payflow/internal/utils"
)

// TestCreatePayment_RaceLoserReturnsWinner forces the unique-violation (23505)
// recovery branch of CreatePayment instead of hoping concurrent goroutines hit it.
//
// A second connection (the "winner") inserts the idempotency key and keeps its
// transaction open. CreatePayment (the "loser") sees no committed key, inserts
// its own payment, then blocks on the idempotency_keys unique index. Once the
// loser is blocked, the winner commits: the loser gets 23505 and must return
// the winner's payment, which it can only obtain through the recovery branch.
func TestCreatePayment_RaceLoserReturnsWinner(t *testing.T) {
	svc, db := setupIntegrationTestService(t)
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	defer cleanupByIdempotencyKey(t, db, key)

	// A unique amount lets us count rows the loser might have left behind.
	amount := time.Now().UnixNano()
	const currency = "INR"
	hash := utils.GenerateRequestHash(amount, currency)

	winner := &model.Payment{ID: uuid.NewString(), Amount: amount, Currency: currency, Status: "PENDING"}

	winnerTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin winner transaction: %v", err)
	}
	defer winnerTx.Rollback()
	// On early failure, cancel the loser before the winner rolls back, so it cannot commit after cleanup.
	defer cancel()

	var winnerPID int
	if err := winnerTx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&winnerPID); err != nil {
		t.Fatalf("failed to read winner backend pid: %v", err)
	}

	// Same writes CreatePayment does, so the final row counts are exactly one per key.
	// Like PaymentRepository.CreateTx, read created_at back before building the outbox payload.
	if err := winnerTx.QueryRowContext(ctx,
		`INSERT INTO payments (id, amount, currency, status) VALUES ($1, $2, $3, $4) RETURNING created_at`,
		winner.ID, winner.Amount, winner.Currency, winner.Status,
	).Scan(&winner.CreatedAt); err != nil {
		t.Fatalf("winner payment insert failed: %v", err)
	}

	payload, err := json.Marshal(winner)
	if err != nil {
		t.Fatalf("failed to marshal winner payload: %v", err)
	}

	winnerWrites := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO outbox_events (id, event_type, aggregate_id, payload) VALUES ($1, $2, $3, $4)`,
			[]any{uuid.NewString(), "PaymentCreated", winner.ID, payload}},
		{`INSERT INTO idempotency_keys (idempotency_key, payment_id, request_hash) VALUES ($1, $2, $3)`,
			[]any{key, winner.ID, hash}},
	}
	for _, w := range winnerWrites {
		if _, err := winnerTx.ExecContext(ctx, w.query, w.args...); err != nil {
			t.Fatalf("winner write failed (%s): %v", w.query, err)
		}
	}

	type result struct {
		payment *model.Payment
		err     error
	}
	done := make(chan result, 1)

	go func() {
		p, err := svc.CreatePayment(ctx, amount, currency, key, hash)
		done <- result{p.Payment, err}
	}()

	// Wait until the loser's idempotency_keys insert is blocked by the winner.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var blocked bool
		if err := db.QueryRowContext(ctx,
			`SELECT EXISTS (
				SELECT 1 FROM pg_stat_activity
				WHERE $1::int = ANY(pg_blocking_pids(pid))
				  AND query LIKE 'INSERT INTO idempotency_keys%'
			)`, winnerPID,
		).Scan(&blocked); err != nil {
			t.Fatalf("failed to check lock state: %v", err)
		}
		if blocked {
			break
		}

		select {
		case r := <-done:
			t.Fatalf("CreatePayment returned before the winner committed: payment=%+v err=%v", r.payment, r.err)
		default:
		}

		if time.Now().After(deadline) {
			t.Fatalf("CreatePayment never blocked on the winner's idempotency key")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := winnerTx.Commit(); err != nil {
		t.Fatalf("failed to commit winner transaction: %v", err)
	}

	var r result
	select {
	case r = <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("CreatePayment did not return after the winner committed")
	}

	if r.err != nil {
		t.Fatalf("expected race loser to recover, got error: %v", r.err)
	}
	if r.payment.ID != winner.ID {
		t.Fatalf("expected race loser to return winner payment %s, got %s", winner.ID, r.payment.ID)
	}

	assertSinglePaymentForKey(t, ctx, db, key, winner.ID)

	// The loser's own payment and outbox rows must have been rolled back.
	var payments, outbox int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM payments WHERE amount = $1`, amount,
	).Scan(&payments); err != nil {
		t.Fatalf("failed to count payments by amount: %v", err)
	}
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM outbox_events WHERE (payload->>'Amount')::bigint = $1`, amount,
	).Scan(&outbox); err != nil {
		t.Fatalf("failed to count outbox events by amount: %v", err)
	}
	if payments != 1 || outbox != 1 {
		t.Fatalf("expected loser writes rolled back (1 payment, 1 outbox row), got %d payments, %d outbox rows", payments, outbox)
	}
}

func TestCreatePayment_RaceLoserWithDifferentPayload_ReturnsConflict(t *testing.T) {
	svc, db := setupIntegrationTestService(t)
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	defer cleanupByIdempotencyKey(t, db, key)

	// A unique amount lets us count rows the loser might have left behind.
	amount := time.Now().UnixNano()
	const currency = "INR"
	hash := utils.GenerateRequestHash(amount, currency)

	winner := &model.Payment{ID: uuid.NewString(), Amount: amount, Currency: currency, Status: "PENDING"}

	winnerTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin winner transaction: %v", err)
	}
	defer winnerTx.Rollback()
	// On early failure, cancel the loser before the winner rolls back, so it cannot commit after cleanup.
	defer cancel()

	var winnerPID int
	if err := winnerTx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&winnerPID); err != nil {
		t.Fatalf("failed to read winner backend pid: %v", err)
	}

	// Same writes CreatePayment does, so the final row counts are exactly one per key.
	// Like PaymentRepository.CreateTx, read created_at back before building the outbox payload.
	if err := winnerTx.QueryRowContext(ctx,
		`INSERT INTO payments (id, amount, currency, status) VALUES ($1, $2, $3, $4) RETURNING created_at`,
		winner.ID, winner.Amount, winner.Currency, winner.Status,
	).Scan(&winner.CreatedAt); err != nil {
		t.Fatalf("winner payment insert failed: %v", err)
	}

	payload, err := json.Marshal(winner)
	if err != nil {
		t.Fatalf("failed to marshal winner payload: %v", err)
	}

	winnerWrites := []struct {
		query string
		args  []any
	}{
		{`INSERT INTO outbox_events (id, event_type, aggregate_id, payload) VALUES ($1, $2, $3, $4)`,
			[]any{uuid.NewString(), "PaymentCreated", winner.ID, payload}},
		{`INSERT INTO idempotency_keys (idempotency_key, payment_id, request_hash) VALUES ($1, $2, $3)`,
			[]any{key, winner.ID, hash}},
	}
	for _, w := range winnerWrites {
		if _, err := winnerTx.ExecContext(ctx, w.query, w.args...); err != nil {
			t.Fatalf("winner write failed (%s): %v", w.query, err)
		}
	}

	type result struct {
		payment *model.Payment
		err     error
	}
	done := make(chan result, 1)
	loserAmount := amount + 2500
	loserHash := utils.GenerateRequestHash(loserAmount, currency)

	go func() {
		p, err := svc.CreatePayment(ctx, loserAmount, currency, key, loserHash)

		var payment *model.Payment
		if p != nil {
			payment = p.Payment
		}

		done <- result{payment: payment, err: err}
	}()

	// Wait until the loser's idempotency_keys insert is blocked by the winner.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var blocked bool
		if err := db.QueryRowContext(ctx,
			`SELECT EXISTS (
				SELECT 1 FROM pg_stat_activity
				WHERE $1::int = ANY(pg_blocking_pids(pid))
				  AND query LIKE 'INSERT INTO idempotency_keys%'
			)`, winnerPID,
		).Scan(&blocked); err != nil {
			t.Fatalf("failed to check lock state: %v", err)
		}
		if blocked {
			break
		}

		select {
		case r := <-done:
			t.Fatalf("CreatePayment returned before the winner committed: payment=%+v err=%v", r.payment, r.err)
		default:
		}

		if time.Now().After(deadline) {
			t.Fatalf("CreatePayment never blocked on the winner's idempotency key")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := winnerTx.Commit(); err != nil {
		t.Fatalf("failed to commit winner transaction: %v", err)
	}

	var r result
	select {
	case r = <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("CreatePayment did not return after the winner committed")
	}

	if !errors.Is(r.err, PaymentConflictError) {
		t.Fatalf("expected PaymentConflictError, got: %v", r.err)
	}

	if r.payment != nil {
		t.Fatalf("expected no payment result for conflicting payload, got: %+v", r.payment)
	}

	assertSinglePaymentForKey(t, ctx, db, key, winner.ID)

	// The loser's own payment and outbox rows must have been rolled back.
	var payments, outbox int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM payments WHERE amount = $1`, amount,
	).Scan(&payments); err != nil {
		t.Fatalf("failed to count payments by amount: %v", err)
	}
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM outbox_events WHERE (payload->>'Amount')::bigint = $1`, amount,
	).Scan(&outbox); err != nil {
		t.Fatalf("failed to count outbox events by amount: %v", err)
	}
	if payments != 1 || outbox != 1 {
		t.Fatalf("expected loser writes rolled back (1 payment, 1 outbox row), got %d payments, %d outbox rows", payments, outbox)
	}

	var loserPayments, loserOutbox int

	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM payments WHERE amount = $1`,
		loserAmount,
	).Scan(&loserPayments); err != nil {
		t.Fatalf("failed to count loser payments: %v", err)
	}

	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM outbox_events WHERE (payload->>'Amount')::bigint = $1`,
		loserAmount,
	).Scan(&loserOutbox); err != nil {
		t.Fatalf("failed to count loser outbox events: %v", err)
	}

	if loserPayments != 0 || loserOutbox != 0 {
		t.Fatalf("expected no loser records, got %d payments and %d outbox events",
			loserPayments, loserOutbox)
	}
}

// assertSinglePaymentForKey checks that key maps to exactly one idempotency
// row, one payment and one outbox event, and that the outbox payload matches
// the stored payment.
func assertSinglePaymentForKey(t *testing.T, ctx context.Context, db *sql.DB, key, paymentID string) {
	t.Helper()

	var keyCount int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM idempotency_keys WHERE idempotency_key = $1 AND payment_id = $2`, key, paymentID,
	).Scan(&keyCount); err != nil {
		t.Fatalf("failed to count idempotency rows: %v", err)
	}
	if keyCount != 1 {
		t.Fatalf("expected 1 idempotency row for key %s -> %s, got %d", key, paymentID, keyCount)
	}

	// payments.id is the primary key, so a successful Scan proves exactly one row.
	var stored model.Payment
	if err := db.QueryRowContext(ctx,
		`SELECT id, amount, currency, status, created_at FROM payments WHERE id = $1`, paymentID,
	).Scan(&stored.ID, &stored.Amount, &stored.Currency, &stored.Status, &stored.CreatedAt); err != nil {
		t.Fatalf("failed to load payment %s: %v", paymentID, err)
	}

	rows, err := db.QueryContext(ctx,
		`SELECT payload FROM outbox_events WHERE aggregate_id = $1`, paymentID,
	)
	if err != nil {
		t.Fatalf("failed to load outbox events: %v", err)
	}
	defer rows.Close()

	var payloads [][]byte
	for rows.Next() {
		var p []byte
		if err := rows.Scan(&p); err != nil {
			t.Fatalf("failed to scan outbox payload: %v", err)
		}
		payloads = append(payloads, p)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("failed to read outbox events: %v", err)
	}
	if len(payloads) != 1 {
		t.Fatalf("expected 1 outbox event for %s, got %d", paymentID, len(payloads))
	}

	var event model.Payment
	if err := json.Unmarshal(payloads[0], &event); err != nil {
		t.Fatalf("failed to decode outbox payload: %v", err)
	}
	if event.ID != stored.ID || event.Amount != stored.Amount ||
		event.Currency != stored.Currency || event.Status != stored.Status ||
		!event.CreatedAt.Equal(stored.CreatedAt) {
		t.Fatalf("outbox payload %+v does not match payment %+v", event, stored)
	}
}
