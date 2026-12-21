package service

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"

	"github.com/ravikirankb/payflow/internal/model"
)

// Unit tests: no PostgreSQL, Redis or Redpanda. Fakes below record every call
// into one shared, ordered log so tests can assert transaction behaviour.

type callLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *callLog) add(s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, s)
}

func (l *callLog) count(s string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, c := range l.calls {
		if c == s {
			n++
		}
	}
	return n
}

// Minimal database/sql driver that only records Begin/Commit/Rollback.
type fakeConnector struct{ log *callLog }

func (c fakeConnector) Connect(context.Context) (driver.Conn, error) { return fakeConn(c), nil }
func (c fakeConnector) Driver() driver.Driver                        { return nil }

type fakeConn struct{ log *callLog }

func (fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (fakeConn) Close() error                        { return nil }
func (c fakeConn) Begin() (driver.Tx, error)         { c.log.add("begin"); return fakeTx(c), nil }

type fakeTx struct{ log *callLog }

func (t fakeTx) Commit() error   { t.log.add("commit"); return nil }
func (t fakeTx) Rollback() error { t.log.add("rollback"); return nil }

type fakePaymentRepo struct {
	log       *callLog
	byID      map[string]*model.Payment
	createErr error
	created   []*model.Payment
}

func (f *fakePaymentRepo) CreateTx(_ context.Context, _ *sql.Tx, p *model.Payment) error {
	f.log.add("payment.create")
	if f.createErr != nil {
		return f.createErr
	}

	p.CreatedAt = time.Now().UTC()
	f.created = append(f.created, p)
	return nil
}

func (f *fakePaymentRepo) GetByIDTx(_ context.Context, _ *sql.Tx, id string) (*model.Payment, error) {
	f.log.add("payment.get")
	if p, ok := f.byID[id]; ok {
		return p, nil
	}
	return nil, sql.ErrNoRows
}

type fakeIdemRepo struct {
	log     *callLog
	lookups []*model.IdempotencyKeys // returned in order, last one repeats
	saveErr error
	saved   []string // payment IDs
}

func (f *fakeIdemRepo) GetPaymentDetails(context.Context, *sql.Tx, string) (*model.IdempotencyKeys, error) {
	f.log.add("idem.get")
	r := f.lookups[0]
	if len(f.lookups) > 1 {
		f.lookups = f.lookups[1:]
	}
	return r, nil
}

func (f *fakeIdemRepo) Save(_ context.Context, _ *sql.Tx, _, paymentID, _ string) error {
	f.log.add("idem.save")
	if f.saveErr != nil {
		return f.saveErr
	}
	f.saved = append(f.saved, paymentID)
	return nil
}

type fakeOutboxRepo struct {
	log    *callLog
	err    error
	events []*model.OutboxEvent
}

func (f *fakeOutboxRepo) CreateTx(_ context.Context, _ *sql.Tx, e *model.OutboxEvent) error {
	f.log.add("outbox.create")
	if f.err != nil {
		return f.err
	}
	f.events = append(f.events, e)
	return nil
}

type fakeCache struct {
	log    *callLog
	id     string
	getErr error
	setErr error
}

func (f *fakeCache) GetPaymentID(context.Context, string) (string, error) {
	f.log.add("cache.get")
	return f.id, f.getErr
}

func (f *fakeCache) SetPaymentID(context.Context, string, string) error {
	f.log.add("cache.set")
	return f.setErr
}

type unitEnv struct {
	svc     *PaymentService
	log     *callLog
	payment *fakePaymentRepo
	idem    *fakeIdemRepo
	outbox  *fakeOutboxRepo
	cache   *fakeCache
}

func newUnitEnv(t *testing.T, lookups ...*model.IdempotencyKeys) *unitEnv {
	t.Helper()
	log := &callLog{}
	db := sql.OpenDB(fakeConnector{log})
	t.Cleanup(func() { _ = db.Close() })

	e := &unitEnv{
		log:     log,
		payment: &fakePaymentRepo{log: log, byID: map[string]*model.Payment{}},
		idem:    &fakeIdemRepo{log: log, lookups: lookups},
		outbox:  &fakeOutboxRepo{log: log},
		cache:   &fakeCache{log: log, getErr: redis.Nil},
	}
	e.svc = &PaymentService{
		db:              db,
		paymentRepo:     e.payment,
		idempotencyRepo: e.idem,
		outboxRepo:      e.outbox,
		paymentCache:    e.cache,
	}
	return e
}

var noKey = &model.IdempotencyKeys{}

func TestCreatePayment_Unit_CacheHitReturnsExistingPayment(t *testing.T) {
	existing := &model.Payment{ID: "p-1", Amount: 100, Currency: "INR", Status: "PENDING"}
	e := newUnitEnv(t, &model.IdempotencyKeys{PaymentId: "p-1", RequestHash: "h"})
	e.cache.id, e.cache.getErr = "p-1", nil
	e.payment.byID["p-1"] = existing

	got, err := e.svc.CreatePayment(context.Background(), 100, "INR", "k", "h")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Payment != existing {
		t.Fatalf("got %+v, want %+v", got.Payment, existing)
	}
	if n := e.log.count("payment.create"); n != 0 {
		t.Fatalf("payment must not be created on cache hit, got %d creates", n)
	}
	if n := e.log.count("commit"); n != 0 {
		t.Fatalf("cache hit must not commit, got %d", n)
	}
	if n := e.log.count("rollback"); n != 1 {
		t.Fatalf("cache hit read transaction must be rolled back once, got %d", n)
	}
}

func TestCreatePayment_Unit_CacheMissWithExistingKeyReturnsStoredPayment(t *testing.T) {
	existing := &model.Payment{ID: "p-2", Amount: 50, Currency: "USD", Status: "PENDING"}
	e := newUnitEnv(t, &model.IdempotencyKeys{PaymentId: "p-2", RequestHash: "h"})
	e.payment.byID["p-2"] = existing // cache returns redis.Nil

	got, err := e.svc.CreatePayment(context.Background(), 50, "USD", "k", "h")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Payment != existing {
		t.Fatalf("got %+v, want %+v", got.Payment, existing)
	}
	if n := e.log.count("payment.create"); n != 0 {
		t.Fatalf("payment must not be created, got %d creates", n)
	}
	if n := e.log.count("cache.set"); n != 1 {
		t.Fatalf("expected the payment ID to be cached once, got %d", n)
	}
}

func TestCreatePayment_Unit_HashMismatchConflicts(t *testing.T) {
	tests := []struct {
		name    string
		cacheID string
	}{
		{"db path", ""},
		{"cache path", "p-3"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newUnitEnv(t, &model.IdempotencyKeys{PaymentId: "p-3", RequestHash: "stored"})
			if tc.cacheID != "" {
				e.cache.id, e.cache.getErr = tc.cacheID, nil
			}
			e.payment.byID["p-3"] = &model.Payment{ID: "p-3"}

			_, err := e.svc.CreatePayment(context.Background(), 1, "INR", "k", "different")
			if !errors.Is(err, PaymentConflictError) {
				t.Fatalf("got %v, want PaymentConflictError", err)
			}
		})
	}
}

func TestCreatePayment_Unit_RedisErrorFallsBackToDB(t *testing.T) {
	tests := []struct {
		name string
		get  error
		set  error
	}{
		{"get fails", errors.New("redis down"), nil},
		{"get and set fail", errors.New("redis down"), errors.New("redis down")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newUnitEnv(t, noKey)
			e.cache.getErr, e.cache.setErr = tc.get, tc.set

			got, err := e.svc.CreatePayment(context.Background(), 10, "INR", "k", "h")
			if err != nil {
				t.Fatalf("redis errors must be ignored, got %v", err)
			}
			if got == nil || got.Payment.Amount != 10 || got.Payment.Currency != "INR" {
				t.Fatalf("unexpected payment: %+v", got)
			}
			if n := e.log.count("commit"); n != 1 {
				t.Fatalf("expected 1 commit via the DB path, got %d", n)
			}
		})
	}
}

func TestCreatePayment_Unit_UniqueViolationRecoversWinner(t *testing.T) {
	winner := &model.Payment{ID: "winner", Amount: 7, Currency: "INR", Status: "PENDING"}
	e := newUnitEnv(t,
		noKey, // first lookup: key not yet visible
		&model.IdempotencyKeys{PaymentId: "winner", RequestHash: "h"}, // after 23505
	)
	e.idem.saveErr = &pgconn.PgError{Code: "23505"}
	e.payment.byID["winner"] = winner

	got, err := e.svc.CreatePayment(context.Background(), 7, "INR", "k", "h")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Payment != winner {
		t.Fatalf("got %+v, want the winner %+v", got.Payment, winner)
	}
	if n := e.log.count("begin"); n != 2 {
		t.Fatalf("expected a second transaction for recovery, got %d begins", n)
	}
	if n := e.log.count("commit"); n != 0 {
		t.Fatalf("loser must not commit, got %d", n)
	}
	if n := e.log.count("rollback"); n < 1 {
		t.Fatal("loser transaction must be rolled back")
	}
}

func TestCreatePayment_Unit_UniqueViolationWithOtherHashConflicts(t *testing.T) {
	e := newUnitEnv(t, noKey, &model.IdempotencyKeys{PaymentId: "winner", RequestHash: "other"})
	e.idem.saveErr = &pgconn.PgError{Code: "23505"}

	_, err := e.svc.CreatePayment(context.Background(), 7, "INR", "k", "h")
	if !errors.Is(err, PaymentConflictError) {
		t.Fatalf("got %v, want PaymentConflictError", err)
	}
}

func TestCreatePayment_Unit_RepositoryErrorRollsBack(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		name  string
		setup func(*unitEnv)
	}{
		{"payment insert", func(e *unitEnv) { e.payment.createErr = boom }},
		{"outbox insert", func(e *unitEnv) { e.outbox.err = boom }},
		{"idempotency save", func(e *unitEnv) { e.idem.saveErr = boom }}, // not a 23505
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newUnitEnv(t, noKey)
			tc.setup(e)

			got, err := e.svc.CreatePayment(context.Background(), 1, "INR", "k", "h")
			if !errors.Is(err, boom) {
				t.Fatalf("got err %v, want %v", err, boom)
			}
			if got != nil {
				t.Fatalf("expected nil result, got %+v", got)
			}
			if n := e.log.count("commit"); n != 0 {
				t.Fatalf("must not commit, got %d", n)
			}
			if n := e.log.count("rollback"); n != 1 {
				t.Fatalf("expected 1 rollback, got %d", n)
			}
			if n := e.log.count("cache.set"); n != 0 {
				t.Fatalf("failed payment must not be cached, got %d", n)
			}
		})
	}
}

func TestCreatePayment_Unit_NewPaymentWritesAllRowsInOneTransaction(t *testing.T) {
	e := newUnitEnv(t, noKey)

	got, err := e.svc.CreatePayment(context.Background(), 250, "EUR", "k", "h")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Payment.ID == "" || got.Payment.Amount != 250 || got.Payment.Currency != "EUR" || got.Payment.Status != "PENDING" {
		t.Fatalf("unexpected payment: %+v", got)
	}

	if len(e.payment.created) != 1 || len(e.outbox.events) != 1 || len(e.idem.saved) != 1 {
		t.Fatalf("expected one payment, outbox event and idempotency key, got %d/%d/%d",
			len(e.payment.created), len(e.outbox.events), len(e.idem.saved))
	}
	if e.payment.created[0].ID != got.Payment.ID || e.idem.saved[0] != got.Payment.ID {
		t.Fatalf("payment ID mismatch: created=%s saved=%s returned=%s",
			e.payment.created[0].ID, e.idem.saved[0], got.Payment.ID)
	}

	if n := e.log.count("begin"); n != 1 {
		t.Fatalf("expected a single transaction, got %d", n)
	}
	if e.log.count("commit") != 1 || e.log.count("rollback") != 0 {
		t.Fatalf("expected 1 commit and 0 rollbacks, got %d/%d",
			e.log.count("commit"), e.log.count("rollback"))
	}
	if n := e.log.count("cache.set"); n != 1 {
		t.Fatalf("expected payment ID to be cached once, got %d", n)
	}

	ev := e.outbox.events[0]
	if ev.EventType != "PaymentCreated" || ev.AggregateID != got.Payment.ID || ev.ID == "" {
		t.Fatalf("unexpected outbox event: %+v", ev)
	}
	var fromPayload model.Payment
	if err := json.Unmarshal(ev.Payload, &fromPayload); err != nil {
		t.Fatalf("outbox payload is not valid JSON: %v", err)
	}
	if !reflect.DeepEqual(&fromPayload, got.Payment) {
		t.Fatalf("outbox payload %+v does not match payment %+v", fromPayload, *got.Payment)
	}
}
