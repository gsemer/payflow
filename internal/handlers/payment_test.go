package handlers

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ravikirankb/payflow/internal/repository"
	"github.com/ravikirankb/payflow/internal/service"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	_ "github.com/golang-migrate/migrate/v4/source/file"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

const migrationsPath = "file://../../migrations"

func runMigrations(t *testing.T, dsn string) {
	t.Helper()

	// golang-migrate's pgx v5 driver uses the pgx5:// scheme.
	migrateURL := strings.Replace(dsn, "postgres://", "pgx5://", 1)

	m, err := migrate.New(migrationsPath, migrateURL)
	if err != nil {
		t.Fatalf("migrate init: %v", err)
	}
	defer m.Close()

	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		t.Fatalf("migrate up: %v", err)
	}
}

func initPostgres(ctx context.Context, t *testing.T) (*postgres.PostgresContainer, *sql.DB) {
	t.Helper()

	// Run creates an instance of the Postgres container type.
	container, err := postgres.Run(
		ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("payflow"),
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(60*time.Second)),
	)

	// CleanupContainer schedules the container to be terminated once the test ends.
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}

	// ConnectionString returns the connection string for the Postgres container.
	dsn, err := container.ConnectionString(ctx, "sslmode=disable", "connect_timeout=2")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}

	// Cleanup registers a function to be called when the test and all its subtests complete.
	t.Cleanup(func() { db.Close() })

	// Prove that the database is ready to accept traffic.

	err = db.PingContext(ctx)
	if err != nil {
		t.Fatalf("ping failed: %v", err)
	}

	// Migrate to database.
	runMigrations(t, dsn)

	return container, db
}

func initHandler(t *testing.T, db *sql.DB) http.HandlerFunc {
	t.Helper()

	paymentRepo := repository.NewPaymentRepository(db)
	idempotencyRepo := repository.NewIdempotencyRepository(db)
	outboxRepo := repository.NewOutboxRepository(db)

	paymentService := service.NewPaymentService(
		db,
		paymentRepo,
		idempotencyRepo,
		outboxRepo,
	)

	handler := CreatePayment(paymentService)
	return handler
}

func TestCreatePayment_DatabaseDown_Returns503(t *testing.T) {
	ctx := context.Background()

	// 1. Start a real Postgres.

	container, db := initPostgres(ctx, t)

	// No idle connections.
	db.SetMaxIdleConns(0)

	// 2. Initialize the stack using the actual constructors.

	handler := initHandler(t, db)

	// 3. Stop the container, same as `docker stop payflow-postgres`.

	stopTimeout := 10 * time.Second
	if err := container.Stop(ctx, &stopTimeout); err != nil {
		t.Fatalf("stop postgres: %v", err)
	}

	// 4. Send a valid request.

	payload := CreatePaymentRequest{
		Amount:   1050,
		Currency: "EUR",
	}

	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("failed to marshal request body: %v", err)
	}
	t.Logf("request body: %s", payloadJSON)

	rCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	request := httptest.NewRequestWithContext(rCtx, http.MethodPost, "/payments", bytes.NewBuffer(payloadJSON))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", "test-key")

	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	// 5. Assert the error mapping.

	// Expected vs actual status codes.
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body: %s", recorder.Code, recorder.Body.String())
	}

	// Expected vs actual Retry-After values.
	retryAfter := recorder.Header().Get("Retry-After")
	if retryAfter != "5" {
		t.Errorf("Retry-After = %q, want %q", retryAfter, "5")
	}

	// Expected vs actual response body.
	var errorResponse ErrorResponse
	err = json.Unmarshal(recorder.Body.Bytes(), &errorResponse)
	if err != nil {
		t.Fatalf("failed to unmarshal response body: %v", err)
	}

	if errorResponse.Error.Code != "service_unavailable" {
		t.Errorf("error.code = %q, want %q", errorResponse.Error.Code, "service_unavailable")
	}

	// Internal details must not leak to the client.
	for _, leak := range []string{"dial tcp", "5432", "connection refused"} {
		if strings.Contains(recorder.Body.String(), leak) {
			t.Errorf("response leaks %q: %s", leak, recorder.Body.String())
		}
	}
}

func TestCreatePayment_Replay_Returns201And200(t *testing.T) {
	ctx := context.Background()

	// 1. Start a real Postgres.

	_, db := initPostgres(ctx, t)

	// No idle connections.
	db.SetMaxIdleConns(2)

	// 2. Initialize the stack using the actual constructors.

	handler := initHandler(t, db)

	// 4. Define the request.

	payload := CreatePaymentRequest{
		Amount:   1050,
		Currency: "EUR",
	}

	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("failed to marshal request body: %v", err)
	}
	t.Logf("request body: %s", payloadJSON)

	// 5. Replay simulation.

	send := func() *httptest.ResponseRecorder {
		rCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()

		request := httptest.NewRequestWithContext(rCtx, http.MethodPost, "/payments", bytes.NewBuffer(payloadJSON))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Idempotency-Key", "test-key")

		recorder := httptest.NewRecorder()

		handler.ServeHTTP(recorder, request)

		return recorder
	}

	first := send()
	second := send()

	// 6. Assertions.

	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want 201", first.Code)
	}
	if second.Code != http.StatusOK {
		t.Fatalf("second status = %d, want 200", second.Code)
	}

	// Only one payment row must exist.
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM payments`).Scan(&count); err != nil {
		t.Fatalf("count payments: %v", err)
	}
	if count != 1 {
		t.Errorf("payments in db = %d, want 1", count)
	}
}
