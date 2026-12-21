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

	"github.com/ravikirankb/payflow/internal/model"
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
		"postgres:16",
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

func sendRequest(ctx context.Context, t *testing.T, handler http.HandlerFunc, data []byte, key string) *httptest.ResponseRecorder {
	t.Helper()

	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/payments", bytes.NewBuffer(data))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)

	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	return recorder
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

	// 4. Send a valid request with a timeout.

	payload := CreatePaymentRequest{
		Amount:   1050,
		Currency: "EUR",
	}

	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("failed to marshal request body: %v", err)
	}

	rCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	recorder := sendRequest(rCtx, t, handler, payloadJSON, "test-key")

	// 5. Assert the error mapping.

	// Expected vs actual status codes.
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", recorder.Code)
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
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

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

	// 5. Replay simulation.

	rCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	first := sendRequest(rCtx, t, handler, payloadJSON, "test-key")
	second := sendRequest(rCtx, t, handler, payloadJSON, "test-key")

	// 6. Assertions.

	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want 201", first.Code)
	}
	if second.Code != http.StatusOK {
		t.Fatalf("second status = %d, want 200", second.Code)
	}

	if first.Header().Get("Idempotency-Replayed") != "false" {
		t.Fatal("first request should not be a replay")
	}
	if second.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatal("second request should not be a replay")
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

func TestCreatePayment_Conflict_Returns409(t *testing.T) {
	ctx := context.Background()

	// 1. Start a real Postgres.

	_, db := initPostgres(ctx, t)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	// 2. Initialize the stack using the actual constructors.

	handler := initHandler(t, db)

	// 4. Define the request.

	payload1 := CreatePaymentRequest{
		Amount:   1050,
		Currency: "EUR",
	}
	payload2 := CreatePaymentRequest{
		Amount:   105,
		Currency: "EUR",
	}

	payloadJSON1, err := json.Marshal(payload1)
	if err != nil {
		t.Fatalf("failed to marshal request body: %v", err)
	}

	payloadJSON2, err := json.Marshal(payload2)
	if err != nil {
		t.Fatalf("failed to marshal request body: %v", err)
	}

	// 5. Replay simulation.

	rCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	first := sendRequest(rCtx, t, handler, payloadJSON1, "test-key")
	second := sendRequest(rCtx, t, handler, payloadJSON2, "test-key")

	// 6. Assertions.

	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want 201", first.Code)
	}
	if second.Code != http.StatusConflict {
		t.Fatalf("second status = %d, want 409", second.Code)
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

func TestCreatePayment_DeadlineExceeded_Returns504(t *testing.T) {
	ctx := context.Background()

	// 1. Start a real Postgres.

	_, db := initPostgres(ctx, t)
	db.SetMaxIdleConns(1)

	// 2. Initialize the stack using the actual constructors.

	handler := initHandler(t, db)

	// 3. Define the request.

	payload := CreatePaymentRequest{
		Amount:   1050,
		Currency: "EUR",
	}

	payloadJSON, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("failed to marshal request body: %v", err)
	}
	t.Logf("request body: %s", payloadJSON)

	// 4. Send a request with a tiny timeout.

	rCtx, cancel := context.WithTimeout(ctx, time.Microsecond)
	defer cancel()

	recorder := sendRequest(rCtx, t, handler, payloadJSON, "test-key")

	// 5. Assertions.

	if recorder.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504", recorder.Code)
	}
}

func TestCreatePayment_BadRequest(t *testing.T) {
	handler := initHandler(t, nil)

	tcs := []struct {
		name string
		data string
		key  string
		code int
		body ErrorResponse
	}{
		{
			name: "InvalidRequestBody",
			data: `{"amount": 1050, "currency": "EUR", "unknown": "undefined field"}`,
			key:  "test-key",
			code: http.StatusBadRequest,
			body: ErrorResponse{
				Error: APIError{
					Code:    "invalid_request_body",
					Message: "invalid request body",
				},
			},
		},
		{
			name: "ValidationErrors",
			data: `{"amount": 0, "currency": "EURO"}`,
			key:  "test-key",
			code: 400,
			body: ErrorResponse{
				Error: APIError{
					Code:    "validation_failed",
					Message: "request validation failed",
					Details: []model.FieldError{
						{
							Field:   "amount",
							Message: "must be greater than zero",
						},
						{
							Field:   "currency",
							Message: "must be a 3-letter ISO code",
						},
						{
							Field:   "currency",
							Message: "is not supported",
						},
					},
				},
			},
		},
		{
			name: "IdempotencyKeyRequired",
			data: `{"amount": 1050, "currency": "EUR"}`,
			key:  "",
			code: 400,
			body: ErrorResponse{
				Error: APIError{
					Code:    "validation_failed",
					Message: "request validation failed",
					Details: []model.FieldError{
						{
							Field:   "idempotency_key",
							Message: "is required",
						},
					},
				},
			},
		},
		{
			name: "RequestBodyTooLarge",
			data: `{"amount":1050,"currency":"` + strings.Repeat("A", 16*1024) + `"}`,
			key:  "test-key",
			code: http.StatusRequestEntityTooLarge,
			body: ErrorResponse{
				Error: APIError{
					Code:    "request_body_too_large",
					Message: "request body too large",
					Details: nil,
				},
			},
		},
		{
			name: "InvalidRequestBodyEOF",
			data: `{"amount": 1050, "currency": "EUR"}{"key": "value"}`,
			key:  "test-key",
			code: 400,
			body: ErrorResponse{
				Error: APIError{
					Code:    "invalid_request_body",
					Message: "invalid request body",
					Details: nil,
				},
			},
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			recorder := sendRequest(ctx, t, handler, []byte(tc.data), tc.key)

			if recorder.Code != tc.code {
				t.Fatalf("status code = %d, want %d", recorder.Code, tc.code)
			}

			var got ErrorResponse
			if err := json.NewDecoder(recorder.Body).Decode(&got); err != nil {
				t.Fatalf("failed to decode response body: %v", err)
			}

			if got.Error.Code != tc.body.Error.Code {
				t.Fatalf("error code = %v, want %v", got.Error.Code, tc.body.Error.Code)
			}

			if got.Error.Message != tc.body.Error.Message {
				t.Fatalf("error message = %v, want %v", got.Error.Message, tc.body.Error.Message)
			}

			gotDetails, _ := json.Marshal(got.Error.Details)
			wantDetails, _ := json.Marshal(tc.body.Error.Details)
			if string(gotDetails) != string(wantDetails) {
				t.Fatalf("error details = %s, want %s", gotDetails, wantDetails)
			}
		})
	}
}
