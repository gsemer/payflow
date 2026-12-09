COMPOSE := docker compose -f deployments/docker/docker-compose.yml

# Database the migrate-* targets act on: `make migrate-version DB_NAME=payflow_test`
DB_NAME ?= payflow

# migrate runs in a container on the compose network, so it reaches Postgres as "postgres".
MIGRATE_DB_URL = postgres://postgres:postgres@postgres:5432/$(DB_NAME)?sslmode=disable
MIGRATE = $(COMPOSE) run --rm --no-deps --entrypoint migrate migrate -path /migrations -database "$(MIGRATE_DB_URL)"

# Tests connect from the host through the published port.
TEST_DSN ?= postgres://postgres:postgres@localhost:5432/payflow_test?sslmode=disable

.PHONY: infra-up infra-down infra-reset infra-ps infra-logs psql \
	migrate-up migrate-down migrate-version run test

## Application (runs on the host)

# Run the API and the consumer together in one terminal. Ctrl+C stops both.
# Needs `make infra-up` first (or in one go: `make infra-up run`).
run:
	@./scripts/run-local.sh

## Infrastructure (PostgreSQL, Redis, Redpanda in Docker)

# Start the services and wait until healthy, then apply migrations and create topics.
# The one-shot jobs use `run` because `up --wait` treats an exited container as a failure.
# The init SQL runs here as well, because Postgres runs it by itself only on a new volume.
infra-up:
	$(COMPOSE) up -d --wait postgres redis redpanda
	$(COMPOSE) exec -T postgres psql -v ON_ERROR_STOP=1 -U postgres -d payflow -f /docker-entrypoint-initdb.d/01-create-test-database.sql
	$(COMPOSE) run --rm migrate
	$(COMPOSE) run --rm redpanda-init

# Stop containers. Data volumes are kept.
infra-down:
	$(COMPOSE) down --remove-orphans

# Delete all local data (Postgres, Redis, Redpanda volumes) and start fresh.
infra-reset:
	$(COMPOSE) down -v --remove-orphans
	$(MAKE) infra-up

infra-ps:
	$(COMPOSE) ps -a

infra-logs:
	$(COMPOSE) logs -f

psql:
	$(COMPOSE) exec postgres psql -U postgres -d $(DB_NAME)

## Migrations (run in Docker; no local migrate CLI needed)

migrate-up:
	$(MIGRATE) up

migrate-down:
	$(MIGRATE) down 1

migrate-version:
	$(MIGRATE) version

## Tests (use the payflow_test database, never dev data)

test:
	PAYFLOW_TEST_DSN="$(TEST_DSN)" go test ./...
