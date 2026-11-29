
DB_URL ?= postgres://postgres:postgres@localhost:5432/payflow?sslmode=disable

.PHONY: migrate-up migrate-down migrate-version

migrate-up:
	migrate -path migrations -database "$(DB_URL)" up

migrate-down:
	migrate -path migrations -database "$(DB_URL)" down 1

migrate-version:
	migrate -path migrations -database "$(DB_URL)" version
