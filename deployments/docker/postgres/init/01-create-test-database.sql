-- Creates a separate database for `go test` so tests never touch dev data.
-- Migrations for both databases are applied by the `migrate` service.
--
-- Postgres runs this file by itself only when the data volume is first created.
-- `make infra-up` also runs it on every start, so an existing volume gets the
-- database too. Postgres has no CREATE DATABASE IF NOT EXISTS: the SELECT
-- returns the statement only when the database is missing, and psql's \gexec
-- runs it.
SELECT 'CREATE DATABASE payflow_test'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'payflow_test')\gexec
