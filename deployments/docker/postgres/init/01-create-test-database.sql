-- Runs once, when the postgres_data volume is first initialised.
-- Creates a separate database for `go test` so tests never touch dev data.
-- Migrations for both databases are applied by the `migrate` service.
CREATE DATABASE payflow_test;
