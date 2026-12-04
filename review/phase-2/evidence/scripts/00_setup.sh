#!/bin/bash
# Creates the isolated infrastructure (network + postgres + redpanda + redis) and builds binaries OUTSIDE the repo.
source "$(dirname "$0")/lib.sh"
docker network create $NET >/dev/null 2>&1
docker run -d --name $PG --network $NET -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres postgres:16-alpine >/dev/null
docker run -d --name $RD --network $NET redis:7-alpine redis-server --appendonly yes >/dev/null
docker run -d --name $RP --network $NET -p 19092:9092 redpandadata/redpanda:latest redpanda start --overprovisioned --smp 1 --memory 1G --reserve-memory 0M --node-id 0 --check=false --kafka-addr PLAINTEXT://0.0.0.0:9092 --advertise-kafka-addr PLAINTEXT://$RP:9092 >/dev/null
mkdir -p $BIN
docker run --rm -v $REPO:/src:ro -v $BIN:/out -w /src -e GOCACHE=/tmp/gocache -e GOPATH=/tmp/gopath -e CGO_ENABLED=0 -e GOOS=linux golang:1.26 \
  sh -c 'go version && go build -o /out/api ./cmd/api && go build -o /out/consumer ./cmd/consumer && ls -l /out' 2>&1 | grep -v 'go: downloading'
wait_until 60 "postgres ready" docker exec $PG pg_isready -U postgres
wait_until 90 "redpanda ready" docker exec $RP rpk cluster info
wait_until 20 "redis ready" docker exec $RD redis-cli ping
