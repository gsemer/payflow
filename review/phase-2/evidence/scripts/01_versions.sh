#!/bin/bash
source "$(dirname "$0")/lib.sh"
echo "date: $(date -u)"; echo "host: $(uname -a)"; docker version --format 'docker client {{.Client.Version}} / server {{.Server.Version}}'
cd $REPO; echo "git HEAD: $(git rev-parse HEAD)"; grep -E 'go-redis|franz-go|pgx/v5|^go ' go.mod
for i in golang:1.26 postgres:16-alpine redpandadata/redpanda:latest redis:7-alpine alpine:latest; do
  echo "image $i -> $(docker image inspect $i --format '{{.Id}} | digests={{.RepoDigests}}')"; done
for c in $PG $RP $RD; do echo "container $c image-id: $(docker inspect $c --format '{{.Image}}')"; done
echo "postgres: $(docker exec $PG psql -U postgres -At -c 'select version()')"
echo "redpanda: $(docker exec $RP rpk version | tr '\n' ' ')"
echo "redis: $(docker exec $RD redis-server --version)"
echo "binaries built from working tree (read-only mount) with golang:1.26: $(ls -l $BIN | tr '\n' ';')"; shasum -a 256 $BIN/api $BIN/consumer
echo "franz-go autocommit default / DisableAutoCommit usage in consumer:"; grep -n "DisableAutoCommit\|AutoCommit" $REPO/cmd/consumer/main.go || echo "  (consumer does not reference AutoCommit options => defaults)"
