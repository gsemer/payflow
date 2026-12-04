#!/bin/bash
source "$(dirname "$0")/lib.sh"
docker rm -fv pf2-api pf2-api-redis pf2-api-noredis pf2-consumer $PG $RP $RD 2>&1
docker network rm $NET 2>&1
rm -rf $BIN /tmp/e1_a.txt /tmp/e1_b.txt /tmp/e2_a.txt
echo "--- remaining pf2 containers/networks/volumes:"; docker ps -a --format '{{.Names}}' | grep pf2 || echo "none (containers)"; docker network ls --format '{{.Name}}' | grep pf2 || echo "none (networks)"
docker volume ls -q --filter dangling=true | wc -l | xargs echo "dangling volumes (should not include ours; count):"
echo "--- other (pre-existing) containers still running: $(docker ps --format '{{.Names}}' | wc -l)"
cd $REPO; echo "--- git status:"; git status --short; echo "--- diff of tracked files (empty = unchanged):"; git diff --stat; echo "HEAD=$(git rev-parse HEAD)"
echo "elapsed since Phase 2 start: $(( $(date +%s) - $(cat /tmp/payflow_p2_start 2>/dev/null || date +%s) ))s"
