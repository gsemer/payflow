#!/bin/bash
# E3: same Idempotency-Key, different payload, through the real HTTP API.
source "$(dirname "$0")/lib.sh"; DB=e3
http() { # port key amount currency : full response incl. headers
  curl -si -m 10 -X POST localhost:$1/payments -H "Idempotency-Key: $2" -H 'Content-Type: application/json' -d "{\"amount\":$3,\"currency\":\"$4\"}" | tr -d '\r'; echo; }
stats() { # label : redis hit/miss counters + PG index scan counters (path evidence)
  sleep 2; echo "[$1] redis: $(docker exec $RD redis-cli INFO stats | grep -E 'keyspace_(hits|misses)' | tr -d '\r' | tr '\n' ' ')";
  echo "[$1] pg idx_scan: $(docker exec $PG psql -U postgres -d $DB -At -c "select string_agg(indexrelname||'='||idx_scan, ', ' order by indexrelname) from pg_stat_user_indexes where relname in ('idempotency_keys','payments')")"; }
log "== E3 setup: fresh db, fresh redis keyspace, topic"; new_db $DB; docker exec $RD redis-cli FLUSHALL; docker exec $RD redis-cli CONFIGRESETSTAT >/dev/null; reset_topic >/dev/null
start_api pf2-api-redis $DB 18080 $RD:6379                     # Redis ENABLED
start_api pf2-api-noredis $DB 18081 pf2-no-such-redis:6379     # Redis DISABLED (unreachable host -> every cache call errors -> PG path)
wait_until 30 "api-redis ready" curl -sf localhost:18080/ready; wait_until 30 "api-noredis ready" curl -sf localhost:18081/ready
log "redis keys at start: [$(docker exec $RD redis-cli --scan)]"; stats start

log "################ CASE A (PostgreSQL path, Redis unreachable for this API instance)"
stats A0
log "A1: key K-A amount=100 USD"; http 18081 K-A 100 USD | tee logs/e3_caseA_1.txt; stats A1
log "redis keys after A1: [$(docker exec $RD redis-cli --scan)] (empty => this instance never populated Redis)"
log "A2: key K-A amount=999 EUR (different payload)"; http 18081 K-A 999 EUR | tee logs/e3_caseA_2.txt; stats A2

log "################ CASE B (Redis cache-hit path)"
log "B1: key K-B amount=100 USD"; http 18080 K-B 100 USD | tee logs/e3_caseB_1.txt
log "cache entry: key=$(docker exec $RD redis-cli --scan) ; value(s):"; for k in $(docker exec $RD redis-cli --scan | tr -d '\r'); do echo "  $k => $(docker exec $RD redis-cli GET $k) (ttl $(docker exec $RD redis-cli TTL $k)s)"; done | tee logs/e3_caseB_cache_entry.txt
stats B1
log "B2: key K-B amount=999 EUR (different payload)"; http 18080 K-B 999 EUR | tee logs/e3_caseB_2.txt; stats B2

log "################ CASE C (positive control: identical key + identical payload)"
log "C1 (PG path): K-C1 100 USD twice via no-redis instance"; http 18081 K-C1 100 USD | tee logs/e3_caseC1_1.txt; http 18081 K-C1 100 USD | tee logs/e3_caseC1_2.txt
log "C2 (cache path): K-C2 100 USD twice via redis instance"; http 18080 K-C2 100 USD | tee logs/e3_caseC2_1.txt; http 18080 K-C2 100 USD | tee logs/e3_caseC2_2.txt
stats end

log "################ DB STATE per idempotency key"
q $DB "select k.idempotency_key, k.payment_id, p.amount, p.currency, p.status,
  (select count(*) from payments p2 where p2.id=k.payment_id) as payment_rows,
  (select count(*) from outbox_events o where o.aggregate_id=k.payment_id) as outbox_rows
  from idempotency_keys k join payments p on p.id=k.payment_id order by k.idempotency_key" | tee logs/e3_db_state.txt
q $DB "select (select count(*) from payments) as payments_total, (select count(*) from idempotency_keys) as keys_total, (select count(*) from outbox_events) as outbox_total" | tee -a logs/e3_db_state.txt
q $DB "select id as event_id, aggregate_id as payment_id, payload->>'Amount' as amount, payload->>'Currency' as currency from outbox_events order by created_at" | tee -a logs/e3_db_state.txt
docker logs pf2-api-redis > logs/e3_api_redis.log 2>&1; docker logs pf2-api-noredis > logs/e3_api_noredis.log 2>&1
docker rm -f pf2-api-redis pf2-api-noredis >/dev/null
