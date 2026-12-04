#!/bin/bash
# Healthy end-to-end baseline (DB: base). Payment -> outbox -> Redpanda -> consumer -> processed_events/ledger -> committed offset.
source "$(dirname "$0")/lib.sh"
log "reset: db base, topic $TOPIC (1 partition), group"; new_db base; reset_topic
start_api pf2-api base 18080; start_consumer_later=1
wait_until 30 "api ready" curl -sf localhost:18080/ready
log "POST payment"; pay 18080 base-key-1 100 USD
q base "select id, amount, currency, status from payments"
q base "select id as event_id, event_type, aggregate_id, published_at is not null as published from outbox_events"
wait_until 20 "outbox event published" bash -c "docker exec $PG psql -U postgres -d base -At -c 'select count(*) from outbox_events where published_at is not null' | grep -q '^1$'"
log "record on broker:"; rpk topic consume $TOPIC -o start -n 1 -f 'partition=%p offset=%o key=%k headers=%h value=%v\n'
log "group before consumer:"; grp
start_consumer pf2-consumer base
wait_until 40 "ledger row exists" bash -c "docker exec $PG psql -U postgres -d base -At -c 'select count(*) from payment_ledger' | grep -q '^1$'"
wait_until 15 "committed offset = 1" bash -c "docker exec $RP rpk group describe $GROUP | grep -E '^$TOPIC +0 +1 '"
log "DB state:"; q base "select event_id, processed_at from processed_events"; q base "select event_id, payment_id, amount, currency from payment_ledger"
log "group:"; grp
log "consumer logs:"; docker logs -t pf2-consumer 2>&1
docker logs -t pf2-api 2>&1 | grep -i -E "publish|outbox" | head
docker rm -f pf2-api pf2-consumer >/dev/null
