#!/bin/bash
# E1: valid event A fails (injected PG error), later valid event B on same partition succeeds.
source "$(dirname "$0")/lib.sh"; DB=e1
log "== E1 setup: fresh db/topic/group"; new_db $DB; reset_topic; rpk topic describe $TOPIC -p | head -5
start_api pf2-api $DB 18080; wait_until 30 "api ready" curl -sf localhost:18080/ready
log "POST A"; pay 18080 e1-key-A 111 USD | tee /tmp/e1_a.txt
A=$(sed -n 1p /tmp/e1_a.txt | sed 's/.*"ID":"\([^"]*\)".*/\1/'); echo "A_PAYMENT_ID=$A"
wait_until 20 "A published" bash -c "docker exec $PG psql -U postgres -d $DB -At -c 'select count(*) from outbox_events where published_at is not null' | grep -q '^1$'"
log "POST B"; pay 18080 e1-key-B 222 USD | tee /tmp/e1_b.txt
B=$(sed -n 1p /tmp/e1_b.txt | sed 's/.*"ID":"\([^"]*\)".*/\1/'); echo "B_PAYMENT_ID=$B"
wait_until 20 "B published" bash -c "docker exec $PG psql -U postgres -d $DB -At -c 'select count(*) from outbox_events where published_at is not null' | grep -q '^2$'"
docker rm -f pf2-api >/dev/null   # no more producers; topic content is now fixed
log "-- outbox / broker state before fault"; recon $DB; broker_dump; log "group (no consumer yet):"; grp | head -8
log "== install fault trigger, then activate for A only"; install_fault $DB; cp /dev/null /dev/null
psqld $DB -q -c "INSERT INTO pf2_fault VALUES ('$A')"; log "FAULT ACTIVE for payment A=$A"
start_monitor mon_e1.log
T0=$(ts); log "== start ORIGINAL consumer (T0=$T0)"; start_consumer pf2-consumer $DB
wait_until 40 "B applied (ledger row for B)" bash -c "docker exec $PG psql -U postgres -d $DB -At -c \"select count(*) from payment_ledger where payment_id='$B'\" | grep -q '^1$'"
log "B applied; observing 14s (> 2 autocommit intervals of 5s) with consumer running"; sleep 14
log "-- DB state with fault active"; recon $DB; q $DB "select event_id from processed_events"; grp
log "== REMOVE fault"; remove_fault $DB; log "FAULT REMOVED"
log "== restart consumer (SIGTERM stop + start)"; docker restart pf2-consumer >/dev/null; log "consumer restarted"
log "observing 15s after restart"; sleep 15
log "-- DB state after fault removal + restart"; recon $DB; grp
stop_monitor mon_e1.log logs/e1_offset_monitor.log
docker logs -t pf2-consumer > logs/e1_consumer.log 2>&1
log "-- __consumer_offsets commit records (broker side)"; offsets_topic_dump | tee logs/e1_consumer_offsets_topic.log
log "== CONTROL (not part of observation window): delete group, restart consumer -> proves A is valid & would succeed"
docker stop pf2-consumer >/dev/null; rpk group delete $GROUP; start_consumer pf2-consumer $DB; sleep 8
recon $DB; grp | tail -3; docker logs -t pf2-consumer > logs/e1_consumer_control.log 2>&1
docker rm -f pf2-consumer >/dev/null
