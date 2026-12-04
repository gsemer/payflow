#!/bin/bash
# E2: single valid event A fails (injected PG error); no later record exists. Does auto-commit advance the offset?
source "$(dirname "$0")/lib.sh"; DB=e2
log "== E2 setup: fresh db/topic/group"; new_db $DB; reset_topic
start_api pf2-api $DB 18080; wait_until 30 "api ready" curl -sf localhost:18080/ready
log "POST A"; pay 18080 e2-key-A 333 USD | tee /tmp/e2_a.txt
A=$(sed -n 1p /tmp/e2_a.txt | sed 's/.*"ID":"\([^"]*\)".*/\1/'); echo "A_PAYMENT_ID=$A"
wait_until 20 "A published" bash -c "docker exec $PG psql -U postgres -d $DB -At -c 'select count(*) from outbox_events where published_at is not null' | grep -q '^1$'"
sleep 4; docker rm -f pf2-api >/dev/null   # publisher stopped: no further records will ever be produced
log "-- before fault"; recon $DB; broker_dump | tee logs/e2_broker_records.log; grp | head -8
install_fault $DB; psqld $DB -q -c "INSERT INTO pf2_fault VALUES ('$A')"; log "FAULT ACTIVE for payment A=$A"
start_monitor mon_e2.log
log "== start ORIGINAL consumer"; start_consumer pf2-consumer $DB
log "observing 22s (>3 x 5s autocommit interval), consumer kept running, no further records"; sleep 22
log "-- DB state with fault active"; recon $DB; q $DB "select count(*) as processed_events_rows from processed_events"; q $DB "select count(*) as ledger_rows from payment_ledger"; grp | tail -3
log "== REMOVE fault"; remove_fault $DB; log "FAULT REMOVED"
log "== restart consumer"; docker restart pf2-consumer >/dev/null; log "consumer restarted"; sleep 15
log "-- DB state after fault removal + restart"; recon $DB; grp | tail -3
stop_monitor mon_e2.log logs/e2_offset_monitor.log
docker logs -t pf2-consumer > logs/e2_consumer.log 2>&1
offsets_topic_dump > logs/e2_consumer_offsets_topic.log
log "== CONTROL: delete group, restart consumer -> A should now apply"
docker stop pf2-consumer >/dev/null; rpk group delete $GROUP; start_consumer pf2-consumer $DB; sleep 8
recon $DB; grp | tail -3; docker logs -t pf2-consumer > logs/e2_consumer_control.log 2>&1
docker rm -f pf2-consumer >/dev/null
