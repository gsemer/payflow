#!/bin/bash
# Shared helpers for the Phase 2 experiments (isolated, pf2-* resources only).
export REPO="${REPO:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)}"  # repository root (review/phase-2/evidence/scripts -> 4 levels up)
export EV=$REPO/review/phase-2/evidence
export NET=pf2-net PG=pf2-pg RP=pf2-rp RD=pf2-redis BIN=/tmp/pf2-bin
export TOPIC=payments.created GROUP=payflow-consumer-group
ts() { perl -MTime::HiRes=time -MPOSIX=strftime -e '$t=time; printf "%s.%03dZ", strftime("%H:%M:%S",gmtime($t)), ($t-int($t))*1000'; }
log() { echo "[$(ts)] $*"; }
psqld() { local db=$1; shift; docker exec -i $PG psql -U postgres -d "$db" -v ON_ERROR_STOP=1 "$@"; }
q() { local db=$1; shift; psqld "$db" -P pager=off -c "$*"; }
rpk() { docker exec $RP rpk "$@"; }
grp() { rpk group describe $GROUP 2>&1; }
# committed offset of group on partition 0 ("-" if none)
committed() { rpk group describe $GROUP 2>/dev/null | awk '$1=="'$TOPIC'" && $2=="0" {print $3; f=1} END{if(!f)print "-"}'; }
reset_topic() { rpk group delete $GROUP >/dev/null 2>&1; rpk topic delete $TOPIC >/dev/null 2>&1; rpk topic create $TOPIC -p 1 -r 1; }
new_db() { docker exec $PG psql -U postgres -c "DROP DATABASE IF EXISTS $1" -c "CREATE DATABASE $1" >/dev/null; for f in $REPO/migrations/*.up.sql; do docker exec -i $PG psql -U postgres -d $1 -v ON_ERROR_STOP=1 -q < $f >/dev/null; done; }
start_api() { # name db port [redis_addr]
  docker rm -f $1 >/dev/null 2>&1
  docker run -d --name $1 --network $NET -p $3:8080 -v $BIN:/b:ro -e PORT=8080 \
    -e DATABASE_URL="postgres://postgres:postgres@$PG:5432/$2?sslmode=disable" \
    -e REDIS_ADDR="${4:-$RD:6379}" -e KAFKA_BROKERS=$RP:9092 alpine:latest /b/api >/dev/null; }
start_consumer() { # name db
  docker rm -f $1 >/dev/null 2>&1
  docker run -d --name $1 --network $NET -v $BIN:/b:ro \
    -e DATABASE_URL="postgres://postgres:postgres@$PG:5432/$2?sslmode=disable" \
    -e KAFKA_BROKERS=$RP:9092 alpine:latest /b/consumer >/dev/null; }
pay() { # port key amount currency  -> prints status + body
  curl -s -m 10 -w '\nHTTP_STATUS=%{http_code}\n' -X POST localhost:$1/payments -H "Idempotency-Key: $2" -H 'Content-Type: application/json' -d "{\"amount\":$3,\"currency\":\"$4\"}"; }
wait_until() { # deadline_s description cmd...   (bounded polling)
  local dl=$(( $(date +%s) + $1 )); local d=$2; shift 2
  while [ $(date +%s) -lt $dl ]; do if "$@" >/dev/null 2>&1; then log "OK: $d"; return 0; fi; sleep 0.3; done
  log "TIMEOUT: $d"; return 1; }

# ---- experiment helpers ----
HDRFMT='partition=%p offset=%o ts_ms=%d key=%k headers=%h{%k=%v } value=%v\n'
broker_dump() { docker exec $RP timeout 8 rpk topic consume $TOPIC -o start -f "$HDRFMT" 2>&1; }
recon() { # db : per-event reconciliation
  q $1 "select o.id as event_id, o.aggregate_id as payment_id, o.published_at is not null as published,
   (select count(*) from processed_events pe where pe.event_id=o.id::text) as processed_events,
   (select count(*) from payment_ledger l where l.event_id=o.id) as ledger_rows
   from outbox_events o order by o.created_at"; }
install_fault() { # db  (table-driven trigger on payment_ledger; inactive until a row is put in pf2_fault)
  psqld $1 -q <<'SQL'
CREATE TABLE pf2_fault(payment_id uuid PRIMARY KEY);
CREATE FUNCTION pf2_fault_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF EXISTS (SELECT 1 FROM pf2_fault f WHERE f.payment_id = NEW.payment_id) THEN
    RAISE EXCEPTION 'pf2 injected fault: ledger insert rejected for payment %', NEW.payment_id USING ERRCODE = '53300';
  END IF; RETURN NEW; END $$;
CREATE TRIGGER pf2_fault_trg BEFORE INSERT ON payment_ledger FOR EACH ROW EXECUTE FUNCTION pf2_fault_fn();
SQL
}
remove_fault() { psqld $1 -q -c "DROP TRIGGER pf2_fault_trg ON payment_ledger; DROP FUNCTION pf2_fault_fn(); DROP TABLE pf2_fault;"; }
start_monitor() { # $1 = outfile name inside rp container ; samples committed offset ~every 0.2-0.3s
  docker exec $RP rm -f /tmp/mon.stop /tmp/$1
  docker exec -d $RP sh -c "while [ ! -f /tmp/mon.stop ]; do echo \"\$(date +%H:%M:%S.%N | cut -c1-12) committed=\$(rpk group describe $GROUP 2>/dev/null | awk '\$1==\"$TOPIC\" && \$2==\"0\" {print \$3; f=1} END{if(!f)print \"-\"}') state=\$(rpk group describe $GROUP 2>/dev/null | awk '\$1==\"STATE\"{print \$2}')\"; sleep 0.1; done > /tmp/$1"; }
stop_monitor() { docker exec $RP touch /tmp/mon.stop; sleep 1; docker cp $RP:/tmp/$1 $2; }
offsets_topic_dump() { docker exec $RP timeout 8 rpk topic consume __consumer_offsets -o start -f 'ts_ms=%d off=%o key=%k val=%v
' 2>&1 | LC_ALL=C tr -c '[:print:]
' '.' | grep -a "$GROUP" ; }
