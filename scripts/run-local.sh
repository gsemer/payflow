#!/usr/bin/env bash
# Runs the API and the consumer together in one terminal for local development.
#
# - Log lines are prefixed with [api] / [consumer].
# - Ctrl+C stops both gracefully.
# - If either process exits on its own, the other one is stopped too.
#
# Needs the Docker infrastructure to be running: make infra-up
set -uo pipefail

cd "$(dirname "$0")/.."

echo "building api and consumer..."
mkdir -p bin
go build -o bin/api ./cmd/api || exit 1
go build -o bin/consumer ./cmd/consumer || exit 1

# Prefixes each line with a label. It ignores Ctrl+C so it keeps printing the
# apps' shutdown logs, and the apps never write to a closed pipe.
prefix() {
  trap '' INT TERM
  exec awk -v label="$1" '{ print label " " $0; fflush() }'
}

bin/api      > >(prefix "[api]     ") 2>&1 &
api=$!
bin/consumer > >(prefix "[consumer]") 2>&1 &
consumer=$!

interrupted=0
stop() {
  trap - INT TERM
  kill -TERM "$api" "$consumer" 2>/dev/null
  wait "$api" "$consumer" 2>/dev/null
}
on_signal() {
  interrupted=1
  stop
}
trap on_signal INT TERM

# Poll instead of `wait -n`, which the bash that ships with macOS (3.2) lacks.
while kill -0 "$api" 2>/dev/null && kill -0 "$consumer" 2>/dev/null; do
  sleep 1
done

if [ "$interrupted" -eq 0 ]; then
  kill -0 "$api" 2>/dev/null || echo "api exited; stopping consumer" >&2
  kill -0 "$consumer" 2>/dev/null || echo "consumer exited; stopping api" >&2
  stop
  exit 1
fi
