#!/usr/bin/env bash
set -euo pipefail

services=(
  "gateway  http://127.0.0.1:8081/healthz"
  "synccore http://127.0.0.1:8082/healthz"
  "agent    http://127.0.0.1:8083/healthz"
)

timeout="${STACK_WAIT_TIMEOUT:-180}"
deadline=$((SECONDS + timeout))

for entry in "${services[@]}"; do
  name="${entry%% *}"
  url="${entry##* }"
  printf 'waiting for %-9s' "$name"
  until curl -fsS -o /dev/null "$url" 2>/dev/null; do
    if (( SECONDS >= deadline )); then
      echo " timeout after ${timeout}s"
      exit 1
    fi
    printf '.'
    sleep 2
  done
  echo " ok"
done

echo "stack is ready"
