#!/bin/sh
set -eu
base=http://127.0.0.1:8080/api
key="demo-$(date +%s)-$$"
echo "Before"
curl -fsS "$base/accounts"
for attempt in 1 2; do
    printf '\nAttempt %s\n' "$attempt"
    curl -fsSi "$base/transfers" -H 'Content-Type: application/json' \
      -H "Idempotency-Key: $key" \
      -d '{"from":"checking","to":"savings","amountCents":2500}'
done
printf '\nAfter\n'
curl -fsS "$base/accounts"
echo
