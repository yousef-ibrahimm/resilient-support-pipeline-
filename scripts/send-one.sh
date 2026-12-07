#!/bin/sh
set -eu

timestamp=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
id="lab-$(date -u '+%Y%m%dT%H%M%SZ')-$$"
printf 'Sending message %s\n' "$id" >&2
curl --silent --show-error --fail-with-body --write-out '\nHTTP %{http_code}\n' \
  --header 'Content-Type: application/json' \
  --data "{\"id\":\"$id\",\"from\":\"lab@example.test\",\"text\":\"How can I change my shipping address?\",\"timestamp\":\"$timestamp\"}" \
  "${WEBHOOK_URL:-http://localhost:3000/webhook}"
