#!/bin/bash
# Real-broker data flow: one record into the topic the manifest reads, and
# the fixture's shape on the bus, delivered by kafka-in. Staged env: NATS_P,
# BROKER_P, DIR.
set -euo pipefail
B="$(dirname "$0")/../../../../e2e/admission/brokers/kafka.sh"
GOT=$(mktemp)
trap 'rm -f "$GOT"' EXIT
( timeout 30 nats -s "nats://127.0.0.1:$NATS_P" sub vx.kafka.orders.in --count=1 --raw 2>/dev/null | head -1 > "$GOT" ) &
SUB=$!
sleep 1
tr -d '\n' < "$DIR/fixture.json" | "$B" produce "$BROKER_P" orders
wait $SUB || true
[ -s "$GOT" ] || { echo "the record never reached vx.kafka.orders.in"; exit 1; }
python3 - "$DIR/fixture.json" "$(cat "$GOT")" << 'PY'
import json, sys
assert set(json.load(open(sys.argv[1]))) == set(json.loads(sys.argv[2])), "shape mismatch"
PY
echo "kafka->bus ok"
