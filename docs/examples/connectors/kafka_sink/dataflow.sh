#!/bin/bash
# Real-broker data flow: one bus message with a key and an id on the subject
# the manifest reads, and its record read back from the topic kafka-out
# wrote it to: the key, the fixture as the value, and the message's id in
# Vejas-Emit-Id. Staged env: NATS_P, BROKER_P, DIR.
set -euo pipefail
B="$(dirname "$0")/../../../../e2e/admission/brokers/kafka.sh"
ID="admission-kafka-sink-$$"
nats -s "nats://127.0.0.1:$NATS_P" pub vx.kafka.orders.out "$(tr -d '\n' < "$DIR/fixture.json")" \
  -H "Vejas-Key:SO#1001" -H "Nats-Msg-Id:$ID" > /dev/null
GOT=$("$B" consume "$BROKER_P" orders.enriched 1 || true)
[ -n "$GOT" ] || { echo "no record reached the topic orders.enriched"; exit 1; }
python3 - "$DIR/fixture.json" "$ID" "$GOT" << 'PY'
import json, sys
want, msg_id, got = json.load(open(sys.argv[1])), sys.argv[2], sys.argv[3]
line = got.splitlines()[-1]
fields = line.split("\t", 2)
assert len(fields) == 3, ("not headers, key and value", got)
headers, key, value = fields
assert key == "SO#1001", ("key", line)
assert json.loads(value) == want, ("value", line)
assert "Vejas-Emit-Id:" + msg_id in headers.split(","), ("Vejas-Emit-Id", line)
PY
echo "bus->kafka ok"
