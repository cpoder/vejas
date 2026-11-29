#!/bin/bash
# The AMQP bridge carries what it can, and loses nothing in silence (ADR-0026,
# ADR-0042, ADR-0043), against a real RabbitMQ and without the runtime: emits
# are emulated with `nats pub` and the headers the runtime would set on them.
#  a) a round trip, bus → queue → bus, stores every message, though each comes
#     back with the id of the emit it was: a source sets no id by default. What
#     a message carries goes and comes back, but not a time before 1970, nor
#     the headers http-in let in; and a bare relay from a source to a sink
#     sends none of the headers the source let in;
#  a2) with VEJAS_AMQP_DEDUPE_MESSAGE_ID=1, two copies of one message_id are
#     stored once and the log counts the copy dropped; two bridges with units
#     of their own, reading copies of one message from same-named queues into
#     two subjects, store both, and with one unit, one;
#  b) VEJAS_AMQP_KEY_ROUTES=1 without VEJAS_AMQP_EXCHANGE does not start, nor
#     does a sink on an exchange the broker lacks; on an exchange, a key no
#     queue is bound to is a dead letter in VEJAS_DLQ, with the broker's reason;
#  c) a key past 255 bytes is a dead letter at once, and the bridge lives on;
#  d) an ordinary message after it is delivered;
#  e) after the broker closes every connection, a new message still makes the
#     round trip: the sink and the source opened theirs again.
#   e2e/amqp-carries.sh    (needs docker, nats-server and the nats CLI;
#                           AMQP_BIN names the binary)
set -uo pipefail
cd "$(dirname "$0")/.."
BIN="${AMQP_BIN:-connectors/amqp/target/release/vejas-amqp}"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path connectors/amqp/Cargo.toml" >&2; exit 1; }
NPORT=14371; RPORT=15791; RMQ=rmq-carries-$RPORT
URL=nats://127.0.0.1:$NPORT; AURL=amqp://guest:guest@127.0.0.1:$RPORT
S=$(mktemp -d); NP=""; PIDS=""
declare -A PID
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
cleanup(){ # the bridges first, so that they stop on a live bus and free their leases
  for p in $PIDS; do kill "$p" 2>/dev/null; done
  for p in $PIDS; do wait "$p" 2>/dev/null; done
  [ -n "$NP" ] && { kill "$NP" 2>/dev/null; wait "$NP" 2>/dev/null; }
  docker rm -f $RMQ > /dev/null 2>&1
  rm -rf "$S"
}
trap cleanup EXIT

bridge(){ # name, then env assignments: one bridge, its log in $S/<name>.log
  local name=$1; shift
  env NATS_URL=$URL VEJAS_AMQP_URL=$AURL "$@" "$BIN" > "$S/$name.log" 2>&1 &
  PID[$name]=$!; PIDS="$PIDS $!"
}
ready(){ # name: the bridge has its channel and runs its loop
  for _ in $(seq 1 150); do grep -qE '\] (sink|source): ' "$S/$1.log" 2>/dev/null && return 0; sleep 0.1; done
  echo "    $1 did not start:"; tail -5 "$S/$1.log" | sed 's/^/      /'; return 1
}
alive(){ kill -0 "${PID[$1]}" 2>/dev/null; }
stored(){ # how many messages the stream holds on a subject
  nats -s $URL stream subjects VEJAS --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin).get(sys.argv[1], 0))' "$1"
}
waitfor(){ # subject, count, [tenths of a second]
  for _ in $(seq 1 "${3:-150}"); do [ "$(stored "$1")" -ge "$2" ] 2>/dev/null && return 0; sleep 0.1; done; return 1
}
queued(){ # queue: how many messages RabbitMQ holds on it
  docker exec $RMQ rabbitmqctl list_queues -q name messages 2>/dev/null | awk -v q="$1" '$1 == q {print $2}'
}
get(){ # stream, subject filter: each message as {subject, headers, body}, one per line
  python3 - "$URL" "$1" "$2" <<'PY'
import base64, json, subprocess, sys
url, stream, subj, seq = sys.argv[1], sys.argv[2], sys.argv[3], 1
while True:
    raw = subprocess.run(["nats", "-s", url, "req", f"$JS.API.STREAM.MSG.GET.{stream}",
                          json.dumps({"seq": seq, "next_by_subj": subj})], capture_output=True, text=True).stdout
    try:
        msg = json.loads(raw).get("message")
    except Exception:
        break
    if not msg:
        break
    headers = {}
    for line in base64.b64decode(msg.get("hdrs") or "").decode().split("\r\n")[1:]:
        if ":" in line:
            name, value = line.split(":", 1)
            headers[name.strip()] = value.strip()
    print(json.dumps({"subject": msg["subject"], "headers": headers,
                      "body": base64.b64decode(msg.get("data") or "").decode()}))
    seq = msg["seq"] + 1
PY
}

docker rm -f $RMQ > /dev/null 2>&1
docker run -d --rm --name $RMQ -p 127.0.0.1:$RPORT:5672 rabbitmq:3-alpine > /dev/null || { echo "docker run failed"; exit 1; }
nats-server -js -sd "$S/n" -a 127.0.0.1 -p $NPORT > "$S/nats.log" 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
nats -s $URL stream add VEJAS --subjects 'vx.>' --defaults > /dev/null || { echo "no VEJAS stream"; exit 1; }
# the broker's own log line is the clean readiness signal: never exec into a
# booting RabbitMQ (e2e/admission/brokers/rabbitmq.sh)
up=""
for _ in $(seq 1 120); do docker logs $RMQ 2>&1 | grep -q "started TCP listener" && { up=1; break; }; sleep 1; done
[ -n "$up" ] || { echo "rabbitmq never came up"; exit 1; }
sleep 1
# the queues, a second vhost with a queue of the same name, and an exchange
# whose one binding takes the key "ok"
cat > "$S/defs.json" <<'JSON'
{"vhosts": [{"name": "e2e_twin"}],
 "permissions": [{"user": "guest", "vhost": "e2e_twin", "configure": ".*", "write": ".*", "read": ".*"}],
 "queues": [
  {"name": "e2e.loop", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.relay", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.dup", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.twin", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.twin", "vhost": "e2e_twin", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.keyed", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}}],
 "exchanges": [{"name": "e2e.routes", "vhost": "/", "type": "direct", "durable": true, "auto_delete": false, "internal": false, "arguments": {}}],
 "bindings": [{"source": "e2e.routes", "vhost": "/", "destination": "e2e.keyed", "destination_type": "queue", "routing_key": "ok", "arguments": {}}]}
JSON
chmod 644 "$S/defs.json"
{ docker cp "$S/defs.json" $RMQ:/tmp/defs.json && docker exec $RMQ rabbitmqctl import_definitions /tmp/defs.json; } > "$S/defs.log" 2>&1 \
  || { echo "the definitions did not load:"; cat "$S/defs.log"; exit 1; }

# a) the round trip, and a bare relay of what came back
bridge loop VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.loop VEJAS_AMQP_SUBJECT=vx.e2e.out VEJAS_AMQP_DURABLE=e2e_loop
bridge back VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.loop VEJAS_AMQP_SUBJECT=vx.e2e.back
bridge relay VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.relay VEJAS_AMQP_SUBJECT=vx.e2e.back VEJAS_AMQP_DURABLE=e2e_relay
bridge relayed VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.relay VEJAS_AMQP_SUBJECT=vx.e2e.relayed
# a2) two sinks put two copies of one message on e2e.dup, two more one copy on
# e2e.twin in each vhost
bridge dup_a VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.dup VEJAS_AMQP_SUBJECT=vx.e2e.dup VEJAS_AMQP_DURABLE=e2e_dup_a
bridge dup_b VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.dup VEJAS_AMQP_SUBJECT=vx.e2e.dup VEJAS_AMQP_DURABLE=e2e_dup_b
bridge dedupe VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.dup VEJAS_AMQP_SUBJECT=vx.e2e.dup.back VEJAS_AMQP_DEDUPE_MESSAGE_ID=1
bridge twin_a VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.twin VEJAS_AMQP_SUBJECT=vx.e2e.twin VEJAS_AMQP_DURABLE=e2e_twin_a
bridge twin_b VEJAS_AMQP_MODE=sink VEJAS_AMQP_URL=$AURL/e2e_twin VEJAS_AMQP_QUEUE=e2e.twin VEJAS_AMQP_SUBJECT=vx.e2e.twin VEJAS_AMQP_DURABLE=e2e_twin_b
bridge twinsrc_a VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.twin VEJAS_AMQP_SUBJECT=vx.e2e.twin.a \
  VEJAS_AMQP_DEDUPE_MESSAGE_ID=1 VEJAS_AMQP_UNIT=connector:twin_a VEJAS_AMQP_COMPETING=1
bridge twinsrc_b VEJAS_AMQP_MODE=source VEJAS_AMQP_URL=$AURL/e2e_twin VEJAS_AMQP_QUEUE=e2e.twin VEJAS_AMQP_SUBJECT=vx.e2e.twin.b \
  VEJAS_AMQP_DEDUPE_MESSAGE_ID=1 VEJAS_AMQP_COMPETING=1
# b) c) d) a sink whose keys route, on an exchange
bridge keyed VEJAS_AMQP_MODE=sink VEJAS_AMQP_EXCHANGE=e2e.routes VEJAS_AMQP_KEY_ROUTES=1 VEJAS_AMQP_ROUTING_KEY=ok \
  VEJAS_AMQP_SUBJECT=vx.e2e.keyed VEJAS_AMQP_DURABLE=e2e_keyed
for b in loop back relay relayed dup_a dup_b dedupe twin_a twin_b twinsrc_a twinsrc_b keyed; do ready $b || fail=1; done

echo "── a) a round trip loses nothing, and carries what AMQP has a place for"
nats -s $URL pub vx.e2e.out '{"n":1}' -H "Nats-Msg-Id:VEJAS:e2e:1" -H "eventType:order.accepted" -H "Vejas-Time:1795774500123" > /dev/null 2>&1
nats -s $URL pub vx.e2e.out '{"n":2}' -H "Nats-Msg-Id:VEJAS:e2e:2" > /dev/null 2>&1
nats -s $URL pub vx.e2e.out '{"n":3}' -H "Nats-Msg-Id:VEJAS:e2e:3" -H "Vejas-Time:-5000" > /dev/null 2>&1
nats -s $URL pub vx.e2e.out '{"n":4}' -H "Nats-Msg-Id:VEJAS:e2e:4" -H "x-forwarded-for:10.0.0.1" -H "Vejas-Implicit:headers" > /dev/null 2>&1
if waitfor vx.e2e.back 4; then
  ok "the 4 messages came back, each with the id of the emit it was on the way out"
else
  ko "vx.e2e.back holds $(stored vx.e2e.back) of 4"
fi
get VEJAS vx.e2e.back > "$S/back.jsonl"
python3 - "$S/back.jsonl" <<'PY' && ok "headers and time came back, the source's own; no id, no time before 1970, no header http-in let in" || ko "back: $(cut -c1-400 "$S/back.jsonl")"
import json, sys
back = {json.loads(m["body"])["n"]: m["headers"] for m in map(json.loads, open(sys.argv[1]))}
assert sorted(back) == [1, 2, 3, 4], back
assert not any("Nats-Msg-Id" in h for h in back.values()), back
assert back[1].get("eventType") == "order.accepted", back[1]
assert back[1].get("Vejas-Time") == "1795774500000", back[1]
assert back[1].get("Vejas-Implicit") == "headers", back[1]
assert "Vejas-Time" not in back[3], back[3]
assert "x-forwarded-for" not in back[4], back[4]
PY
grep -q "the time of the messages on vx.e2e.out is not sent when it is before 1970" "$S/loop.log" \
  && ok "the sink said that a time before 1970 is not sent" || ko "no word of the time before 1970"
if waitfor vx.e2e.relayed 4; then
  get VEJAS vx.e2e.relayed > "$S/relayed.jsonl"
  python3 - "$S/relayed.jsonl" <<'PY' && ok "a bare relay from a source to a sink sends none of the headers the source let in" || ko "relayed: $(cut -c1-400 "$S/relayed.jsonl")"
import json, sys
relayed = [json.loads(line) for line in open(sys.argv[1])]
assert len(relayed) == 4, relayed
assert not any("eventType" in m["headers"] or "Vejas-Implicit" in m["headers"] for m in relayed), relayed
assert any(m["headers"].get("Vejas-Time") == "1795774500000" for m in relayed), relayed
PY
else
  ko "vx.e2e.relayed holds $(stored vx.e2e.relayed) of 4"
fi

echo "── a2) with VEJAS_AMQP_DEDUPE_MESSAGE_ID=1, one message per message_id within a unit"
nats -s $URL pub vx.e2e.dup '{"d":1}' -H "Nats-Msg-Id:dup-1" > /dev/null 2>&1
for _ in $(seq 1 150); do grep -q "duplicate so far" "$S/dedupe.log" && break; sleep 0.1; done
sleep 0.5
n=$(stored vx.e2e.dup.back)
if [ "$n" = 1 ] && grep -q "a copy of amqp:connector:vx.e2e.dup.back:e2e.dup:dup-1 is not stored: the stream holds that id already (1 duplicate so far)" "$S/dedupe.log" \
   && get VEJAS vx.e2e.dup.back | grep -q '"Nats-Msg-Id": "amqp:connector:vx.e2e.dup.back:e2e.dup:dup-1"'; then
  ok "two copies of message_id dup-1 are stored once, and the log counts the copy dropped"
else
  ko "vx.e2e.dup.back holds $n; dedupe log: $(grep -v '^$' "$S/dedupe.log" | tail -2)"
fi
nats -s $URL pub vx.e2e.twin '{"t":1}' -H "Nats-Msg-Id:tw-1" > /dev/null 2>&1
if waitfor vx.e2e.twin.a 1 && waitfor vx.e2e.twin.b 1; then
  ok "two units read copies of message_id tw-1 from same-named queues into two subjects: both stored"
else
  ko "vx.e2e.twin.a holds $(stored vx.e2e.twin.a), vx.e2e.twin.b $(stored vx.e2e.twin.b)"
fi
kill "${PID[twinsrc_b]}"; wait "${PID[twinsrc_b]}" 2>/dev/null; unset 'PID[twinsrc_b]'
bridge twinsrc_one VEJAS_AMQP_MODE=source VEJAS_AMQP_URL=$AURL/e2e_twin VEJAS_AMQP_QUEUE=e2e.twin VEJAS_AMQP_SUBJECT=vx.e2e.twin.b \
  VEJAS_AMQP_DEDUPE_MESSAGE_ID=1 VEJAS_AMQP_UNIT=connector:twin_a VEJAS_AMQP_COMPETING=1
ready twinsrc_one || fail=1
nats -s $URL pub vx.e2e.twin '{"t":2}' -H "Nats-Msg-Id:tw-2" > /dev/null 2>&1
for _ in $(seq 1 150); do grep -q "duplicate so far" "$S/twinsrc_a.log" "$S/twinsrc_one.log" && break; sleep 0.1; done
sleep 0.5
total=$(( $(stored vx.e2e.twin.a) + $(stored vx.e2e.twin.b) ))
[ "$total" = 3 ] && ok "with one unit, the second copy of tw-2 is dropped: the unit keeps them apart" \
  || ko "the twin subjects hold $total messages, not 3"

echo "── b) keys that route need an exchange, and a key no queue takes is a dead letter"
timeout 20 env NATS_URL=$URL VEJAS_AMQP_URL=$AURL VEJAS_AMQP_MODE=sink VEJAS_AMQP_KEY_ROUTES=1 \
  VEJAS_AMQP_SUBJECT=vx.e2e.never VEJAS_AMQP_DURABLE=e2e_never "$BIN" > "$S/no-exchange.log" 2>&1
code=$?
[ $code = 2 ] && grep -q "VEJAS_AMQP_KEY_ROUTES=1 needs VEJAS_AMQP_EXCHANGE" "$S/no-exchange.log" \
  && ok "VEJAS_AMQP_KEY_ROUTES=1 without VEJAS_AMQP_EXCHANGE does not start (exit 2)" || ko "exit $code: $(cat "$S/no-exchange.log")"
timeout 20 env NATS_URL=$URL VEJAS_AMQP_URL=$AURL VEJAS_AMQP_MODE=sink VEJAS_AMQP_EXCHANGE=e2e.nowhere \
  VEJAS_AMQP_SUBJECT=vx.e2e.never VEJAS_AMQP_DURABLE=e2e_never "$BIN" > "$S/missing-exchange.log" 2>&1
code=$?
[ $code = 1 ] && grep -q 'the exchange "e2e.nowhere" (VEJAS_AMQP_EXCHANGE) is not one the broker has' "$S/missing-exchange.log" \
  && ok "a sink on an exchange the broker lacks does not start (exit 1)" || ko "exit $code: $(cat "$S/missing-exchange.log")"
nats -s $URL pub vx.e2e.keyed '{"k":"nobody"}' -H "Vejas-Key:nobody" > /dev/null 2>&1
LONG=$(python3 -c 'print("k" * 300)')
nats -s $URL pub vx.e2e.keyed '{"k":"long"}' -H "Vejas-Key:$LONG" > /dev/null 2>&1
nats -s $URL pub vx.e2e.keyed '{"k":"ok"}' -H "Vejas-Key:ok" > /dev/null 2>&1
for _ in $(seq 1 150); do [ "$(get VEJAS_DLQ 'vxdlq.>' | wc -l)" -ge 2 ] && break; sleep 0.2; done
get VEJAS_DLQ 'vxdlq.>' > "$S/letters.jsonl"
python3 - "$S/letters.jsonl" <<'PY' && ok "a key no queue takes went 5 times, then is a dead letter of connector:e2e_keyed, with the broker's reason" || ko "letters: $(cut -c1-600 "$S/letters.jsonl")"
import json, sys
letters = {d["payload"]: d for d in (json.loads(json.loads(line)["body"]) for line in open(sys.argv[1]))}
nobody = letters['{"k":"nobody"}']
assert nobody["unit"] == "connector:e2e_keyed", nobody
assert "312 NO_ROUTE" in nobody["last_error"] and nobody["attempts"] == 5, nobody
assert nobody["original_subject"] == "vx.e2e.keyed" and nobody["consumer"] == "e2e_keyed", nobody
PY
grep -q "returned so far" "$S/keyed.log" && ok "the log counts the messages the broker returned" || ko "no count of returned messages"

echo "── c) a key past 255 bytes is a dead letter at once, and the bridge lives on"
python3 - "$S/letters.jsonl" <<'PY' && ok "the 300-byte key is a dead letter on its first delivery, with the reason" || ko "letters: $(cut -c1-600 "$S/letters.jsonl")"
import json, sys
letters = {d["payload"]: d for d in (json.loads(json.loads(line)["body"]) for line in open(sys.argv[1]))}
long = letters['{"k":"long"}']
assert long["attempts"] == 1 and "the routing key is 300 bytes" in long["last_error"], long
PY
alive keyed && ok "the keyed sink is alive" || ko "the keyed sink died: $(tail -3 "$S/keyed.log")"

echo "── d) an ordinary message after it is delivered"
q=""; for _ in $(seq 1 20); do q=$(queued e2e.keyed); [ "${q:-0}" -ge 1 ] && break; sleep 0.5; done
[ "${q:-0}" = 1 ] && ok "the message keyed ok is on e2e.keyed" || ko "e2e.keyed holds ${q:-nothing}"

echo "── e) the broker closes every connection, and the bridges open theirs again"
docker exec $RMQ rabbitmqctl close_all_connections "e2e: closed by the broker" > "$S/close.log" 2>&1 \
  || ko "rabbitmqctl close_all_connections failed: $(cat "$S/close.log")"
sleep 1
nats -s $URL pub vx.e2e.out '{"n":5}' -H "Nats-Msg-Id:VEJAS:e2e:5" > /dev/null 2>&1
if waitfor vx.e2e.back 5 300; then ok "a message sent after it made the round trip"; else ko "vx.e2e.back holds $(stored vx.e2e.back) of 5"; fi
grep -q "opening the connection again" "$S/loop.log" && grep -q "opening the connection again" "$S/back.log" \
  && ok "the sink and the source said they open their connection again" || ko "no word of opening the connection again"
dead=""; for b in "${!PID[@]}"; do alive "$b" || dead="$dead $b"; done
[ -z "$dead" ] && ok "every bridge lives on" || ko "these bridges died:$dead"

if [ $fail = 0 ]; then
  echo "amqp-carries: all checks pass"
else
  for f in "$S"/*.log; do echo "── $(basename "$f")"; grep -v '^$' "$f" | tail -6 | cut -c1-240; done
  exit 1
fi
