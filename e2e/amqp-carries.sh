#!/bin/bash
# The AMQP bridge carries what it can, and loses nothing in silence (ADR-0026,
# ADR-0042, ADR-0043), against a real RabbitMQ and without the runtime: emits
# are emulated with `nats pub` and the headers the runtime would set on them.
#  a) a round trip, bus → queue → bus, stores every message, though each comes
#     back with the id of the emit it was as its message_id: the source draws an
#     id of its own for each. What a message carries goes and comes back, but
#     not a time before 1970, nor the headers http-in let in; and a bare relay
#     from a source to a sink sends none of the headers the source let in;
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
#  f) a sink publishes every message mandatory: a routing key that names no
#     queue on the default exchange, or that no queue is bound to on
#     amq.topic, is a dead letter with 312 NO_ROUTE after 5 deliveries;
#  g) a message the broker refuses (a full queue that rejects new ones) is
#     counted in the sink's log.
# Sources on a second bus that takes 64 KiB at most, fed by sinks on the first:
#  h) a message that does not fit with its headers goes without them, and the
#     log says it once;
#  i) a message the bus can never store, over the server's limit or over a
#     stream's own, goes to the queue's dead-letter exchange without a
#     requeue and is a dead letter without its body; the next one is stored;
#  j) a full stream: the message stays in hand, is tried again after a pause
#     that doubles, and is stored once the stream has room.
# And what a source reads:
#  q) 200 messages while the stream refuses for a while: all of them, in order,
#     none twice;
#  r) a binary correlation_id among eight messages: all eight, and what is
#     behind it is read at its place;
#  s) a quorum queue and a queue with a TTL, as their owner made them;
#  t) a queue that is not there stops the start, and is not made.
#   e2e/amqp-carries.sh    (needs docker, nats-server and the nats CLI;
#                           AMQP_BIN names the binary)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${AMQP_BIN:-connectors/amqp/target/release/vejas-amqp}"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path connectors/amqp/Cargo.toml" >&2; exit 1; }
RMQ=rmq-carries-$$; AURL="" # the broker, once docker says the port it picked
URL=""; SURL="" # the two buses, once their servers say their ports
S=$(mktemp -d); NP=""; NS=""; PIDS=""
declare -A PID
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
cleanup(){ # the bridges first, so that they stop on a live bus and free their leases
  for p in $PIDS; do kill "$p" 2>/dev/null; done
  for p in $PIDS; do wait "$p" 2>/dev/null; done
  [ -n "$NP" ] && { kill "$NP" 2>/dev/null; wait "$NP" 2>/dev/null; }
  [ -n "$NS" ] && { kill "$NS" 2>/dev/null; wait "$NS" 2>/dev/null; }
  docker rm -f -v $RMQ > /dev/null 2>&1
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
port_of(){ # log, pid: the client port a nats-server of the test's own listens on
  local port
  for _ in $(seq 1 100); do
    kill -0 "$2" 2>/dev/null || return 1
    port=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$1" | grep -o '[0-9]*$')
    [ -n "$port" ] && { echo "$port"; return 0; }
    sleep 0.1
  done
  return 1
}
stored(){ # how many messages the stream holds on a subject (ON: the bus, IN: the stream)
  nats -s "${ON:-$URL}" stream subjects "${IN:-VEJAS}" --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin).get(sys.argv[1], 0))' "$1"
}
waitfor(){ # subject, count, [tenths of a second]
  for _ in $(seq 1 "${3:-150}"); do [ "$(stored "$1")" -ge "$2" ] 2>/dev/null && return 0; sleep 0.1; done; return 1
}
queued(){ # queue: how many messages RabbitMQ holds on it
  docker exec $RMQ rabbitmqctl list_queues -q name messages 2>/dev/null | awk -v q="$1" '$1 == q {print $2}'
}
waitqueued(){ # queue, count: at least that many are queued within 20 s
  for _ in $(seq 1 100); do [ "$(queued "$1")" -ge "$2" ] 2>/dev/null && return 0; sleep 0.2; done; return 1
}
publish(){ # queue, then a Python list of (body, properties): publish them
  python3 - "$RPORT" "$1" "$2" <<'PY'
import socket, struct, sys
port, queue, messages = int(sys.argv[1]), sys.argv[2], eval(sys.argv[3])
short = lambda b: bytes([len(b)]) + b
sock = socket.create_connection(("127.0.0.1", port), timeout=20)
read = sock.makefile("rb")
def send(kind, channel, payload):
    sock.sendall(struct.pack(">BHI", kind, channel, len(payload)) + payload + b"\xce")
def method(channel, cls, mid, args=b""):
    send(1, channel, struct.pack(">HH", cls, mid) + args)
def expect(cls, mid):
    kind, _, size = struct.unpack(">BHI", read.read(7))
    got = struct.unpack(">HH", read.read(size + 1)[:4])
    assert (kind, got) == (1, (cls, mid)), (kind, got)
sock.sendall(b"AMQP\0\0\x09\1")
expect(10, 10)
method(0, 10, 11, struct.pack(">I", 0) + short(b"PLAIN") + struct.pack(">I", 12) + b"\0guest\0guest" + short(b"en_US"))
expect(10, 30)
method(0, 10, 31, struct.pack(">HIH", 1, 131072, 0))
method(0, 10, 40, short(b"/") + short(b"") + b"\0")
expect(10, 41)
method(1, 20, 10, short(b""))
expect(20, 11)
method(1, 85, 10, b"\0")
expect(85, 11)
# the properties of this script, by their bit, in the order of the frame
bits = {"correlation_id": 10, "message_id": 7, "timestamp": 6, "type": 5}
for body, properties in messages:
    body = body.encode()
    flags, values = 1 << 12, b"\2"
    for name, bit in bits.items():
        if name in properties:
            flags |= 1 << bit
            value = properties[name]
            values += struct.pack(">Q", value) if name == "timestamp" else short(value)
    method(1, 60, 40, b"\0\0" + short(b"") + short(queue.encode()) + b"\0")
    send(2, 1, struct.pack(">HHQH", 60, 0, len(body), flags) + values)
    send(3, 1, body)
    expect(60, 80)
method(0, 10, 50, struct.pack(">H", 200) + short(b"") + struct.pack(">HH", 0, 0))
expect(10, 51)
PY
}
get(){ # stream, subject filter: each message as {subject, headers, body}, one per line (ON: the bus)
  python3 - "${ON:-$URL}" "$1" "$2" <<'PY'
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

docker rm -f -v $RMQ > /dev/null 2>&1
docker run -d --rm --name $RMQ -p 127.0.0.1::5672 rabbitmq:3-alpine > /dev/null || { echo "docker run failed"; exit 1; }
# a host port docker picks free, as the servers below do theirs
RPORT=$(docker port $RMQ 5672/tcp | grep -o '127\.0\.0\.1:[0-9]*' | head -1 | cut -d: -f2)
[ -n "$RPORT" ] || { echo "rabbitmq has no host port: $(docker port $RMQ 2>&1)"; exit 1; }
AURL=amqp://guest:guest@127.0.0.1:$RPORT
# servers of the test's own, on ports the system picks and their logs name:
# the test never talks to another one
nats-server -js -sd "$S/n" -a 127.0.0.1 -p -1 > "$S/nats.log" 2>&1 & NP=$!
NPORT=$(port_of "$S/nats.log" "$NP") || { echo "nats-server never said its port: $(tail -3 "$S/nats.log")"; exit 1; }
URL=nats://127.0.0.1:$NPORT
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
nats -s $URL stream add VEJAS --subjects 'vx.>' --defaults > /dev/null || { echo "no VEJAS stream"; exit 1; }
# the second bus: 64 KiB at most, a stream with a size limit of its own, and
# one that holds a single message and refuses the next
cat > "$S/small.conf" <<CONF
host: 127.0.0.1
port: -1
max_payload: 65536
jetstream { store_dir: "$S/ns" }
CONF
nats-server -c "$S/small.conf" > "$S/nats-small.log" 2>&1 & NS=$!
SPORT=$(port_of "$S/nats-small.log" "$NS") || { echo "the second nats-server never said its port: $(tail -3 "$S/nats-small.log")"; exit 1; }
SURL=nats://127.0.0.1:$SPORT
for _ in $(seq 1 50); do nats -s $SURL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
{ nats -s $SURL stream add VEJAS --subjects 'vx.>' --defaults \
  && nats -s $SURL stream add SMALL --subjects 'vs.>' --max-msg-size 2048 --defaults \
  && nats -s $SURL stream add FULL --subjects 'vf.>' --max-msgs 1 --discard new --defaults; } > "$S/streams.log" 2>&1 \
  || { echo "the second bus has no streams:"; tail -3 "$S/streams.log"; exit 1; }
# the broker's own log line is the clean readiness signal: never exec into a
# booting RabbitMQ (e2e/admission/brokers/rabbitmq.sh)
up=""
for _ in $(seq 1 120); do docker logs $RMQ 2>&1 | matches "started TCP listener" && { up=1; break; }; sleep 1; done
[ -n "$up" ] || { echo "rabbitmq never came up"; exit 1; }
sleep 1
# the queues, a second vhost with a queue of the same name, and an exchange
# whose one binding takes the key "ok"; a queue that holds one message and
# refuses the next; and a dead-letter exchange, set by a policy, for two of
# the queues the sources on the second bus read
cat > "$S/defs.json" <<'JSON'
{"vhosts": [{"name": "e2e_twin"}],
 "permissions": [{"user": "guest", "vhost": "e2e_twin", "configure": ".*", "write": ".*", "read": ".*"}],
 "queues": [
  {"name": "e2e.loop", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.relay", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.dup", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.twin", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.twin", "vhost": "e2e_twin", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.keyed", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.capped", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {"x-max-length": 1, "x-overflow": "reject-publish"}},
  {"name": "e2e.give", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.big", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.small", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.full", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.dead", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.keep", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.tls", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.ten", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.one", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.two", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.order", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.binary", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {}},
  {"name": "e2e.quorum", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {"x-queue-type": "quorum"}},
  {"name": "e2e.ttl", "vhost": "/", "durable": true, "auto_delete": false, "arguments": {"x-message-ttl": 3600000}}],
 "exchanges": [
  {"name": "e2e.routes", "vhost": "/", "type": "direct", "durable": true, "auto_delete": false, "internal": false, "arguments": {}},
  {"name": "e2e.dlx", "vhost": "/", "type": "fanout", "durable": true, "auto_delete": false, "internal": false, "arguments": {}}],
 "bindings": [
  {"source": "e2e.routes", "vhost": "/", "destination": "e2e.keyed", "destination_type": "queue", "routing_key": "ok", "arguments": {}},
  {"source": "e2e.dlx", "vhost": "/", "destination": "e2e.dead", "destination_type": "queue", "routing_key": "", "arguments": {}}],
 "policies": [{"vhost": "/", "name": "e2e-dlx", "pattern": "^e2e\\.(big|small)$", "apply-to": "queues",
               "definition": {"dead-letter-exchange": "e2e.dlx"}, "priority": 0}]}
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
  ok "the 4 messages came back, each with the message_id of the emit it was on the way out"
else
  ko "vx.e2e.back holds $(stored vx.e2e.back) of 4"
fi
get VEJAS vx.e2e.back > "$S/back.jsonl"
python3 - "$S/back.jsonl" <<'PY' && ok "headers and time came back, and an id that the source drew for each; no time before 1970, no header http-in let in" || ko "back: $(cut -c1-400 "$S/back.jsonl")"
import json, re, sys
back = {json.loads(m["body"])["n"]: m["headers"] for m in map(json.loads, open(sys.argv[1]))}
assert sorted(back) == [1, 2, 3, 4], back
ids = [h.get("Nats-Msg-Id", "") for h in back.values()]
assert len(set(ids)) == 4 and all(re.fullmatch(r"amqp:connector:vx\.e2e\.back:e2e\.loop:\d+-\d+", i) for i in ids), back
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
   && get VEJAS vx.e2e.dup.back | matches '"Nats-Msg-Id": "amqp:connector:vx.e2e.dup.back:e2e.dup:dup-1"'; then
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
# 5 deliveries are 1, 5, 15 and 30 s apart
for _ in $(seq 1 400); do [ "$(get VEJAS_DLQ 'vxdlq.>' | wc -l)" -ge 2 ] && break; sleep 0.2; done
get VEJAS_DLQ 'vxdlq.>' > "$S/letters.jsonl"
python3 - "$S/letters.jsonl" <<'PY' && ok "a key no queue takes went 5 times, then is a dead letter of connector:e2e_keyed, with the broker's reason" || ko "letters: $(cut -c1-600 "$S/letters.jsonl")"
import json, sys
letters = {d["payload"]: d for d in (json.loads(json.loads(line)["body"]) for line in open(sys.argv[1]))}
nobody = letters['{"k":"nobody"}']
assert nobody["unit"] == "connector:e2e_keyed", nobody
assert "312 NO_ROUTE" in nobody["last_error"] and nobody["attempts"] == 5, nobody
assert nobody["original_subject"] == "vx.e2e.keyed" and nobody["consumer"] == "e2e_keyed", nobody
PY
grep -q "the broker returned it: 312 NO_ROUTE -> nak, again in" "$S/keyed.log" \
  && ok "the log says why a returned message goes again" || ko "no word of the returned message"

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

# f) to j): sinks on the first bus; sources on the second, each fed by a sink
bridge nobody VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.missing VEJAS_AMQP_SUBJECT=vx.e2e.nobody VEJAS_AMQP_DURABLE=e2e_nobody
bridge topic VEJAS_AMQP_MODE=sink VEJAS_AMQP_EXCHANGE=amq.topic VEJAS_AMQP_ROUTING_KEY=no.binding.here \
  VEJAS_AMQP_SUBJECT=vx.e2e.topic VEJAS_AMQP_DURABLE=e2e_topic
bridge capped VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.capped VEJAS_AMQP_SUBJECT=vx.e2e.capped VEJAS_AMQP_DURABLE=e2e_capped
for q in give big small full; do
  bridge feed_$q VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.$q VEJAS_AMQP_SUBJECT=vx.e2e.feed.$q VEJAS_AMQP_DURABLE=e2e_feed_$q
done
bridge give NATS_URL=$SURL VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.give VEJAS_AMQP_SUBJECT=vx.e2e.give
bridge big NATS_URL=$SURL VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.big VEJAS_AMQP_SUBJECT=vx.e2e.big
bridge small NATS_URL=$SURL VEJAS_SUBJECT_ROOT=vs VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.small VEJAS_AMQP_SUBJECT=vs.e2e.small
bridge full NATS_URL=$SURL VEJAS_SUBJECT_ROOT=vf VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.full VEJAS_AMQP_SUBJECT=vf.e2e.full
for b in nobody topic capped feed_give feed_big feed_small feed_full give big small full; do ready $b || fail=1; done
# f) first: its five deliveries take a few seconds, checked after j)
nats -s $URL pub vx.e2e.nobody '{"f":"default exchange"}' > /dev/null 2>&1
nats -s $URL pub vx.e2e.topic '{"f":"amq.topic"}' > /dev/null 2>&1

echo "── g) a message the broker refuses goes again"
nats -s $URL pub vx.e2e.capped '{"g":1}' > /dev/null 2>&1
nats -s $URL pub vx.e2e.capped '{"g":2}' > /dev/null 2>&1
refused="the broker refused it (basic.nack) -> nak, again in"
for _ in $(seq 1 100); do grep -qF -- "$refused" "$S/capped.log" && break; sleep 0.1; done
grep -qF -- "$refused" "$S/capped.log" && [ "$(queued e2e.capped)" = 1 ] \
  && ok "a full queue that rejects new messages refused the second, and the log says it goes again" \
  || ko "e2e.capped holds $(queued e2e.capped); capped: $(grep -v '^$' "$S/capped.log" | tail -2)"

echo "── h) on a bus that takes 64 KiB, a message's headers give way to its body"
BODY=$(python3 -c 'print("x" * 65490, end="")')
nats -s $URL pub vx.e2e.feed.give "$BODY" -H "eventType:order.accepted" > /dev/null 2>&1
nats -s $URL pub vx.e2e.feed.give "$BODY" -H "eventType:order.shipped" > /dev/null 2>&1
if ON=$SURL waitfor vx.e2e.give 2; then
  ON=$SURL get VEJAS vx.e2e.give > "$S/give.jsonl"
  python3 - "$S/give.jsonl" <<'PY' && ok "both stored, their body whole, without the headers or the marker" || ko "give: $(cut -c1-300 "$S/give.jsonl")"
import json, sys
got = [(len(m["body"]), m["headers"]) for m in map(json.loads, open(sys.argv[1]))]
assert got == [(65490, {})] * 2, got
PY
else
  ko "vx.e2e.give holds $(ON=$SURL stored vx.e2e.give) of 2; give: $(grep -v '^$' "$S/give.log" | tail -2)"
fi
n=$(grep -c "a message from e2e.give did not fit on the bus with its headers: its body went without them" "$S/give.log")
[ "$n" = 1 ] && ok "the log said it once" || ko "the log said it $n times"

echo "── i) a message the bus can never store goes to the dead-letter exchange, and is a letter without its body"
BODY=$(python3 -c 'print("b" * 70000, end="")')
nats -s $URL pub vx.e2e.feed.big "$BODY" -H "Nats-Msg-Id:big-1" > /dev/null 2>&1
BODY=$(python3 -c 'print("s" * 3000, end="")')
nats -s $URL pub vx.e2e.feed.small "$BODY" -H "Nats-Msg-Id:small-1" > /dev/null 2>&1
for _ in $(seq 1 150); do [ "$(queued e2e.dead)" = 2 ] && break; sleep 0.1; done
[ "$(queued e2e.dead)" = 2 ] && [ "$(queued e2e.big)" = 0 ] && [ "$(queued e2e.small)" = 0 ] \
  && ok "over the server's limit and over a stream's own: both on the dead-letter exchange's queue, none requeued" \
  || ko "e2e.dead holds $(queued e2e.dead), e2e.big $(queued e2e.big), e2e.small $(queued e2e.small)"
# each source's letters are under its own root
{ ON=$SURL get VEJAS_DLQ 'vxdlq.>'; ON=$SURL get VEJAS_DLQ 'vsdlq.>'; } > "$S/unkept.jsonl"
python3 - "$S/unkept.jsonl" <<'PY' && ok "each is a dead letter of its source, with its queue, message_id, size and reason, and no body" || ko "letters: $(cut -c1-600 "$S/unkept.jsonl")"
import json, sys
letters = {d["unit"]: d for d in (json.loads(json.loads(line)["body"]) for line in open(sys.argv[1]))}
big, small = letters["connector:vx.e2e.big"], letters["connector:vs.e2e.small"]
for d, subject, queue, mid, size in [(big, "vx.e2e.big", "e2e.big", "big-1", 70000), (small, "vs.e2e.small", "e2e.small", "small-1", 3000)]:
    assert d["payload"] == "" and d["cut"] is True and d["size"] == size, d
    assert d["from"] == {"queue": queue, "message_id": mid} and d["original_subject"] == subject, d
assert big["last_error"] == "it is 70000 bytes, and the bus takes 65536 at most", big
assert "maximum" in small["last_error"], small
PY
grep -qF "a message from e2e.big (70000 bytes, message_id \"big-1\") can never be stored on the bus: it is 70000 bytes, and the bus takes 65536 at most; it went back to the broker without a requeue, to the queue's dead-letter exchange if it has one, and is a dead letter of connector:vx.e2e.big without its body (1 dead letter so far)" "$S/big.log" \
  && [ "$(cat "$S/big.log" "$S/small.log" | grep -c 'can never be stored')" = 2 ] \
  && ok "the log says each once, and counts them" || ko "big: $(grep -v '^$' "$S/big.log" | tail -2 | cut -c1-300)"
nats -s $URL pub vx.e2e.feed.big '{"after":"big"}' > /dev/null 2>&1
nats -s $URL pub vx.e2e.feed.small '{"after":"small"}' > /dev/null 2>&1
if ON=$SURL waitfor vx.e2e.big 1 && ON=$SURL IN=SMALL waitfor vs.e2e.small 1; then
  ok "the next message on each queue is stored"
else
  ko "vx.e2e.big holds $(ON=$SURL stored vx.e2e.big), vs.e2e.small $(ON=$SURL IN=SMALL stored vs.e2e.small)"
fi

echo "── j) a full stream: the message stays in hand, is tried again after a pause that doubles, then is stored"
nats -s $SURL pub vf.e2e.full 'already here' > /dev/null 2>&1
nats -s $URL pub vx.e2e.feed.full '{"j":1}' > /dev/null 2>&1
sleep 4
pauses=$(grep -o "the bus did not take it (maximum messages exceeded.*it stays in hand, nothing behind it goes before it, and it is tried again in [0-9.]*s" "$S/full.log" \
  | grep -o "[0-9.]*s$" | tr '\n' ' ')
case "$pauses" in
  "0.5s 1.0s 2.0s " | "0.5s 1.0s 2.0s 4.0s ") ok "refused and tried again after pauses of $pauses" ;;
  *) ko "the pauses were: ${pauses:-none}; full: $(grep -v '^$' "$S/full.log" | tail -2)" ;;
esac
[ "$(queued e2e.full)" = 1 ] && ok "the message is still RabbitMQ's, not acked" || ko "e2e.full holds $(queued e2e.full)"
nats -s $SURL stream purge FULL -f > /dev/null 2>&1
if ON=$SURL IN=FULL waitfor vf.e2e.full 1 200 && ON=$SURL get FULL vf.e2e.full | matches '"body": "{\\"j\\":1}"'; then
  ok "once the stream had room, the message is stored"
else
  ko "FULL holds $(ON=$SURL IN=FULL stored vf.e2e.full); full: $(grep -v '^$' "$S/full.log" | tail -2)"
fi

echo "── f) every message goes mandatory: a routing key no queue takes is a dead letter with 312 NO_ROUTE"
# 5 deliveries are 1, 5, 15 and 30 s apart
for _ in $(seq 1 400); do
  get VEJAS_DLQ 'vxdlq.>' > "$S/letters.jsonl"
  grep -q 'default exchange' "$S/letters.jsonl" && grep -q 'amq.topic' "$S/letters.jsonl" && break
  sleep 0.2
done
python3 - "$S/letters.jsonl" <<'PY' && ok "on the default exchange and on amq.topic, without VEJAS_AMQP_KEY_ROUTES: 5 deliveries, then a dead letter with the broker's reason" || ko "letters: $(cut -c1-600 "$S/letters.jsonl")"
import json, sys
letters = {d["payload"]: d for d in (json.loads(json.loads(line)["body"]) for line in open(sys.argv[1]))}
for payload, unit in [('{"f":"default exchange"}', "connector:e2e_nobody"), ('{"f":"amq.topic"}', "connector:e2e_topic")]:
    d = letters[payload]
    assert d["unit"] == unit and d["attempts"] == 5 and "312 NO_ROUTE" in d["last_error"], d
PY

echo "── k) the headers CC and BCC are routing keys for RabbitMQ: not sent, and said once"
bridge keep VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.keep VEJAS_AMQP_SUBJECT=vx.e2e.keep VEJAS_AMQP_DURABLE=e2e_keep
ready keep || fail=1
nats -s $URL pub vx.e2e.keep '{"c":1}' -H "CC:e2e.dead" -H "BCC:e2e.dead" > /dev/null 2>&1
nats -s $URL pub vx.e2e.keep '{"c":2}' -H "CC:e2e.dead" > /dev/null 2>&1
dead_before=$(queued e2e.dead)
if waitqueued e2e.keep 2 && [ "$(queued e2e.dead)" = "$dead_before" ] \
   && [ "$(grep -c 'the headers CC and BCC of the messages on vx.e2e.keep are not sent' "$S/keep.log")" = 1 ]; then
  ok "both messages are queued where their routing key says, and nowhere else"
else
  ko "e2e.keep holds $(queued e2e.keep), e2e.dead $(queued e2e.dead) (was $dead_before); keep: $(tail -3 "$S/keep.log")"
fi

echo "── l) amqps:// with a host name: each of its addresses is tried, and the certificate is the name's"
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$S/ca.key" -out "$S/ca.pem" -days 2 -subj "/CN=e2e CA" > /dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -keyout "$S/tls.key" -out "$S/tls.csr" -subj "/CN=localhost" > /dev/null 2>&1
printf 'subjectAltName=DNS:localhost\nbasicConstraints=CA:FALSE\n' > "$S/tls.ext"
openssl x509 -req -in "$S/tls.csr" -CA "$S/ca.pem" -CAkey "$S/ca.key" -CAcreateserial -days 2 -extfile "$S/tls.ext" -out "$S/tls.pem" > /dev/null 2>&1
# TLS in front of the broker's plain port
python3 - "$S/tls.pem" "$S/tls.key" "$RPORT" > "$S/tls.port" 2> "$S/tls-proxy.log" <<'PY' & PIDS="$PIDS $!"
import select, socket, ssl, sys, threading
crt, key, broker = sys.argv[1], sys.argv[2], int(sys.argv[3])
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(crt, key)
listener = socket.create_server(("127.0.0.1", 0))
print(listener.getsockname()[1], flush=True)

# one thread for a connection: a TLS socket is not read and written by two
def serve(raw):
    try:
        client = context.wrap_socket(raw, server_side=True)
        there = socket.create_connection(("127.0.0.1", broker))
        while True:
            ready = [client] if client.pending() else select.select([client, there], [], [])[0]
            for source in ready:
                data = source.recv(65536)
                if not data:
                    return there.close(), client.close()
                (there if source is client else client).sendall(data)
    except OSError:
        pass

while True:
    threading.Thread(target=serve, args=(listener.accept()[0],), daemon=True).start()
PY
for _ in $(seq 1 100); do [ -s "$S/tls.port" ] && break; sleep 0.1; done
bridge tls VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.tls VEJAS_AMQP_SUBJECT=vx.e2e.tls VEJAS_AMQP_DURABLE=e2e_tls \
  VEJAS_AMQP_URL="amqps://guest:guest@localhost:$(cat "$S/tls.port")" VEJAS_AMQP_TLS_CA="$S/ca.pem"
ready tls || fail=1
nats -s $URL pub vx.e2e.tls '{"tls":1}' > /dev/null 2>&1
waitqueued e2e.tls 1 && ok "a message went over amqps://localhost" || ko "e2e.tls holds $(queued e2e.tls); tls: $(tail -3 "$S/tls.log")"

echo "── m) a body over the broker's limit among nine others: one dead letter, the others delivered"
# read by a channel as it opens
docker exec $RMQ rabbitmqctl eval 'application:set_env(rabbit, max_message_size, 2000).' > /dev/null 2>&1
big=$(head -c 3000 /dev/zero | tr '\0' x)
# the sink ran before: it reads what was published since, where a sink that is
# new on the bus reads what comes from its start on
nats -s $URL consumer add VEJAS e2e_ten --filter vx.e2e.ten --pull --deliver all --ack explicit --defaults > /dev/null || ko "no durable e2e_ten"
for n in 1 2 3 4 5 6 7 8 9 10; do
  if [ "$n" = 5 ]; then body="{\"big\":\"$big\"}"; else body="{\"ten\":$n}"; fi
  nats -s $URL pub vx.e2e.ten "$body" -H "Nats-Msg-Id:ten-$n" > /dev/null 2>&1
done
bridge ten VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.ten VEJAS_AMQP_SUBJECT=vx.e2e.ten VEJAS_AMQP_DURABLE=e2e_ten
ready ten || fail=1
for _ in $(seq 1 400); do
  get VEJAS_DLQ 'vxdlq.>' | matches 'connector:e2e_ten' && break
  sleep 0.2
done
get VEJAS_DLQ 'vxdlq.>' > "$S/letters.jsonl"
python3 - "$S/letters.jsonl" <<'PY' && ok "the big one is a dead letter after 5 deliveries, with the broker's words, and no other is" || ko "letters: $(grep e2e_ten "$S/letters.jsonl" | cut -c1-400); ten: $(tail -4 "$S/ten.log" | cut -c1-240)"
import json, sys
letters = [json.loads(json.loads(line)["body"]) for line in open(sys.argv[1])]
ten = [d for d in letters if d["unit"] == "connector:e2e_ten"]
assert len(ten) == 1 and ten[0]["attempts"] == 5 and '"big"' in ten[0]["payload"], ten
assert "406 PRECONDITION_FAILED" in ten[0]["last_error"], ten
PY
# each of the nine at least once: one published before the big one, and not
# confirmed when the broker closed the channel, goes again with the same id
bridge tenback VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.ten VEJAS_AMQP_SUBJECT=vx.e2e.tenback VEJAS_AMQP_COMPETING=1
ready tenback || fail=1
waitfor vx.e2e.tenback 9 200; sleep 1
get VEJAS vx.e2e.tenback > "$S/tenback.jsonl"
python3 - "$S/tenback.jsonl" <<'PY' && ok "each of the nine others is delivered at least once, in order" || ko "e2e.ten gave: $(cut -c1-80 "$S/tenback.jsonl")"
import json, sys
# in the order each one came first
bodies = list(dict.fromkeys(json.loads(line)["body"] for line in open(sys.argv[1])))
assert bodies == ['{"ten":%d}' % n for n in range(1, 11) if n != 5], bodies
PY
docker exec $RMQ rabbitmqctl eval 'application:set_env(rabbit, max_message_size, 134217728).' > /dev/null 2>&1

echo "── n) a broker that blocks its publishers: said, waited for, and a stop does not wait for it"
alarm(){ docker exec $RMQ rabbitmqctl set_vm_memory_high_watermark "$1" > /dev/null 2>&1; }
# how often the sink said it, without the lines that say it is over
blocked(){ grep -c '^\[connector:e2e_keep\] the broker is blocked: ' "$S/keep.log"; }
alarm 0.00001; sleep 2
nats -s $URL pub vx.e2e.keep '{"c":3}' > /dev/null 2>&1
for _ in $(seq 1 100); do [ "$(blocked)" = 1 ] && break; sleep 0.1; done
sleep 3
alarm 0.4
waitqueued e2e.keep 3 && [ "$(blocked)" = 1 ] \
  && ! grep -q 'opening the connection again' "$S/keep.log" \
  && ok "the message sent meanwhile arrived once the alarm was over, on the same connection" \
  || ko "e2e.keep holds $(queued e2e.keep); keep: $(tail -4 "$S/keep.log")"
alarm 0.00001; sleep 2
nats -s $URL pub vx.e2e.keep '{"c":4}' > /dev/null 2>&1
for _ in $(seq 1 100); do [ "$(blocked)" = 2 ] && break; sleep 0.1; done
began=$(date +%s%N)
kill -TERM "${PID[keep]}"
wait "${PID[keep]}" 2>/dev/null
took=$(( ($(date +%s%N) - began) / 1000000 ))
[ "$took" -le 5500 ] && grep -q "stopped cleanly" "$S/keep.log" \
  && ok "a stop under the alarm ended in $took ms" || ko "the stop took $took ms; keep: $(tail -3 "$S/keep.log")"
alarm 0.4
bridge keep VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.keep VEJAS_AMQP_SUBJECT=vx.e2e.keep VEJAS_AMQP_DURABLE=e2e_keep
ready keep || fail=1
waitqueued e2e.keep 4 && ok "the message of the stop is delivered at the next start" || ko "e2e.keep holds $(queued e2e.keep)"

echo "── o) two sinks of two subjects under one durable's name: each reads its own"
bridge one VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.one VEJAS_AMQP_SUBJECT=vx.e2e.one VEJAS_AMQP_DURABLE=e2e_shared
ready one || fail=1
bridge two VEJAS_AMQP_MODE=sink VEJAS_AMQP_QUEUE=e2e.two VEJAS_AMQP_SUBJECT=vx.e2e.two VEJAS_AMQP_DURABLE=e2e_shared
ready two || fail=1
for n in 1 2 3 4 5; do
  nats -s $URL pub vx.e2e.one "{\"one\":$n}" > /dev/null 2>&1
  nats -s $URL pub vx.e2e.two "{\"two\":$n}" > /dev/null 2>&1
done
waitqueued e2e.one 5; waitqueued e2e.two 5; sleep 1
[ "$(queued e2e.one)" = 5 ] && [ "$(queued e2e.two)" = 5 ] \
  && ok "5 messages in each queue" || ko "e2e.one holds $(queued e2e.one), e2e.two $(queued e2e.two)"

echo "── p) the broker restarted between the sink and the read: every message is there"
docker exec $RMQ sh -c 'rabbitmqctl stop_app && rabbitmqctl start_app' > "$S/restart.log" 2>&1
# at least once: the message a stop left with no answer may be there twice
keep=$(queued e2e.keep)
[ "${keep:-0}" -ge 4 ] && [ "$(queued e2e.one)" = 5 ] \
  && ok "the queues hold what the sinks delivered" || ko "e2e.keep holds $(queued e2e.keep), e2e.one $(queued e2e.one)"
nats -s $URL pub vx.e2e.keep '{"c":5}' > /dev/null 2>&1
waitqueued e2e.keep $((keep + 1)) && ok "a sink goes on after the restart" || ko "e2e.keep holds $(queued e2e.keep); keep: $(tail -4 "$S/keep.log")"

echo "── q) 200 messages while the stream refuses for a while: in order, none twice"
nats -s $SURL stream add ORDER --subjects 'vo.>' --max-msgs 50 --discard new --defaults > /dev/null || ko "no ORDER stream"
publish e2e.order '[("{\"q\":%d}" % n, {}) for n in range(1, 201)]' || ko "the 200 messages were not published"
bridge order NATS_URL=$SURL VEJAS_SUBJECT_ROOT=vo VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.order VEJAS_AMQP_SUBJECT=vo.e2e.order
for _ in $(seq 1 100); do grep -q "it stays in hand" "$S/order.log" && break; sleep 0.1; done
sleep 1
nats -s $SURL stream edit ORDER --max-msgs=-1 -f > /dev/null 2>&1 || ko "ORDER was not edited"
ON=$SURL IN=ORDER waitfor vo.e2e.order 200 200; sleep 1
ON=$SURL get ORDER vo.e2e.order > "$S/order.jsonl"
python3 - "$S/order.jsonl" <<'PY' && grep -q "it stays in hand" "$S/order.log" && [ "$(queued e2e.order)" = 0 ] \
  && ok "the 200 are stored in the queue's order, none twice" || ko "order: $(wc -l < "$S/order.jsonl") stored, $(queued e2e.order) queued; $(grep -v '^$' "$S/order.log" | tail -2 | cut -c1-240)"
import json, sys
got = [json.loads(json.loads(line)["body"])["q"] for line in open(sys.argv[1])]
assert got == list(range(1, 201)), (len(got), got[:60])
PY

echo "── r) a binary correlation_id among eight: all eight, each property at its place"
publish e2e.binary '[("{\"r\":%d}" % n, {"correlation_id": bytes.fromhex("9f1c2e4a7b3d4c558e21f0a1b2c3d4e5"), "message_id": b"m-5", "timestamp": 1797900000, "type": b"order.created"} if n == 5 else {}) for n in range(1, 9)]' \
  || ko "the 8 messages were not published"
bridge binary VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.binary VEJAS_AMQP_SUBJECT=vx.e2e.binary
waitfor vx.e2e.binary 8 200
get VEJAS vx.e2e.binary > "$S/binary.jsonl"
python3 - "$S/binary.jsonl" <<'PY' && ok "the eight are stored, the binary one as hex: with its time and type" || ko "binary: $(cut -c1-300 "$S/binary.jsonl"); $(grep -v '^$' "$S/binary.log" | tail -2 | cut -c1-240)"
import json, sys
got = {json.loads(m["body"])["r"]: m["headers"] for m in map(json.loads, open(sys.argv[1]))}
assert sorted(got) == list(range(1, 9)), sorted(got)
assert got[5]["amqp-correlation-id"] == "hex:9f1c2e4a7b3d4c558e21f0a1b2c3d4e5", got[5]
assert got[5]["amqp-type"] == "order.created" and got[5]["Vejas-Time"] == "1797900000000", got[5]
PY

echo "── s) a quorum queue and a queue with a TTL, as their owner made them"
for q in quorum ttl; do
  publish e2e.$q "[('{\"s\":\"$q\"}', {})]" || ko "nothing published on e2e.$q"
  bridge $q VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.$q VEJAS_AMQP_SUBJECT=vx.e2e.$q
done
waitfor vx.e2e.quorum 1 200 && waitfor vx.e2e.ttl 1 200 \
  && ok "both are read" || ko "quorum: $(tail -3 "$S/quorum.log"); ttl: $(tail -3 "$S/ttl.log")"

echo "── t) a queue that is not there stops the start, and is not made"
timeout 20 env NATS_URL=$URL VEJAS_AMQP_URL=$AURL VEJAS_AMQP_MODE=source VEJAS_AMQP_QUEUE=e2e.nothere \
  VEJAS_AMQP_SUBJECT=vx.e2e.nothere "$BIN" > "$S/nothere.log" 2>&1
code=$?
[ $code = 1 ] && grep -q 'cannot read the queue "e2e.nothere", which its owner makes' "$S/nothere.log" && [ -z "$(queued e2e.nothere)" ] \
  && ok "exit 1 with the queue's name, and no queue of that name" || ko "exit $code: $(tail -3 "$S/nothere.log")"

dead=""; for b in "${!PID[@]}"; do alive "$b" || dead="$dead $b"; done
[ -z "$dead" ] && ok "every bridge lives on" || ko "these bridges died:$dead"

if [ $fail = 0 ]; then
  echo "amqp-carries: all checks pass"
else
  for f in "$S"/*.log; do echo "── $(basename "$f")"; grep -v '^$' "$f" | tail -6 | cut -c1-240; done
  exit 1
fi
