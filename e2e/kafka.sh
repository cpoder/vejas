#!/bin/bash
# kafka-in and kafka-out against a real broker (ADR-0044, steps 3 and 4).
#
#   e2e/kafka/broker.sh start 4.4.0 /tmp/kafka && e2e/kafka.sh /tmp/kafka
#   BIN=path/to/vejas-runtime e2e/kafka.sh /tmp/kafka
#
# It needs the broker that e2e/kafka/broker.sh starts, nats-server, the nats
# CLI, node, python3 and kcat. What it shows:
#   - records the broker's Java producer wrote in each codec reach the bus
#     with their key, their headers in order (a repeated name twice), their
#     time, their bytes, the trace their traceparent names, and an id; a
#     header that carries a secret is masked in the trace record;
#   - a tombstone is an empty payload with the header Kafka-Tombstone: true,
#     and its hop says null;
#   - a CreateTime topic gives the producer's time, a LogAppendTime topic
#     the broker's;
#   - two units on one topic both store every record; TIME_FIELD gives the
#     time from the payload, and Vejas-Time-Source says so;
#   - a record over the bus's largest message is dead-lettered with its
#     offset and no payload, and the partition goes on;
#   - a batch whose CRC fails is dead-lettered once with its offsets, and the
#     batches after it are read; one whose header claims offsets it does not
#     have, inside the log or past its end, makes no readable record skipped;
#   - SCRAM over TLS, OAUTHBEARER with a client-credentials token, and mutual
#     TLS read the topic; a wrong password stops the unit, and its supervisor
#     tries again after 1, 2, 4 s and so on, with no storm of retries;
#   - a partition added while the unit runs is read from its first record;
#   - across a restart, an offset that retention removed restarts at the
#     earliest one, and the loss is counted; a topic made again while the
#     runtime is down, shorter or longer than the commit, is read from its
#     first record, with the event log_changed, and no loss is counted;
#   - a kill -9 in the middle of a stream leaves no gap and no duplicate;
#   - two instances share the partitions; one stalls past its lease, and
#     back, commits nothing past its fence: no stored offset moves back; one
#     is killed, the other takes them all, and no record is lost or stored
#     twice;
#   - a full stream holds the partition; once there is room, every record is
#     stored once;
#   - an offset stored inside a batch whose CRC fails, which no letter of
#     the process covers, gets a letter from there, and nothing is counted
#     lost; a batch that ends its segment and claims offsets past it stops
#     the partition, which says so with the key to move, and moving it gets
#     the partition going; a first batch whose length field goes past the
#     response holds the partition with one letter, and no fetch fails;
#   - the probe of a unit says where each partition's commit stands (within
#     the log, below its start with the records lost, past its end, not
#     committed yet), says a wrong password once, a missing topic and a
#     broker that does not answer, and writes nothing; on a bus where no
#     unit ever ran, it says not committed yet and makes no VEJAS_OFFSETS;
#     the topology of two instances names each partition's holder, and the
#     lag of those held;
#   - the kcat route of the exec drivers (docs/examples/kafka-kerberos)
#     reads a pinned partition, or a topic of one partition, and refuses a
#     command that pins none on a topic of several, saying why at each start;
#   - kafka-out writes messages that kafka-in reads back with their key, a
#     header named twice, their time, their bytes and their trace; in Kafka
#     each record carries its emit's id and the trace, and each key is on
#     the partition the broker's Java producer puts it on; a message with
#     no time takes the time of the produce, and its hop says so;
#   - under a broker's quota, each record is written once, each key in
#     order, however long the broker has it wait; a record the topic
#     refuses for good is a dead letter with the broker's reason and no
#     payload in the log, and the
#     records around it are written; a missing topic is said at each start
#     and not created, and what waited is written once it is there; a wrong
#     password is said once a start; the probe writes nothing;
#   - a kill -9 of kafka-out mid-stream leaves no gap, and copies of what it
#     had in hand only, each with its message's id; two instances share a
#     subject, each message written once; partitions added to the topic are
#     found and written to; a topic deleted under the sink is said, and the
#     messages it held are written once the topic is back; a topic made
#     again with fewer partitions is said, and the unit starts again on them;
#     while a topic takes no write, the sink is seen to hold, and a person
#     may release the message it holds on;
#   - the kcat sink of the same route, its command as the example writes it,
#     puts each key on the partition the Java producer gives it, with its
#     headers, and its guard refuses an empty body and a body of two lines,
#     which kcat would write as no record and as two;
#   - no password, client secret, token or key reaches a log, the events or
#     the trace record.
# It prints, for information, the records a second of one partition of LZ4
# records of 1 KiB, traces on (their default).
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

DIR=${1:-}
[ -n "$DIR" ] && [ -f "$DIR/env" ] || { echo "usage: e2e/kafka.sh <the dir of e2e/kafka/broker.sh start>" >&2; exit 2; }
# the broker's addresses and the test CA's files: no secret
set -a; . "$DIR/env"; set +a
KNAME=$(cat "$DIR/container"); TAG=$(cat "$DIR/tag")
BS="--bootstrap-server $KAFKA_PLAINTEXT"
# the topics of this run: another run on the same broker leaves its own
P=e$$

# the newer of release and debug, as e2e/transport/run.sh picks it
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }

TTL=6
S=$(mktemp -d)
declare -A PID PORT
NP=""; NP2=""; NP3=""; NP4=""; MOCK=""; FEED=""; WATCH=""; TXN=""
# KEEP=<dir>: the runtimes' logs are copied there at the end
trap '{ kill -9 ${PID[*]} $FEED; kill $NP $NP2 $NP3 $NP4 $MOCK $WATCH $TXN; pkill -f "kcat .* -t $P-kc"; wait; } 2>/dev/null; [ -n "${KEEP:-}" ] && mkdir -p "$KEEP" && cp "$S"/*.log "$KEEP"/; rm -rf "$S"' EXIT
FAILED=0
ok() { echo "  ok: $*"; }
ko() { echo "  FAIL: $*"; FAILED=1; }
quiet() { grep -v -E '^\[[0-9.]+s\]\[|^WARNING: |^$|cgroup|deprecat' || true; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }
now_ms() { python3 -c 'import time; print(int(time.time() * 1000))'; }

# the secrets the units read, from the runtime's env store: exported, never on
# a command line, never printed
export VEJAS_SECRET_KAFKA_PASSWORD=alice-secret
export VEJAS_SECRET_KAFKA_WRONG=not-alice-secret-W7
export VEJAS_SECRET_KAFKA_OAUTH=mock-secret
VEJAS_SECRET_KAFKA_CLIENT_KEY=$(cat "$KAFKA_CLIENT_KEY"); export VEJAS_SECRET_KAFKA_CLIENT_KEY
KEY_BODY=$(sed -n 2p "$KAFKA_CLIENT_KEY")
HDR_SECRET=kafka-hdr-S3CRET-91
NEVER="alice-secret|not-alice-secret-W7|mock-secret|$HDR_SECRET|${KEY_BODY:0:40}"

# ------------------------------------------------------------- the broker
k() { local tool=$1; shift; docker exec -i "$KNAME" "/opt/kafka/bin/$tool" "$@"; }
if [ "${TAG%%.*}" -ge 4 ]; then PP=--command-property; RP=--reader-property; else PP=--producer-property; RP=--property; fi
topic() { # name partitions [config=value ...]: the topic $P-name
  local name=$P-$1 parts=$2 c args=(); shift 2
  for c in "$@"; do args+=(--config "$c"); done
  k kafka-topics.sh $BS --create --topic "$name" --partitions "$parts" ${args[@]+"${args[@]}"} 2>&1 | quiet > /dev/null
}
# lines on stdin, `headers<TAB>key|value`, the headers `name:value,...`
produce() { # topic codec [reader property=value ...]: to $P-topic
  local t=$P-$1 c=$2 p flags=(); shift 2
  for p in "$@"; do flags+=("$RP" "$p"); done
  k kafka-console-producer.sh $BS --topic "$t" --compression-codec "$c" "$PP" linger.ms=100 \
    "$PP" max.request.size=3000000 "$RP" parse.key=true "$RP" 'key.separator=|' \
    "$RP" parse.headers=true ${flags[@]+"${flags[@]}"} 2>&1 | quiet
}
# the values "0" to "count - 1", or "prefix.0" on, without a key
many() { # topic count codec [verifiable producer flag ...]: to $P-topic
  local t=$P-$1 n=$2 c=$3; shift 3
  printf 'compression.type=%s\nlinger.ms=20\nbatch.size=262144\n' "$c" \
    | docker exec -i "$KNAME" sh -c "cat > /tmp/vejas-e2e-$c.properties"
  k kafka-verifiable-producer.sh $BS --topic "$t" --max-messages "$n" --throughput -1 --acks -1 \
    --producer.config "/tmp/vejas-e2e-$c.properties" "$@" > /dev/null 2>&1
}

# ---------------------------------------------------------------- the bus
port_of() { # log pid: the port a nats-server says it listens on
  local p
  for _ in $(seq 100); do
    kill -0 "$2" 2>/dev/null || return 1
    p=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$1" | grep -o '[0-9]*$')
    [ -n "$p" ] && { echo "$p"; return 0; }
    sleep 0.1
  done
  return 1
}
nats-server -js -sd "$S/nats" -a 127.0.0.1 -p -1 > "$S/nats.out" 2>&1 & NP=$!
NPORT=$(port_of "$S/nats.out" "$NP") || { echo "nats-server never said its port: $(tail -3 "$S/nats.out")"; exit 1; }
URL=nats://127.0.0.1:$NPORT
for _ in $(seq 50); do nats -s "$URL" server check connection > /dev/null 2>&1 && break; sleep 0.1; done

# each message of a subject, in order, one JSON line each: its headers in
# order, a repeated name twice, its text and its size. `ends`: the first and
# the last only.
cat > "$S/bus.py" <<'PY'
import base64, json, socket, sys
port, stream, subject = int(sys.argv[1]), sys.argv[2], sys.argv[3]
ends = len(sys.argv) > 4 and sys.argv[4] == "ends"
sock = socket.create_connection(("127.0.0.1", port), timeout=20)
f = sock.makefile("rb")
f.readline()
sock.sendall(b'CONNECT {"verbose":false,"pedantic":false,"headers":true,"no_responders":true}\r\nSUB _e2e_bus 1\r\n')
api = ("$JS.API.STREAM.MSG.GET." + stream).encode()

def ask(body):
    data = json.dumps(body).encode()
    sock.sendall(b"PUB %s _e2e_bus %d\r\n%s\r\n" % (api, len(data), data))
    while True:
        line = f.readline()
        if not line:
            sys.exit("the server closed the connection")
        if line.startswith(b"PING"):
            sock.sendall(b"PONG\r\n")
        elif line.startswith(b"MSG "):
            return json.loads(f.read(int(line.split()[-1]) + 2)[:-2])
        elif line.startswith(b"HMSG "):
            f.read(int(line.split()[-1]) + 2)
            return {}
        elif line.startswith(b"-ERR"):
            sys.exit(line.decode().strip())

def show(msg):
    headers = []
    for line in base64.b64decode(msg.get("hdrs") or "").decode("utf-8", "replace").split("\r\n")[1:]:
        if ":" in line:
            name, value = line.split(":", 1)
            headers.append([name, value.strip()])
    data = base64.b64decode(msg.get("data") or "")
    try:
        text = data.decode()
    except UnicodeDecodeError:
        text = None
    print(json.dumps({"seq": msg["seq"], "subject": msg["subject"], "time": msg.get("time"),
                      "headers": headers, "text": text, "size": len(data),
                      "b64": base64.b64encode(data).decode()}))

if ends:
    for body in ({"seq": 1, "next_by_subj": subject}, {"last_by_subj": subject}):
        msg = ask(body).get("message")
        if msg:
            show(msg)
    sys.exit(0)
seq = 1
while True:
    msg = ask({"seq": seq, "next_by_subj": subject}).get("message")
    if not msg:
        break
    show(msg)
    seq = msg["seq"] + 1
PY
read_bus() { python3 "$S/bus.py" "${2:-$NPORT}" VEJAS "vx.kafka.$1" ${3:-}; } # subject [port] [ends]
count() { # subject [url]: the messages the stream holds on vx.kafka.<subject>
  nats -s "${2:-$URL}" stream subjects VEJAS --json 2>/dev/null \
    | python3 -c 'import json,sys
try: print(json.load(sys.stdin).get(sys.argv[1], 0))
except Exception: print(0)' "vx.kafka.$1"
}
await_count() { # subject n seconds [url]
  local deadline=$((SECONDS + $3)) c=0
  while [ "$SECONDS" -lt "$deadline" ]; do
    c=$(count "$1" "${4:-}"); [ "$c" -ge "$2" ] && return 0
    sleep 0.5
  done
  echo "    vx.kafka.$1: $c messages, not $2, after $3 s" >&2
  return 1
}

# ------------------------------------------------------------ the runtime
# instance root: VEJAS_ROOT/connectors holds its units; its log is $S/<i>.log
start() {
  local i=$1 root=$2
  PORT[$i]=$(free_port)
  VEJAS_CLUSTER=1 VEJAS_INSTANCE="$i" VEJAS_LEASE_TTL_SECS=$TTL NATS_URL="${BUS_URL:-$URL}" \
    VEJAS_ROOT="$root" VEJAS_HTTP_ADDR="127.0.0.1:${PORT[$i]}" "$BIN" > "$S/$i.out" 2>> "$S/$i.log" &
  PID[$i]=$!
  for _ in $(seq 150); do
    kill -0 "${PID[$i]}" 2>/dev/null || { ko "$i exited as it started: $(tail -3 "$S/$i.log")"; return 1; }
    curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:${PORT[$i]}/healthz" && return 0
    sleep 0.1
  done
  ko "$i never came up"
}
stop() { kill -TERM "${PID[$1]}"; wait "${PID[$1]}" 2>/dev/null; PID[$1]=""; }
kill9() { { kill -9 "${PID[$1]}"; wait "${PID[$1]}"; } 2>/dev/null; PID[$1]=""; }
metric() { # instance name unit: its value
  curl -sf --max-time 3 "http://127.0.0.1:${PORT[$1]}/metrics" \
    | awk -v want="$2{unit=\"connector:$3\"}" '$1 == want { print $2 }'
}
events() { curl -sf --max-time 3 "http://127.0.0.1:${PORT[$1]}/events?flow=connector:$2"; }
unit() { # root name, then the manifest's settings on stdin
  mkdir -p "$1/connectors"
  { echo "# connector: $2"; echo "driver \"${DRIVER:-kafka-in}\""; cat; } > "$1/connectors/$2.vjs"
}

# a check in python over the messages of a subject, on stdin
check() { # what subject python [its arguments]
  local what=$1 subject=$2 out
  read_bus "$subject" > "$S/$subject.jsonl"
  if out=$(python3 -c "$3" "${@:4}" < "$S/$subject.jsonl" 2>&1); then ok "$what${out:+: $out}"; else ko "$what: $out"; fi
}

echo "== Apache Kafka $TAG, $BIN"
T0=$(now_ms)

# ------------------------------------------------- the topics of phase 1
echo "== the records, written by the broker's Java tools"
CODECS="none gzip lz4 snappy zstd"
ci=0
for c in $CODECS; do
  topic "in-$c" 1
  for n in 0 1 2; do
    tid=$(printf '4bf92f3577b34da6a3ce929d0e0e%02x%02x' "$ci" "$n")
    extra=""; [ "$c" = none ] && extra=",Authorization:Bearer $HDR_SECRET"
    printf 'eventType:login,eventType:audit,traceparent:00-%s-00f067aa0ba902b7-01%s\tsrv-%s|{"n":%s,"name":"Zoë"}\n' \
      "$tid" "$extra" "$n" "$n"
  done | produce "in-$c" "$c"
  ci=$((ci + 1))
done
topic tomb 1
printf 'src:e2e\tk-live|{"v":1}\nsrc:e2e,trace:NULL\tk-gone|NULL\n' | produce tomb none null.marker=NULL
topic create-time 1
many create-time 3 none --message-create-time 1600000000000
topic log-append-time 1 message.timestamp.type=LogAppendTime
many log-append-time 3 none --message-create-time 1600000000000
topic orders 1
for n in 1 2 3; do printf 'src:e2e\to-%s|{"id":%s,"at":"2026-11-27T10:15:00.123Z"}\n' "$n" "$n"; done \
  | produce orders none
printf 'src:e2e\to-4|{"id":4,"at":"soon"}\n' | produce orders none
topic big 1 max.message.bytes=3000000
python3 -c 'print("src:e2e\tk-big|" + "x" * 1500000); print("src:e2e\tk-after|{\"after\":1}")' | produce big none
topic corrupt 1
for b in 0 1 2; do printf 'src:e2e\tc|{"batch":%s,"n":0}\nsrc:e2e\tc|{"batch":%s,"n":1}\n' "$b" "$b" | produce corrupt none; done
e2e/kafka/broker.sh corrupt "$DIR" "$P-corrupt" 2 | sed 's/^/  /'
# one batch a call: 0-1, 2, 3-4, 5-6, 7-8, 9-10, 11-12. The header of the
# batch at 2 then claims offsets up to 10, inside the log, or up to 2^31 + 1,
# past its end, and its CRC fails (the review of #96)
fill() { # topic
  printf 'src:e2e\tr|r0\nsrc:e2e\tr|r1\n' | produce "$1" none
  printf 'src:e2e\tr|r2\n' | produce "$1" none
  for b in 3 5 7 9 11; do printf 'src:e2e\tr|r%s\nsrc:e2e\tr|r%s\n' "$b" "$((b + 1))" | produce "$1" none; done
}
topic hint 1; topic again 1
fill hint & FILL=$!; fill again; wait "$FILL"
e2e/kafka/broker.sh delta "$DIR" "$P-hint" 2 8 | sed 's/^/  /'
e2e/kafka/broker.sh delta "$DIR" "$P-again" 2 2147483647 | sed 's/^/  /'
topic retained 1
many retained 10 none
topic recreated 1
many recreated 5 none
topic remade 1
many remade 3 none
topic grow 1

# ------------------------------------------------------- phase 1: A runs
MPORT=$(free_port)
PORT=$MPORT UNSIGNED_JWT=1 node e2e/mock-oauth.mjs > "$S/mock-oauth.log" 2>&1 & MOCK=$!
for _ in $(seq 50); do curl -s -o /dev/null "http://127.0.0.1:$MPORT/received" && break; sleep 0.1; done

RA=$S/a
for c in $CODECS; do
  printf 'BROKERS = "%s"\nTOPIC = "%s-in-%s"\nSUBJECT = "kafka.in.%s"\n' "$KAFKA_PLAINTEXT" "$P" "$c" "$c" | unit "$RA" "in_$c"
done
plain() { printf 'BROKERS = "%s"\nTOPIC = "%s-%s"\nSUBJECT = "kafka.%s"\n' "$KAFKA_PLAINTEXT" "$P" "$1" "$2"; }
plain tomb tomb | unit "$RA" tomb_in
plain create-time ctime | unit "$RA" ctime_in
plain log-append-time lat | unit "$RA" lat_in
plain orders orders.a | unit "$RA" orders_a
{ plain orders orders.b; echo 'TIME_FIELD = "at"'; } | unit "$RA" orders_b
plain big big | unit "$RA" big_in
plain corrupt corrupt | unit "$RA" corrupt_in
plain hint hint | unit "$RA" hint_in
plain again again | unit "$RA" again_in
plain retained retained | unit "$RA" retained_in
plain recreated recreated | unit "$RA" recreated_in
plain remade remade | unit "$RA" remade_in
plain grow grow | unit "$RA" grow_in
unit "$RA" scram_in <<V
BROKERS = "$KAFKA_SASL_SSL"
SECURITY = "SASL_SSL"
SASL_MECHANISM = "SCRAM-SHA-512"
USERNAME = "alice"
PASSWORD = secret("kafka/password")
CA = "$KAFKA_CA"
TOPIC = "$P-in-none"
SUBJECT = "kafka.scram"
V
unit "$RA" oauth_in <<V
BROKERS = "$KAFKA_SASL_PLAINTEXT"
SECURITY = "SASL_PLAINTEXT"
SASL_MECHANISM = "OAUTHBEARER"
TOKEN_URL = "http://127.0.0.1:$MPORT/token"
CLIENT_ID = "mock-client"
CLIENT_SECRET = secret("kafka/oauth")
SCOPE = "kafka"
TOPIC = "$P-in-none"
SUBJECT = "kafka.oauth"
V
unit "$RA" mtls_in <<V
BROKERS = "$KAFKA_SSL"
SECURITY = "SSL"
CA = "$KAFKA_CA"
CLIENT_CERT = "$KAFKA_CLIENT_CERT"
CLIENT_KEY = secret("kafka/client_key")
TOPIC = "$P-in-none"
SUBJECT = "kafka.mtls"
V
unit "$RA" wrong_pw <<V
BROKERS = "$KAFKA_SASL_PLAINTEXT"
SECURITY = "SASL_PLAINTEXT"
SASL_MECHANISM = "SCRAM-SHA-256"
USERNAME = "alice"
PASSWORD = secret("kafka/wrong")
TOPIC = "$P-in-none"
SUBJECT = "kafka.wrong"
V

echo "== phase 1: one instance, A"
# the tries of wrong_pw in its first 32 s, as the runtime and the broker count
# them: the broker logs each login it refused
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
start A "$RA" || exit 1
( sleep 32
  grep -c "connector connector:wrong_pw: .*refused the login" "$S/A.log" > "$S/tries"
  metric A vejas_kafka_auth_errors_total wrong_pw > "$S/auth"
  docker logs --since "$SINCE" "$KNAME" 2>&1 | grep -c "Failed authentication" > "$S/refusals" ) & SNAP=$!
for s in in.none in.gzip in.lz4 in.snappy in.zstd ctime lat scram oauth mtls; do await_count "$s" 3 60 || ko "vx.kafka.$s"; done
await_count tomb 2 30 || ko "vx.kafka.tomb"
await_count orders.a 4 30 && await_count orders.b 4 30 || ko "vx.kafka.orders.*"
await_count corrupt 4 30 || ko "vx.kafka.corrupt"
await_count hint 12 30 && await_count again 12 30 || ko "vx.kafka.hint, again"
await_count retained 10 30 && await_count recreated 5 30 && await_count remade 3 30 || ko "vx.kafka.retained, recreated, remade"
await_count big 1 30 || ko "vx.kafka.big"

# a partition added while the unit runs: metadata is read every 30 s
k kafka-topics.sh $BS --alter --topic "$P-grow" --partitions 2 2>&1 | quiet > /dev/null
for n in $(seq 0 15); do printf 'src:e2e\tg%s|{"g":%s}\n' "$n" "$n"; done | produce grow none
await_count grow 16 75 && ok "a partition added while the unit runs: all 16 records" || ko "vx.kafka.grow"
check "the records of the added partition" grow '
import json, sys
parts = sorted({dict(json.loads(l)["headers"])["Nats-Msg-Id"].rsplit(":", 3)[1] for l in sys.stdin})
assert parts == ["0", "1"], parts
print("from partitions", " and ".join(parts))'
grep -q "kafka-in topic $P-grow: 2 partitions now, 1 before" "$S/A.log" && ok "the log says the topic grew" || ko "no line on the topic growing"

for c in $CODECS; do
  check "$c: key, headers in order, time, bytes, trace and id" "in.$c" '
import json, sys
c, t0, run = sys.argv[1], int(sys.argv[2]), sys.argv[3]
rows = [json.loads(l) for l in sys.stdin]
assert len(rows) == 3, len(rows)
for n, r in enumerate(rows):
    h = r["headers"]
    one = dict(h)
    assert [v for k, v in h if k == "eventType"] == ["login", "audit"], h
    assert one["Vejas-Key"] == "srv-%d" % n, h
    assert t0 - 5000 <= int(one["Vejas-Time"]) <= t0 + 600000, one["Vejas-Time"]
    assert "Vejas-Time-Source" not in one, h
    assert r["text"] == "{\"n\":%d,\"name\":\"Zoë\"}" % n, r["text"]
    tid = "4bf92f3577b34da6a3ce929d0e0e%02x%02x" % ("none gzip lz4 snappy zstd".split().index(c), n)
    assert one["traceparent"].split("-")[1] == tid, one["traceparent"]
    prefix, part, offset, digest = one["Nats-Msg-Id"].rsplit(":", 3)
    assert prefix == "kafka:connector:in_%s:%s-in-%s" % (c, run, c) and (part, offset) == ("0", str(n)) and len(digest) == 16, one["Nats-Msg-Id"]
    assert ("Authorization" in one) == (c == "none"), h
' "$c" "$T0" "$P"
done

check "a tombstone is an empty payload, Kafka-Tombstone: true" tomb '
import json, sys
rows = [json.loads(l) for l in sys.stdin]
assert [r["size"] for r in rows] == [7, 0], rows
assert dict(rows[1]["headers"])["Vejas-Key"] == "k-gone"
assert dict(rows[1]["headers"]).get("Kafka-Tombstone") == "true", rows[1]
assert "Kafka-Tombstone" not in dict(rows[0]["headers"]), rows[0]
assert dict(rows[1]["headers"]).get("trace") == "", rows[1]'
events A tomb_in | matches "$P-tomb/0@1 · null value" && ok "the tombstone's hop says null" \
  || ko "no hop says null: $(events A tomb_in | head -c 400)"
events A tomb_in | matches -F "header trace (null: sent empty)" && ok "its null header is named by the hop" \
  || ko "no hop names the null header: $(events A tomb_in | head -c 400)"

check "a CreateTime topic gives the producer's time" ctime '
import json, sys
times = [int(dict(json.loads(l)["headers"])["Vejas-Time"]) for l in sys.stdin]
assert all(1600000000000 <= t < 1600000600000 for t in times), times'
check "a LogAppendTime topic gives the broker's time" lat '
import json, sys
times = [int(dict(json.loads(l)["headers"])["Vejas-Time"]) for l in sys.stdin]
assert all(t >= int(sys.argv[1]) - 5000 for t in times), times' "$T0"

check "the unit without TIME_FIELD keeps the record's time" orders.a '
import json, sys
for l in sys.stdin:
    one = dict(json.loads(l)["headers"])
    assert int(one["Vejas-Time"]) >= int(sys.argv[1]) - 5000 and "Vejas-Time-Source" not in one, one' "$T0"
check "TIME_FIELD gives the payload's time, and says so" orders.b '
import json, sys
rows = [dict(json.loads(l)["headers"]) for l in sys.stdin]
assert [(r["Vejas-Time"], r.get("Vejas-Time-Source")) for r in rows[:3]] == [("1795774500123", "field")] * 3, rows
assert int(rows[3]["Vejas-Time"]) >= int(sys.argv[1]) - 5000 and "Vejas-Time-Source" not in rows[3], rows[3]
ids = [r["Nats-Msg-Id"] for r in rows]
assert all(i.startswith("kafka:connector:orders_b:%s-orders:0:" % sys.argv[2]) for i in ids), ids' "$T0" "$P"
events A orders_b | matches 'at holds no time' && ok "the hop says when the field holds no time" \
  || ko "no hop says the field holds no time"

curl -sf "http://127.0.0.1:${PORT[A]}/dlq" > "$S/dlq.json"
python3 - "$S/dlq.json" "$P" <<'PY' && ok "the record over the bus's largest message is dead-lettered with its offset, without its payload" || ko "the big record's letter"
import json, sys
letters = [l for l in json.load(open(sys.argv[1]))["dead_letters"] if l.get("unit") == "connector:big_in"]
assert len(letters) == 1, letters
text = json.dumps(letters[0])
assert '"offset": "0"' in text and '"topic": "%s-big"' % sys.argv[2] in text, text
assert "xxxxxxxxxx" not in text, "the payload is in the letter"
PY
check "the partition goes on after the big record" big '
import json, sys
rows = [json.loads(l) for l in sys.stdin]
assert [dict(r["headers"])["Vejas-Key"] for r in rows] == ["k-after"], rows'
[ "$(metric A vejas_kafka_records_refused_total big_in)" = 1 ] && ok "vejas_kafka_records_refused_total 1" \
  || ko "refused: $(metric A vejas_kafka_records_refused_total big_in)"

python3 - "$S/dlq.json" <<'PY' && ok "the batch whose CRC fails is dead-lettered with its offsets" || ko "the corrupt batch's letter"
import json, sys
letters = [l for l in json.load(open(sys.argv[1]))["dead_letters"] if l.get("unit") == "connector:corrupt_in"]
assert len(letters) == 1, letters
text = json.dumps(letters[0])
# the batch after it, read in the same response, gives its last offset
assert '"first_offset": "2"' in text and '"last_offset": "3"' in text and "CRC" in text, text
PY
check "the records around it are stored, the batch skipped" corrupt '
import json, sys
offsets = [dict(json.loads(l)["headers"])["Nats-Msg-Id"].rsplit(":", 3)[2] for l in sys.stdin]
assert offsets == ["0", "1", "4", "5"], offsets'
[ "$(metric A vejas_kafka_batches_refused_total corrupt_in)" = 1 ] && [ "$(metric A vejas_kafka_records_lost_total corrupt_in)" = 0 ] \
  && ok "vejas_kafka_batches_refused_total 1, nothing lost" \
  || ko "batches refused: $(metric A vejas_kafka_batches_refused_total corrupt_in), lost $(metric A vejas_kafka_records_lost_total corrupt_in)"

# rule 4 (the review of #96): the header of the batch at 2 claims offsets up
# to 10, inside the log, or past its end. The batches after it are read in
# the same response, and the skip stops at the first of them: no readable
# record is skipped, nothing is counted lost, and one letter gives offset 2.
# A broker that finds a batch by the last offset its header claims (3.x)
# sends it first again for a later offset: it is passed over
for t in hint again; do printf 'src:e2e\tr|r13\nsrc:e2e\tr|r14\n' | produce "$t" none; done
for t in hint again; do
  await_count "$t" 14 30 || ko "vx.kafka.$t after r13 and r14"
  check "$t: every readable record stored once, in order" "$t" '
import json, sys
values = [json.loads(l)["text"] for l in sys.stdin]
assert values == ["r%d" % n for n in range(15) if n != 2], values'
  refused=$(metric A vejas_kafka_batches_refused_total "${t}_in"); lost=$(metric A vejas_kafka_records_lost_total "${t}_in")
  [ "$refused" = 1 ] && [ "$lost" = 0 ] && ok "$t: one batch refused, nothing lost" || ko "$t: refused $refused, lost $lost"
done
curl -sf "http://127.0.0.1:${PORT[A]}/dlq" > "$S/dlq-rule4.json"
python3 - "$S/dlq-rule4.json" <<'PY' && ok "hint, again: one letter each, for offset 2 exactly" || ko "the letters of hint and again"
import json, sys
dead = json.load(open(sys.argv[1]))["dead_letters"]
for t in ("hint", "again"):
    letters = [l for l in dead if l.get("unit") == "connector:%s_in" % t]
    assert len(letters) == 1, (t, letters)
    text = json.dumps(letters[0])
    assert '"first_offset": "2"' in text and '"last_offset": "2"' in text, (t, text)
PY

for s in scram oauth mtls; do
  check "$s: the topic read" "$s" '
import json, sys
assert len([l for l in sys.stdin]) == 3'
done
grep -q "token: issued" "$S/mock-oauth.log" && ok "the OAUTHBEARER token came from the token endpoint" || ko "no token was issued"

# the wrong password: the unit stops at once, and its supervisor tries again
# after 1, 2, 4, 8 and 16 s: at most 6 tries in its first 32 s
# the supervisor tries again after 1, 2, 4, 8 and 16 s: 6 tries in 32 s at
# most, and the client tries no login again by itself
wait "$SNAP"
TRIES=$(cat "$S/tries"); AUTH=$(cat "$S/auth"); REFUSALS=$(cat "$S/refusals")
if [ "$TRIES" -ge 4 ] && [ "$TRIES" -le 6 ] && [ "${AUTH:-0}" = "$TRIES" ] \
  && [ "$REFUSALS" -ge "$TRIES" ] && [ "$REFUSALS" -le $((TRIES + 1)) ]; then
  ok "a wrong password: $TRIES tries in 32 s, each said, vejas_kafka_auth_errors_total $AUTH, $REFUSALS logins refused by the broker"
else
  ko "a wrong password: $TRIES tries in 32 s, auth errors ${AUTH:-none}, $REFUSALS logins refused by the broker"
fi
grep -m1 "connector connector:wrong_pw: " "$S/A.log" | sed 's/^/    /'

curl -sf "http://127.0.0.1:${PORT[A]}/traces/4bf92f3577b34da6a3ce929d0e0e0000" > "$S/trace.json"
python3 - "$S/trace.json" "$HDR_SECRET" <<'PY' && ok "the header that carries a secret is masked in the trace record" || ko "the trace record: $(head -c 400 "$S/trace.json")"
import json, sys
text = open(sys.argv[1]).read()
assert sys.argv[2] not in text, "the header's secret is in the trace record"
assert "<masked>" in text and "connector:in_none" in text, text[:300]
PY
for u in in_none scram_in oauth_in mtls_in wrong_pw; do events A "$u"; done > "$S/events.json"
if grep -E -q "$NEVER" "$S/A.log" "$S/events.json" "$S/trace.json"; then ko "a secret is in a log, the events or the trace record"; else ok "no secret in the log, the events or the trace record"; fi

stop A

# ------------------------------------------- phase 2: across a restart
echo "== phase 2: A again, after retention and topics made again"
many retained 10 none --value-prefix 1
printf '{"partitions":[{"topic":"%s-retained","partition":0,"offset":15}],"version":1}' "$P" \
  | docker exec -i "$KNAME" sh -c 'cat > /tmp/vejas-e2e-delete.json'
k kafka-delete-records.sh $BS --offset-json-file /tmp/vejas-e2e-delete.json 2>&1 | quiet > /dev/null
# one made again shorter than the commit, one longer
remake() { # topic
  k kafka-topics.sh $BS --delete --topic "$P-$1" 2>&1 | quiet > /dev/null
  for _ in $(seq 60); do
    k kafka-topics.sh $BS --create --topic "$P-$1" --partitions 1 2>&1 | matches "Created topic" && break
    sleep 1
  done
}
remake recreated; remake remade
printf 'src:e2e\tr|{"new":0}\nsrc:e2e\tr|{"new":1}\n' | produce recreated none
for n in $(seq 0 7); do printf 'src:e2e\tr|new%s\n' "$n"; done | produce remade none
start A "$RA" || exit 1
await_count retained 15 40 && ok "retention: records 15 to 19 stored after the restart" || ko "vx.kafka.retained"
await_count recreated 7 40 && ok "a recreated topic: its 2 records stored" || ko "vx.kafka.recreated"
[ "$(metric A vejas_kafka_records_lost_total retained_in)" = 5 ] && ok "vejas_kafka_records_lost_total 5" \
  || ko "lost: $(metric A vejas_kafka_records_lost_total retained_in)"
[ "$(metric A vejas_kafka_records_lost_total recreated_in)" = 0 ] && ok "a topic made again: no loss counted" \
  || ko "lost on a topic made again: $(metric A vejas_kafka_records_lost_total recreated_in)"
events A retained_in | matches 'offset 10 is gone, retention passed it. 5 records lost' && ok "the event says 5 records lost" \
  || ko "no event on the loss: $(events A retained_in | head -c 300)"
events A recreated_in | matches 'log_changed: .*the topic was made again' && ok "the event log_changed" \
  || ko "no event on the topic made again: $(events A recreated_in | head -c 300)"
await_count remade 11 40 && ok "a topic made again, longer than the commit: its 8 records stored" || ko "vx.kafka.remade"
check "it is read from its first record" remade '
import json, sys
texts = [json.loads(l)["text"] for l in sys.stdin]
assert texts[3:] == ["new%d" % n for n in range(8)], texts'
events A remade_in | matches 'log_changed: ' && ok "its event log_changed" || ko "no log_changed: $(events A remade_in | head -c 300)"
check "the recreated topic's records are no copies of the old ones" recreated '
import json, sys
texts = [json.loads(l)["text"] for l in sys.stdin]
assert texts[5:] == ["{\"new\":0}", "{\"new\":1}"], texts'
stop A

# ------------------------------------------- phase 3: kill -9 mid-stream
echo "== phase 3: a kill -9 in the middle of a stream"
topic stream 1
RB=$S/b
plain stream stream | unit "$RB" stream_in
start B "$RB" || exit 1
# records written while B reads them, 5,000 a second: B is killed once it
# has committed, in the middle of the stream, whatever its build's pace
many stream 30000 lz4 --throughput 5000 & FEED=$!
OFFSET_KEY="kafka.connector=3Astream_in.$P-stream.0"
committed() { nats -s "$URL" kv get VEJAS_OFFSETS "$OFFSET_KEY" --raw 2>/dev/null || echo 0; }
for _ in $(seq 240); do
  [ "$(committed)" -gt 0 ] && [ "$(count stream)" -ge 8000 ] && break
  sleep 0.25
done
kill9 B
sleep 1
STORED=$(count stream); FROM=$(committed)
echo "  killed B: $STORED messages stored, offset $FROM committed"
[ "$FROM" -gt 0 ] && [ "$STORED" -lt 30000 ] || ko "B was not killed in the middle of the stream"
wait "$FEED"; FEED=""
start B "$RB" || exit 1
await_count stream 30000 120 || ko "vx.kafka.stream after the restart"
sleep 3
DUPS=$(metric B vejas_kafka_duplicates_total stream_in)
[ "$DUPS" = $((STORED - FROM)) ] \
  && ok "the restart read again from its last commit: the stream dropped the $DUPS records stored past it, and counted them" \
  || ko "the restart: $DUPS duplicates, not $((STORED - FROM))"
LAG=""
for _ in $(seq 20); do
  LAG=$(curl -sf --max-time 3 "http://127.0.0.1:${PORT[B]}/metrics" \
    | awk '$1 == "vejas_kafka_lag{unit=\"connector:stream_in\",partition=\"0\"}" { print $2 }')
  [ "$LAG" = 0 ] && break
  sleep 0.5
done
[ "$LAG" = 0 ] && ok "vejas_kafka_lag 0 once the partition is read and committed" || ko "lag: ${LAG:-none}"
check "30,000 records, no gap, no duplicate" stream '
import json, sys
values, offsets = [], []
for l in sys.stdin:
    r = json.loads(l)
    values.append(r["text"])
    offsets.append(int(dict(r["headers"])["Nats-Msg-Id"].rsplit(":", 3)[2]))
assert len(values) == 30000, len(values)
assert sorted(values, key=int) == [str(n) for n in range(30000)], "gaps or duplicates"
assert offsets == list(range(30000)), "offsets out of order"'
stop B

# for information: one partition, LZ4, 1 KiB records, traces on
topic burst 1
k kafka-producer-perf-test.sh --topic "$P-burst" --num-records 50000 --record-size 1024 --throughput -1 \
  --producer-props bootstrap.servers="$KAFKA_PLAINTEXT" compression.type=lz4 linger.ms=20 batch.size=1048576 \
  > /dev/null 2>&1
RT=$S/t
plain burst burst | unit "$RT" burst_in
start T "$RT" || exit 1
await_count burst 50000 300 || ko "vx.kafka.burst"
read_bus burst "" ends | python3 -c '
import json, sys
from datetime import datetime
first, last = (json.loads(l) for l in sys.stdin)
at = lambda r: datetime.fromisoformat(r["time"][:26].rstrip("Z")).timestamp()
print("  for information: 50,000 LZ4 records of 1 KiB, one partition, %.0f records a second" % (49999 / (at(last) - at(first))))'
stop T

# --------------------------------- phase 4: two instances share a topic
echo "== phase 4: two instances, four partitions; one stalls, then one is killed"
topic shared 4
many shared 4000 none --repeating-keys 16
RS=$S/s
plain shared shared | unit "$RS" shared_in
start C "$RS" || exit 1
start D "$RS" || exit 1
await_count shared 4000 60 || ko "vx.kafka.shared"
HELD_C=""; HELD_D=""
for _ in $(seq 60); do
  HELD_C=$(metric C vejas_kafka_partitions_held shared_in); HELD_D=$(metric D vejas_kafka_partitions_held shared_in)
  [ "$HELD_C" = 2 ] && [ "$HELD_D" = 2 ] && break
  sleep 0.5
done
[ "$HELD_C" = 2 ] && [ "$HELD_D" = 2 ] && ok "each instance holds 2 of the 4 partitions" || ko "held: C $HELD_C, D $HELD_D"
held_by() { # instance count seconds
  local n
  for _ in $(seq $(($3 * 2))); do
    n=$(metric "$1" vejas_kafka_partitions_held shared_in); [ "$n" = "$2" ] && return 0
    sleep 0.5
  done
  echo "    $1 holds ${n:-nothing}, not $2" >&2
  return 1
}

# rule 2: C stalls past its TTL while records come in. D takes its
# partitions; C, back, finds its leases lost and commits nothing
many shared 4000 none --value-prefix 1 --repeating-keys 16 --throughput 400 & FEED=$!
sleep 3
kill -STOP "${PID[C]}"
held_by D 4 30 && ok "C stalled: D took its partitions after the TTL" || ko "D never took C's partitions"
# every offset the store takes from here, as it takes it: one C committed
# past its fence would move a partition back from where D took it
nats -s "$URL" kv watch VEJAS_OFFSETS "kafka.connector=3Ashared_in.$P-shared.*" > "$S/commits" 2>&1 & WATCH=$!
sleep 1
SEEN=$(wc -l < "$S/C.log")
kill -CONT "${PID[C]}"
# C, back, finds its leases lost at the fence of a commit, or first in its
# lease thread, which stops the part before it commits again: either line
# says so. Only what C wrote after the stall is read.
LOST="kafka-in $P-shared/[0-3]: the lease is lost, so offset [0-9]* is not committed|lease lost: [^,]*shared_in[^,]*, .*; the part stops on this instance"
since_stall() { tail -n +"$((SEEN + 1))" "$S/C.log"; }
for _ in $(seq 40); do since_stall | matches -E "$LOST" && break; sleep 0.5; done
since_stall | matches -E "$LOST" && ok "C, back, said its leases were lost: $(since_stall | grep -cE "$LOST") lines" \
  || ko "C never said a lease was lost"
sleep 3
kill "$WATCH"; wait "$WATCH" 2>/dev/null; WATCH=""
if out=$(python3 - "$S/commits" 2>&1 <<'PY'
import re, sys
last, n = {}, 0
for line in open(sys.argv[1]):
    m = re.search(r"PUT VEJAS_OFFSETS > (\S+): (-?\d+)$", line.strip())
    if not m:
        continue
    key, at = m.group(1), int(m.group(2))
    assert at >= last.get(key, at), "%s went back from %d to %d" % (key, last[key], at)
    last[key], n = at, n + 1
assert len(last) == 4, sorted(last)
print("%d offsets stored while C came back, none moved back" % n)
PY
); then ok "C committed nothing past its fence: $out"; else ko "a stored offset moved back: $(echo "$out" | tail -1)"; fi
wait "$FEED"; FEED=""
held_by C 2 30 && held_by D 2 30 && ok "C shares again: 2 partitions each" || ko "C and D do not share again"

# C killed in the middle of a stream: D takes its partitions from their commits
many shared 4000 none --value-prefix 2 --repeating-keys 16 --throughput 1000 & FEED=$!
await_count shared 9000 30 || ko "vx.kafka.shared before the kill"
kill9 C
echo "  killed C at $(count shared) messages"
held_by D 4 30 && ok "D holds the 4 partitions" || ko "D never took the 4 partitions"
wait "$FEED"; FEED=""
await_count shared 12000 60 || ko "vx.kafka.shared after the kill"
sleep 3
check "12,000 records, each stored once, each partition without a gap" shared '
import json, sys
values, by_part = [], {}
for l in sys.stdin:
    r = json.loads(l)
    values.append(r["text"])
    _, part, offset, _ = dict(r["headers"])["Nats-Msg-Id"].rsplit(":", 3)
    by_part.setdefault(part, []).append(int(offset))
want = [str(n) for n in range(4000)] + ["%d.%d" % (p, n) for p in (1, 2) for n in range(4000)]
assert sorted(values) == sorted(want), "lost or stored twice: %d" % len(values)
for part, offsets in by_part.items():
    assert sorted(offsets) == list(range(len(offsets))), part
assert len(by_part) == 4, sorted(by_part)
print(", ".join("partition %s %d" % (p, len(o)) for p, o in sorted(by_part.items())))'
stop D

# ------------------------------------------------- phase 5: a full stream
echo "== phase 5: a full stream holds the partition"
nats-server -js -sd "$S/nats2" -a 127.0.0.1 -p -1 > "$S/nats2.out" 2>&1 & NP2=$!
NPORT2=$(port_of "$S/nats2.out" "$NP2") || { ko "the second nats-server never said its port"; exit 1; }
URL2=nats://127.0.0.1:$NPORT2
for _ in $(seq 50); do nats -s "$URL2" server check connection > /dev/null 2>&1 && break; sleep 0.1; done
nats -s "$URL2" stream add VEJAS --subjects 'vx.>' --max-msgs 5 --discard new --defaults > /dev/null \
  || { ko "no small VEJAS stream"; exit 1; }
topic full 1
many full 12 none
RF=$S/f
plain full full | unit "$RF" full_in
BUS_URL=$URL2 start E "$RF" || exit 1
for _ in $(seq 60); do grep -q "kafka-in $P-full/0: holds at offset" "$S/E.log" && break; sleep 0.5; done
HELD=$(count full "$URL2")
grep -q "kafka-in $P-full/0: holds at offset $HELD: " "$S/E.log" && [ "$HELD" -lt 12 ] \
  && ok "the stream is full at $HELD messages: the partition holds at offset $HELD" \
  || ko "no hold at offset $HELD: $(grep -m1 'holds at' "$S/E.log")"
nats -s "$URL2" stream edit VEJAS --max-msgs=-1 -f > /dev/null || ko "the stream could not be edited"
await_count full 12 30 "$URL2" || ko "vx.kafka.full after the room was made"
sleep 2
python3 "$S/bus.py" "$NPORT2" VEJAS vx.kafka.full | python3 -c '
import json, sys
values = [json.loads(l)["text"] for l in sys.stdin]
assert sorted(values, key=int) == [str(n) for n in range(12)], values' \
  && ok "once there is room, the 12 records are stored, each once" || ko "the full stream's records"
stop E

# ------------------------------ phase 6: a partition failing on one instance
echo "== phase 6: a partition whose fetches keep failing on one instance moves"
# F decodes 1 MiB a fetch, so it reads no response past 3 MiB; G, 32 MiB.
# Partition 0 holds one batch of 4 MiB: F's fetches of it fail, and F gives
# the partition up after three TTLs (rule 6). murmur2 puts the key h2 on
# partition 0 of two, and h1 on partition 1.
topic heavy 2 max.message.bytes=6000000
python3 -c 'print("\n".join("src:e2e\th2|" + "%d" % n + "y" * 524288 for n in range(8)))' \
  | k kafka-console-producer.sh $BS --topic "$P-heavy" "$PP" linger.ms=3000 "$PP" batch.size=6000000 \
    "$PP" max.request.size=6000000 "$RP" parse.key=true "$RP" 'key.separator=|' "$RP" parse.headers=true 2>&1 | quiet
printf 'src:e2e\th1|{"light":%s}\n' 0 1 2 | produce heavy none
RH=$S/h
plain heavy heavy | unit "$RH" heavy_in
VEJAS_KAFKA_DECODE_BYTES=1048576 start F "$RH" || exit 1
for _ in $(seq 30); do [ "$(metric F vejas_kafka_partitions_held heavy_in)" = 2 ] && break; sleep 0.5; done
start G "$RH" || exit 1
await_count heavy 11 90 && ok "the 11 records of both partitions stored" || ko "vx.kafka.heavy"
grep -q "kafka-in $P-heavy/0: a fetch at offset 0 failed: .*VEJAS_KAFKA_DECODE_BYTES" "$S/F.log" \
  && ok "F's fetches of partition 0 failed, and the line names the setting" || ko "no failed fetch said on F"
grep -q "lease connector=3Aheavy_in.0: its work has failed for" "$S/F.log" \
  && ok "F gave partition 0 up after three TTLs of failed fetches" || ko "F never gave partition 0 up"
grep -q "lease acquired: connector=3Aheavy_in.0 (G)" "$S/G.log" && ok "G took partition 0, and read it" \
  || ko "G never took partition 0"
check "partition 0's 8 records of 512 KiB stored, in order" heavy '
import json, sys
rows = [json.loads(l) for l in sys.stdin]
big = [r for r in rows if r["size"] > 500000]
assert [r["text"][0] for r in big] == [str(n) for n in range(8)], [r["text"][:2] for r in big]
assert all(dict(r["headers"])["Nats-Msg-Id"].rsplit(":", 3)[1] == "0" for r in big)'
stop F; stop G

# ----------------------------- phase 7: batches that hold or stop a partition
echo "== phase 7: an offset inside a batch never met, a batch that ends its segment, a first batch past the response"
RR=$S/r
stored() { nats -s "$URL" kv get VEJAS_OFFSETS "kafka.connector=3A$1.$P-$2.0" --raw 2>/dev/null || echo none; } # unit topic
# an offset stored inside a batch whose CRC fails, which no letter of this
# process covers: a letter from there, and nothing counted lost (the review
# of #96, L2)
topic inside 1
printf 'src:e2e\tr|r0\nsrc:e2e\tr|r1\n' | produce inside none
printf 'src:e2e\tr|r2\nsrc:e2e\tr|r3\nsrc:e2e\tr|r4\n' | produce inside none
printf 'src:e2e\tr|r5\nsrc:e2e\tr|r6\n' | produce inside none
e2e/kafka/broker.sh corrupt "$DIR" "$P-inside" 2 | sed 's/^/  /'
nats -s "$URL" kv put VEJAS_OFFSETS "kafka.connector=3Ainside_in.$P-inside.0" 3 > /dev/null || ko "inside: no offset stored"
plain inside inside | unit "$RR" inside_in
# a batch that ends its segment, its header claiming offsets past it: the
# broker answers from it for every offset it claims (L3). A segment rolls
# after a second, and the producer's calls are further apart: each batch
# has a segment of its own
topic seg 1 segment.ms=1000
printf 'src:e2e\tr|r0\nsrc:e2e\tr|r1\n' | produce seg none
printf 'src:e2e\tr|r2\nsrc:e2e\tr|r3\nsrc:e2e\tr|r4\n' | produce seg none
sleep 1.5
printf 'src:e2e\tr|r5\nsrc:e2e\tr|r6\n' | produce seg none
printf 'src:e2e\tr|r7\nsrc:e2e\tr|r8\n' | produce seg none
e2e/kafka/broker.sh delta "$DIR" "$P-seg" 2 2147483647 | sed 's/^/  /'
plain seg seg | unit "$RR" seg_in
# a first batch whose length field goes past the response (L4): a
# transaction left open holds the last stable offset at its first record, so
# the broker sends the batch before it up to there, its real bytes only
topic cut 1
printf 'src:e2e\tr|r0\nsrc:e2e\tr|r1\n' | produce cut none
printf 'src:e2e\tr|r2\n' | produce cut none
k kafka-producer-perf-test.sh --topic "$P-cut" --num-records 120 --record-size 20 --throughput 1 \
  --producer-props bootstrap.servers="$KAFKA_PLAINTEXT" transaction.timeout.ms=180000 \
  --transactional-id "$P-cut" --transaction-duration-ms 600000 > "$S/txn.out" 2>&1 & TXN=$!
for _ in $(seq 60); do
  k kafka-dump-log.sh --files "/tmp/kraft-logs/$P-cut-0/00000000000000000000.log" 2>/dev/null | matches '^baseOffset: 3 ' && break
  sleep 0.5
done
e2e/kafka/broker.sh length "$DIR" "$P-cut" 2 10 | sed 's/^/  /'
plain cut cut | unit "$RR" cut_in
start R "$RR" || exit 1
R_UP=$SECONDS

await_count inside 2 30 || ko "vx.kafka.inside"
check "inside: the records after the batch stored, from the offset stored on" inside '
import json, sys
values = [json.loads(l)["text"] for l in sys.stdin]
assert values == ["r5", "r6"], values'
refused=$(metric R vejas_kafka_batches_refused_total inside_in); lost=$(metric R vejas_kafka_records_lost_total inside_in)
[ "$refused" = 1 ] && [ "$lost" = 0 ] && ok "inside: one batch refused, nothing lost" || ko "inside: refused $refused, lost $lost"

for _ in $(seq 60); do grep -q "kafka-in $P-seg/0: stopped at offset 3" "$S/R.log" && break; sleep 0.5; done
grep -q "kafka-in $P-seg/0: stopped at offset 3, below its high watermark 9: .* To go on, stop the unit, set kafka.connector=3Aseg_in.$P-seg.0 in VEJAS_OFFSETS to the first offset after that batch" "$S/R.log" \
  && ok "seg: the partition says it stopped at offset 3, and names the key to move" \
  || ko "seg: no stop line: $(grep -m1 "kafka-in $P-seg/0" "$S/R.log")"
check "seg: the records before the batch stored" seg '
import json, sys
values = [json.loads(l)["text"] for l in sys.stdin]
assert values == ["r0", "r1"], values'

for _ in $(seq 60); do grep -q "kafka-in $P-cut/0: holds at offset 2: " "$S/R.log" && break; sleep 0.5; done
grep -q "kafka-in $P-cut/0: holds at offset 2: the batch at offset 2 cannot be read: its length field gives .* bytes, and the response ends .* bytes into it" "$S/R.log" \
  && ok "cut: the partition holds at offset 2, and says why" \
  || ko "cut: no hold: $(grep -m1 "kafka-in $P-cut/0" "$S/R.log")"
# three TTLs and more: a fetch that failed for so long would give the part up
while [ $((SECONDS - R_UP)) -lt $((3 * TTL + 4)) ]; do sleep 1; done
errors=$(metric R vejas_kafka_fetch_errors_total cut_in); held=$(metric R vejas_kafka_partitions_held cut_in)
if [ "$errors" = 0 ] && [ "$held" = 1 ] && ! grep -q "lease connector=3Acut_in.0: its work has failed" "$S/R.log"; then
  ok "cut: no fetch failed in $((SECONDS - R_UP)) s, and R holds the partition still"
else
  ko "cut: fetch errors $errors, partitions held $held: $(grep -m1 "connector=3Acut_in.0: its work" "$S/R.log")"
fi
check "cut: the records before the batch stored" cut '
import json, sys
values = [json.loads(l)["text"] for l in sys.stdin]
assert values == ["r0", "r1"], values'
[ "$(stored seg_in seg)" = 3 ] && [ "$(stored cut_in cut)" = 2 ] \
  && ok "seg and cut: nothing committed past the batch, 3 and 2" || ko "committed: seg $(stored seg_in seg), cut $(stored cut_in cut)"
curl -sf "http://127.0.0.1:${PORT[R]}/dlq" > "$S/dlq-r.json"
python3 - "$S/dlq-r.json" <<'PY' && ok "one letter each: inside 3 to 4, seg 2 with its last offset unknown, cut 2 held at 2" || ko "the letters of phase 7: $(head -c 600 "$S/dlq-r.json")"
import json, sys
dead = json.load(open(sys.argv[1]))["dead_letters"]
def one(unit):
    letters = [l for l in dead if l.get("unit") == "connector:" + unit]
    assert len(letters) == 1, (unit, letters)
    return letters[0]["from"]
inside = one("inside_in")
assert (inside["first_offset"], inside["last_offset"]) == ("3", "4"), inside
seg = one("seg_in")
assert (seg["first_offset"], seg["last_offset"]) == ("2", "unknown: its CRC fails"), seg
cut = one("cut_in")
assert (cut["first_offset"], cut["last_offset"], cut["held_at"]) == ("2", "2", "2"), cut
PY
docker exec "$KNAME" pkill -f "transactional-id $P-cut" 2>/dev/null; wait "$TXN" 2>/dev/null
stop R

# the way on that the stop line gives: the key moved past the batch while
# the unit is stopped, then the unit started again
nats -s "$URL" kv put VEJAS_OFFSETS "kafka.connector=3Aseg_in.$P-seg.0" 5 > /dev/null || ko "seg: the key could not be moved"
start R "$RR" || exit 1
await_count seg 6 30 || ko "vx.kafka.seg after the key moved"
check "seg: once the key moved past the batch, the records after it stored" seg '
import json, sys
values = [json.loads(l)["text"] for l in sys.stdin]
assert values == ["r0", "r1", "r5", "r6", "r7", "r8"], values'
LAG=""
for _ in $(seq 20); do
  LAG=$(curl -sf --max-time 3 "http://127.0.0.1:${PORT[R]}/metrics" \
    | awk '$1 == "vejas_kafka_lag{unit=\"connector:seg_in\",partition=\"0\"}" { print $2 }')
  [ "$LAG" = 0 ] && break
  sleep 0.5
done
[ "$LAG" = 0 ] && ok "seg: vejas_kafka_lag 0" || ko "seg: lag ${LAG:-none}"
stop R

# ------------------------------- phase 8: the probe, and the topology
echo "== phase 8: the probe of a unit, and the topology of two instances"
RPR=$S/p
probe() { # instance file: what POST /connectors/test answers, as `ok <detail>` or `failed <detail>`
  curl -s -m 60 -X POST "http://127.0.0.1:${PORT[$1]}/connectors/test" -H 'Content-Type: application/json' \
    -d "{\"file\":\"$2\"}" | python3 -c 'import json, sys
v = json.load(sys.stdin)
print(("ok " if v.get("ok") else "failed ") + str(v.get("detail")))'
}
topic probed 4
many probed 40 none --repeating-keys 8
plain probed probed | unit "$RPR" probed_in
# units no instance runs, their package not enabled: the probe still reads them
I=$RPR/packages/idle
mkdir -p "$I"
echo 'ENABLED = false' > "$I/package.vjs"
topic aged 1
many aged 10 none
printf '{"partitions":[{"topic":"%s-aged","partition":0,"offset":6}],"version":1}' "$P" \
  | docker exec -i "$KNAME" sh -c 'cat > /tmp/vejas-e2e-delete.json'
k kafka-delete-records.sh $BS --offset-json-file /tmp/vejas-e2e-delete.json 2>&1 | quiet > /dev/null
topic short 1
many short 3 none
plain aged aged | unit "$I" aged
plain short short | unit "$I" short
plain probed fresh | unit "$I" fresh
plain absent absent | unit "$I" absent
unit "$I" wrong <<V
BROKERS = "$KAFKA_SASL_PLAINTEXT"
SECURITY = "SASL_PLAINTEXT"
SASL_MECHANISM = "SCRAM-SHA-256"
USERNAME = "alice"
PASSWORD = secret("kafka/wrong")
TOPIC = "$P-probed"
SUBJECT = "kafka.wrong"
V
# nothing listens on port 1, which no program takes by chance
printf 'BROKERS = "127.0.0.1:1"\nTOPIC = "%s-probed"\nSUBJECT = "kafka.nowhere"\n' "$P" | unit "$I" nowhere
nats -s "$URL" kv put VEJAS_OFFSETS "kafka.connector=3Aidle=3Aaged.$P-aged.0" 2 > /dev/null || ko "aged: no offset stored"
nats -s "$URL" kv put VEJAS_OFFSETS "kafka.connector=3Aidle=3Ashort.$P-short.0" 9 > /dev/null || ko "short: no offset stored"
start P1 "$RPR" || exit 1
start P2 "$RPR" || exit 1
for _ in $(seq 60); do
  [ "$(metric P1 vejas_kafka_partitions_held probed_in)" = 2 ] && [ "$(metric P2 vejas_kafka_partitions_held probed_in)" = 2 ] && break
  sleep 0.5
done
await_count probed 40 40 || ko "vx.kafka.probed"
# a unit that runs, once its commits caught up
for _ in $(seq 30); do
  HEALTHY=$(probe P1 connectors/probed_in.vjs)
  [ "$(grep -o ' 0 behind' <<< "$HEALTHY" | wc -l)" = 4 ] && break
  sleep 0.5
done
if out=$(python3 -c '
import re, sys
said, topic = sys.argv[1], sys.argv[2]
assert said.startswith("ok ") and f"topic {topic}, 4 partitions. " in said, said
parts = re.findall(r"Partition (\d): offset (\d+) committed, within the log \(start 0, high watermark (\d+)\), 0 behind", said)
assert [p for p, _, _ in parts] == ["0", "1", "2", "3"], said
assert all(at == hw for _, at, hw in parts) and sum(int(at) for _, at, _ in parts) == 40, said
' "$HEALTHY" "$P-probed" 2>&1); then ok "a running unit: its 4 partitions within the log, 40 records, none behind"; else ko "probed_in: $out"; fi
AGED=$(probe P1 packages/idle/connectors/aged.vjs)
matches -E "^ok .*Partition 0: offset 2 committed, below the log start 6: 4 records lost to retention$" <<< "$AGED" \
  && ok "retention: offset 2 below the log start 6, 4 records lost" || ko "aged: $AGED"
SHORT=$(probe P1 packages/idle/connectors/short.vjs)
matches -E "^ok .*Partition 0: offset 9 committed, past the high watermark 3: .* again at 0$" <<< "$SHORT" \
  && ok "past the end: offset 9 past the high watermark 3" || ko "short: $SHORT"
FRESH=$(probe P1 packages/idle/connectors/fresh.vjs)
[ "$(grep -o 'not committed yet' <<< "$FRESH" | wc -l)" = 4 ] && matches '^ok ' <<< "$FRESH" \
  && ok "a unit that never ran: 4 partitions not committed yet" || ko "fresh: $FRESH"
SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ); T=$SECONDS
WRONG=$(probe P1 packages/idle/connectors/wrong.vjs)
TOOK=$((SECONDS - T)); sleep 1
REFUSED=$(docker logs --since "$SINCE" "$KNAME" 2>&1 | grep -c "Failed authentication" || true)
if matches '^failed .* refused the login: ' <<< "$WRONG" && [ "$(grep -o 'refused the login' <<< "$WRONG" | wc -l)" = 1 ] \
  && [ "$REFUSED" = 1 ] && [ "$TOOK" -lt 10 ]; then
  ok "a wrong password: said once, one login the broker refused, in $TOOK s"
else
  ko "wrong: $WRONG; the broker refused $REFUSED logins; $TOOK s"
fi
ABSENT=$(probe P1 packages/idle/connectors/absent.vjs)
matches "^failed topic $P-absent does not exist" <<< "$ABSENT" && ok "a missing topic: said" || ko "absent: $ABSENT"
NOWHERE=$(probe P1 packages/idle/connectors/nowhere.vjs)
matches -E '^failed no connection to 127\.0\.0\.1:[0-9]+' <<< "$NOWHERE" && ok "a broker that does not answer: said" || ko "nowhere: $NOWHERE"
KEYS=$(nats -s "$URL" kv ls VEJAS_OFFSETS 2>/dev/null | grep -c "idle" || true)
LEASES=$(nats -s "$URL" kv ls VEJAS_LEASES 2>/dev/null | grep -c "idle" || true)
MADE=$(k kafka-topics.sh $BS --list 2>/dev/null | grep -c -x "$P-absent" || true)
[ "$KEYS" = 2 ] && [ "$LEASES" = 0 ] && [ "$MADE" = 0 ] && ok "the probes wrote nothing: no commit, no lease, no topic" \
  || ko "the probes wrote: $KEYS offset keys of the idle units, not 2; $LEASES lease keys; topic made $MADE"
echo "  the probe's answers, for information:"
for said in "$HEALTHY" "$AGED" "$SHORT" "$FRESH" "$WRONG" "$ABSENT" "$NOWHERE"; do echo "    $said"; done
# the topology: each instance names the holder of every partition, and the
# lag of those it holds
curl -sf --max-time 3 "http://127.0.0.1:${PORT[P1]}/topology" > "$S/topo.P1"
curl -sf --max-time 3 "http://127.0.0.1:${PORT[P2]}/topology" > "$S/topo.P2"
if out=$(python3 -c '
import json, sys
views = {}
for name, path in (("P1", sys.argv[2]), ("P2", sys.argv[3])):
    unit = next(u for u in json.load(open(path))["connectors"] if u["name"] == "connector:probed_in")
    k = unit["kafka"]
    assert k["topic"] == sys.argv[1] and k["instance"] == name, k
    assert [p["partition"] for p in k["partitions"]] == [0, 1, 2, 3], k
    for p in k["partitions"]:
        assert ("lag" in p) == (p["holder"] == name) and p.get("lag", 0) == 0, (name, p)
    views[name] = [p["holder"] for p in k["partitions"]]
assert views["P1"] == views["P2"] and sorted(views["P1"]) == ["P1", "P1", "P2", "P2"], views
print(" ".join(f"{part} on {holder}" for part, holder in enumerate(views["P1"])))
' "$P-probed" "$S/topo.P1" "$S/topo.P2" 2>&1); then ok "the topology on both instances: the topic, $out, lag 0 where held"; else ko "topology: $out"; fi
stop P1; stop P2

# a bus no unit ever ran on: VEJAS_OFFSETS is not there yet, and the probe,
# which only opens it, does not make it
nats-server -js -sd "$S/nats3" -a 127.0.0.1 -p -1 > "$S/nats3.out" 2>&1 & NP3=$!
NPORT3=$(port_of "$S/nats3.out" "$NP3") || { ko "the third nats-server never said its port"; exit 1; }
URL3=nats://127.0.0.1:$NPORT3
RN=$S/n
mkdir -p "$RN/packages/idle"
echo 'ENABLED = false' > "$RN/packages/idle/package.vjs"
plain probed fresh | unit "$RN/packages/idle" fresh
BUS_URL=$URL3 start N "$RN" || exit 1
NEW=$(probe N packages/idle/connectors/fresh.vjs)
[ "$(grep -o 'not committed yet' <<< "$NEW" | wc -l)" = 4 ] && matches '^ok ' <<< "$NEW" \
  && ok "a bus with no VEJAS_OFFSETS: 4 partitions not committed yet" || ko "a new bus: $NEW"
if STREAMS=$(nats -s "$URL3" stream ls --names 2>&1) && ! matches -x KV_VEJAS_OFFSETS <<< "$STREAMS"; then
  ok "a new bus: the probe made no VEJAS_OFFSETS"
else
  ko "a new bus: its streams are $(tr '\n' ' ' <<< "$STREAMS")"
fi
stop N

# ------------------------- phase 9: the kcat route, one partition a manifest
echo "== phase 9: kcat through the exec driver, and a command that would read several partitions under one offset"
GUARD=$PWD/docs/examples/kafka-kerberos/kcat-source.sh
if ! command -v kcat > /dev/null; then
  ko "kcat is not installed: the kcat route of docs/examples/kafka-kerberos is not checked"
else
  RK=$S/kc
  mkdir -p "$RK/connectors"
  # IPv4: the broker listens on 127.0.0.1, a runner resolves localhost to ::1
  # first, and kcat takes that refusal for all brokers down and stops
  KB="-b $KAFKA_PLAINTEXT -X broker.address.family=v4"
  # `exec`, as the example writes it: no shell waits on kcat
  kcat_unit() { # name topic subject [kcat flag ...]
    local name=$1 t=$2 subject=$3; shift 3
    cat > "$RK/connectors/$name.vjs" << V
# connector: $name
driver "exec-stream-source"
CMD = "exec $GUARD kcat -C -u -q -J $KB -t $P-$t $* -o \$OFFSET"
SUBJECT = "kafka.$subject"
OFFSET_KV = "$P-$name"
OFFSET_START = "beginning"
RESTART_SECS = 1
V
  }
  # 3, 4 and 5 records in partitions 0, 1 and 2; 4 in the topic of one
  topic kc3 3
  topic kc1 1
  for part in 0 1 2; do
    seq 1 $((part + 3)) | sed "s/.*/{\"partition\":$part,\"n\":&}/" | kcat -P $KB -t "$P-kc3" -p "$part"
  done
  seq 1 4 | sed 's/.*/{"n":&}/' | kcat -P $KB -t "$P-kc1"
  kcat_unit kc_all kc3 kcat.all
  kcat_unit kc_p1 kc3 kcat.p1 -p 1
  kcat_unit kc_one kc1 kcat.one
  kcat_unit kc_neg kc3 kcat.neg -p -1
  start K "$RK" || exit 1
  await_count kcat.p1 4 30 && ok "-p 1: the 4 records of partition 1" || ko "-p 1: $(count kcat.p1) records"
  await_count kcat.one 4 30 && ok "a topic of one partition, no -p: its 4 records" || ko "one partition: $(count kcat.one) records"
  REFUSAL="kcat-source.sh: refused: topic $P-kc3 has 3 partitions and the command pins none with -p."
  for _ in $(seq 40); do [ "$(grep -c -F "$REFUSAL" "$S/K.log")" -ge 2 ] && break; sleep 0.5; done
  SAID=$(grep -c -F "$REFUSAL" "$S/K.log")
  [ "$SAID" -ge 2 ] && ok "no -p on a topic of 3 partitions: refused, and said again at each start ($SAID times)" \
    || ko "no -p on 3 partitions: the refusal said $SAID times"
  for _ in $(seq 20); do
    [ "$(nats -s "$URL" kv get VEJAS_OFFSETS "$P-kc_p1" --raw 2>/dev/null)" = 4 ] \
      && [ "$(nats -s "$URL" kv get VEJAS_OFFSETS "$P-kc_one" --raw 2>/dev/null)" = 4 ] && break
    sleep 0.5
  done
  P1=$(nats -s "$URL" kv get VEJAS_OFFSETS "$P-kc_p1" --raw 2>/dev/null || echo none)
  ONE=$(nats -s "$URL" kv get VEJAS_OFFSETS "$P-kc_one" --raw 2>/dev/null || echo none)
  ALL=$(nats -s "$URL" kv get VEJAS_OFFSETS "$P-kc_all" --raw 2>/dev/null || echo none)
  [ "$(count kcat.all)" = 0 ] && [ "$ALL" = none ] && [ "$P1" = 4 ] && [ "$ONE" = 4 ] \
    && ok "the refused unit put nothing on the bus and committed nothing; the others committed 4" \
    || ko "on the bus from the refused unit: $(count kcat.all); committed: refused $ALL, -p 1 $P1, one partition $ONE"
  NEG="kcat-source.sh: refused: -p -1 names no partition"
  for _ in $(seq 20); do grep -q -F "$NEG" "$S/K.log" && break; sleep 0.5; done
  if grep -q -F "$NEG" "$S/K.log" && [ "$(count kcat.neg)" = 0 ]; then
    ok "-p -1, every partition under one offset: refused, nothing on the bus"
  else
    ko "-p -1: refusal said $(grep -c -F "$NEG" "$S/K.log") times, $(count kcat.neg) records on the bus"
  fi
  echo "  the refusal, for information: $(grep -m1 -F "$REFUSAL" "$S/K.log")"
  stop K
  LEFT=$(pgrep -f "kcat .* -t $P-kc" | wc -l)
  [ "$LEFT" = 0 ] && ok "no kcat left once the runtime stopped" || ko "$LEFT kcat processes outlived the runtime"
fi

# ---------------------------------------------- phase 10: kafka-out writes
echo "== phase 10: kafka-out, from the bus to Kafka"
# messages to the bus, as JSON lines on stdin: {"s": subject, "h": [[name,
# value], ...], "t": text or "b64": bytes}, each stored before it returns
cat > "$S/pub.py" <<'PY'
import base64, json, socket, sys
sock = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=60)
f = sock.makefile("rb")
f.readline()
sock.sendall(b'CONNECT {"verbose":false,"pedantic":false,"headers":true,"no_responders":true}\r\nSUB _e2e_pub.* 1\r\n')
n, out = 0, []
for line in sys.stdin:
    m = json.loads(line)
    data = base64.b64decode(m["b64"]) if "b64" in m else m.get("t", "").encode()
    hdrs = b"NATS/1.0\r\n" + b"".join(("%s: %s\r\n" % (k, v)).encode() for k, v in m.get("h", [])) + b"\r\n"
    out.append(b"HPUB %s _e2e_pub.%d %d %d\r\n%s%s\r\n" % (m["s"].encode(), n, len(hdrs), len(hdrs) + len(data), hdrs, data))
    n += 1
    if len(out) >= 256:
        sock.sendall(b"".join(out))
        out = []
sock.sendall(b"".join(out))
acks = 0
while acks < n:
    line = f.readline()
    if not line:
        sys.exit("the server closed the connection")
    if line.startswith(b"PING"):
        sock.sendall(b"PONG\r\n")
    elif line.startswith(b"MSG "):
        answer = json.loads(f.read(int(line.split()[-1]) + 2)[:-2])
        if "error" in answer or answer.get("duplicate"):
            sys.exit("not stored: %s" % answer)
        acks += 1
    elif line.startswith(b"HMSG "):
        f.read(int(line.split()[-1]) + 2)
        sys.exit("no stream takes the subject")
    elif line.startswith(b"-ERR"):
        sys.exit(line.decode().strip())
PY
pub() { python3 "$S/pub.py" "$NPORT"; }
# n messages on vx.kafka.<subject>: keys k0 to k<keys-1> in turn (none
# when keys is 0), the value {"n":i}, the id <run>-<name>-<i>
series() { # subject name n keys
  python3 -c 'import json, sys
s, name, n, keys = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
for i in range(n):
    h = [["Nats-Msg-Id", "%s-%d" % (name, i)]]
    if keys:
        h.append(["Vejas-Key", "k%d" % (i % keys)])
    print(json.dumps({"s": "vx.kafka." + s, "h": h, "t": "{\"n\":%d}" % i}))' "$1" "$P-$2" "$3" "$4" | pub
}
# the records of $P-topic, one JSON line each, as kcat gives them: the
# partition, the offset, the key, the headers as a list, the value
kread() { kcat -C -e -q -J -b "$KAFKA_PLAINTEXT" -X broker.address.family=v4 -t "$P-$1" 2>/dev/null; }
# the records the topic holds: its partitions' high watermarks, summed
written() { k kafka-get-offsets.sh $BS --topic "$P-$1" 2>/dev/null | awk -F: '{ s += $3 } END { print s + 0 }'; }
await_written() { # topic n seconds
  local deadline=$((SECONDS + $3)) w=0
  while [ "$SECONDS" -lt "$deadline" ]; do
    w=$(written "$1"); [ "$w" -ge "$2" ] && return 0
    sleep 0.5
  done
  echo "    $P-$1: $w records, not $2, after $3 s" >&2
  return 1
}
# the durable of a unit, as `nats consumer info` gives it: pending, in hand
consumer() { nats -s "$URL" consumer info VEJAS "connector_$1" --json 2>/dev/null \
  | python3 -c 'import json, sys
try: c = json.load(sys.stdin); print(c["num_pending"], c["num_ack_pending"], c["delivered"]["consumer_seq"])
except Exception: print("none")'; }
await_settled() { # unit seconds: nothing pending, nothing in hand
  local deadline=$((SECONDS + $2))
  while [ "$SECONDS" -lt "$deadline" ]; do
    case "$(consumer "$1")" in "0 0 "*) return 0 ;; esac
    sleep 0.5
  done
  echo "    connector_$1: $(consumer "$1") (pending, in hand, delivered)" >&2
  return 1
}
out_plain() { printf 'BROKERS = "%s"\nTOPIC = "%s-%s"\nSUBJECT = "kafka.%s"\n' "$KAFKA_PLAINTEXT" "$P" "$1" "$2"; }

if ! command -v kcat > /dev/null; then
  ko "kcat is not installed: phase 10 reads the records kafka-out wrote with it"
else
  RO=$S/o
  topic out 3
  topic keys 7
  topic slow 3
  topic toobig 1 max.message.bytes=10000
  # the 10a round trip: kafka-out writes, kafka-in reads it back
  out_plain out out.rt | DRIVER=kafka-out unit "$RO" out_rt
  plain out out.back | unit "$RO" back_rt
  out_plain keys out.keys | DRIVER=kafka-out unit "$RO" out_keys
  { out_plain slow out.slow; echo 'BATCH = 50'; } | DRIVER=kafka-out unit "$RO" out_slow
  out_plain toobig out.big | DRIVER=kafka-out unit "$RO" out_big
  out_plain nope out.nope | DRIVER=kafka-out unit "$RO" out_nope
  DRIVER=kafka-out unit "$RO" out_wrong <<V
BROKERS = "$KAFKA_SASL_PLAINTEXT"
SECURITY = "SASL_PLAINTEXT"
SASL_MECHANISM = "SCRAM-SHA-256"
USERNAME = "alice"
PASSWORD = secret("kafka/wrong")
TOPIC = "$P-out"
SUBJECT = "kafka.out.wrong"
V
  SINCE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  T1=$(now_ms)
  VEJAS_ACK_WAIT_SECS=2 start O "$RO" || exit 1
  TP=(00-4bf92f3577b34da6a3ce929d0e0e0a01-00f067aa0ba902b7-01 00-4bf92f3577b34da6a3ce929d0e0e0a02-00f067aa0ba902b7-01
      00-4bf92f3577b34da6a3ce929d0e0e0a03-00f067aa0ba902b7-01 00-4bf92f3577b34da6a3ce929d0e0e0a04-00f067aa0ba902b7-01)
  python3 - "$P" "${TP[@]}" <<'PY' | pub
import base64, json, sys
run, tp = sys.argv[1], sys.argv[2:]
rows = [
    # a key ("21" goes to partition 0 of 3), a header named twice, a time, UTF-8
    ("21", [["eventType", "login"], ["eventType", "audit"], ["src", "e2e"], ["Vejas-Time", "1764000000123"]], "{\"n\":1,\"name\":\"Zoë\"}".encode()),
    # "a" goes to partition 1: every byte value
    ("a", [["Vejas-Time", "1764000000124"]], bytes(range(256))),
    # no key, no time
    (None, [], b"{\"n\":3}"),
    # "ab" goes to partition 2: an empty payload
    ("ab", [["Vejas-Time", "1764000000126"]], b""),
]
for i, (key, h, data) in enumerate(rows):
    h = h + [["Nats-Msg-Id", "%s-rt-%d" % (run, i)], ["traceparent", tp[i]]]
    if i == 0:
        h.append(["tracestate", "vendor=1"])
    if key:
        h.append(["Vejas-Key", key])
    print(json.dumps({"s": "vx.kafka.out.rt", "h": h, "b64": base64.b64encode(data).decode()}))
PY
  await_count out.back 4 60 || ko "vx.kafka.out.back: the round trip"
  check "the round trip, kafka-out then kafka-in: key, a header named twice, time, bytes, trace" out.back '
import base64, json, sys
t1 = int(sys.argv[1])
rows = sorted((json.loads(l) for l in sys.stdin), key=lambda r: r["seq"])
byid = {}
for r in rows:
    h = r["headers"]
    one = dict(h)
    tid = one["traceparent"].split("-")[1]
    byid[tid[-2:]] = (one, h, base64.b64decode(r["b64"]))
assert sorted(byid) == ["01", "02", "03", "04"], sorted(byid)
one, h, data = byid["01"]
assert one["Vejas-Key"] == "21" and [v for k, v in h if k == "eventType"] == ["login", "audit"] and one["src"] == "e2e", h
assert one["Vejas-Time"] == "1764000000123" and data.decode() == "{\"n\":1,\"name\":\"Zoë\"}", (one, data)
one, h, data = byid["02"]
assert one["Vejas-Key"] == "a" and one["Vejas-Time"] == "1764000000124" and data == bytes(range(256)), (one, len(data))
one, h, data = byid["03"]
assert "Vejas-Key" not in one and t1 - 5000 <= int(one["Vejas-Time"]) <= t1 + 600000 and data == b"{\"n\":3}", one
one, h, data = byid["04"]
assert one["Vejas-Key"] == "ab" and one["Vejas-Time"] == "1764000000126" and data == b"", (one, data)
assert not any(k.startswith("Vejas-Emit") for r in byid.values() for k, _ in r[1]), "the emit id came back on the bus"
' "$T1"
  kread out > "$S/out.jsonl"
  python3 - "$S/out.jsonl" "$P" <<'PY' && ok "in Kafka: each key on the Java client's partition, the emit id, the trace, the time" || ko "the records kafka-out wrote: $(head -c 600 "$S/out.jsonl")"
import json, sys
run = sys.argv[2]
rows = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8", errors="replace")]
assert len(rows) == 4, len(rows)
for r in rows:
    h = r["headers"] or []
    pairs = list(zip(h[0::2], h[1::2]))
    one = dict(pairs)
    i = int(one["Vejas-Emit-Id"].rsplit("-", 1)[1])
    assert one["Vejas-Emit-Id"] == "%s-rt-%d" % (run, i), one
    assert one["traceparent"].split("-")[1] == "4bf92f3577b34da6a3ce929d0e0e0a%02d" % (i + 1), one
    assert one["traceparent"].split("-")[2] != "00f067aa0ba902b7", "the sink's own span is the parent"
    assert ("tracestate" in one) == (i == 0) and one.get("tracestate", "vendor=1") == "vendor=1", one
    want = {0: ("21", 0, 1764000000123), 1: ("a", 1, 1764000000124), 3: ("ab", 2, 1764000000126)}.get(i)
    if want:
        assert (r["key"], r["partition"], r["ts"]) == want, (r["key"], r["partition"], r["ts"], want)
    else:
        assert r["key"] is None, r
    names = [k for k, _ in pairs]
    if i == 0:
        assert names == ["eventType", "eventType", "src", "Vejas-Emit-Id", "traceparent", "tracestate"], names
        assert [v for k, v in pairs if k == "eventType"] == ["login", "audit"], pairs
    else:
        assert names == ["Vejas-Emit-Id", "traceparent"], names
PY
  events O out_rt | matches "$P-out/[0-9]@[0-9]* · no time: the time of the produce" && ok "the hop of the message with no time says the time is the produce's" \
    || ko "no hop says the time is the produce's: $(events O out_rt | head -c 400)"
  curl -sf --max-time 3 "http://127.0.0.1:${PORT[O]}/topology" > "$S/topo.O"
  python3 -c 'import json, sys
units = {c["name"]: c for c in json.load(open(sys.argv[1]))["connectors"]}
assert units["connector:out_rt"]["kafka"] == {"topic": sys.argv[2] + "-out"}, units["connector:out_rt"]' "$S/topo.O" "$P" \
    && ok "the topology shows the topic" || ko "topology: $(head -c 400 "$S/topo.O")"
  [ "$(metric O vejas_kafka_records_out_total out_rt)" = 4 ] && ok "vejas_kafka_records_out_total 4" \
    || ko "records out: $(metric O vejas_kafka_records_out_total out_rt)"

  # the Java client's partitioner: the broker's console producer and
  # kafka-out write the same 40 keys to a topic of 7 partitions
  for n in $(seq 0 39); do printf 'src:java\tkey-%s|java\n' "$n"; done | produce keys none
  python3 -c 'import json, sys
for n in range(40):
    print(json.dumps({"s": "vx.kafka.out.keys", "h": [["Vejas-Key", "key-%d" % n], ["Nats-Msg-Id", "%s-keys-%d" % (sys.argv[1], n)]], "t": "vejas"}))' "$P" | pub
  await_written keys 80 60 || ko "$P-keys: the 80 records"
  kread keys | python3 -c 'import json, sys
where = {}
for l in sys.stdin:
    r = json.loads(l)
    where.setdefault(r["key"], {})[r["payload"]] = r["partition"]
assert len(where) == 40, len(where)
odd = {k: v for k, v in where.items() if v.get("java") != v.get("vejas")}
assert not odd, odd
print(len({v["java"] for v in where.values()}), "partitions")' > "$S/keys.out" 2>&1 \
    && ok "40 keys: each where the Java producer put it, across $(cat "$S/keys.out")" || ko "the partitions of the keys: $(cat "$S/keys.out")"

  # a broker that throttles the produce: a quota of 4 kB/s on the unit's
  # client. A throttled answer still says the records are written, so each
  # record is written once, however long the broker has the client wait
  k kafka-configs.sh $BS --alter --entity-type clients --entity-name vejas-connector-out_slow \
    --add-config producer_byte_rate=4000 2>&1 | quiet > /dev/null
  T2=$SECONDS
  python3 -c 'import base64, json, os, sys
for i in range(200):
    t = json.dumps({"n": i, "pad": base64.b64encode(os.urandom(330)).decode()})
    print(json.dumps({"s": "vx.kafka.out.slow", "h": [["Vejas-Key", "k%d" % (i % 8)], ["Nats-Msg-Id", "%s-slow-%d" % (sys.argv[1], i)]], "t": t}))' "$P" | pub
  await_settled out_slow 120 || ko "out_slow under the quota"
  SLOWED=$((SECONDS - T2))
  kread slow | python3 -c 'import json, sys
seen = {}
for l in sys.stdin:
    r = json.loads(l)
    seen.setdefault(r["key"], []).append(json.loads(r["payload"])["n"])
ns = sorted(n for v in seen.values() for n in v)
assert ns == list(range(200)), "%d records for 200 messages, %d of them distinct" % (len(ns), len(set(ns)))
for k, v in seen.items():
    assert v == sorted(v), (k, v[:20])
' > "$S/slow.out" 2>&1 && [ "$SLOWED" -ge 4 ] \
    && ok "a throttled produce: 200 records in $SLOWED s, each once, each key in order" \
    || ko "under a quota, in $SLOWED s: $(cat "$S/slow.out")"
  k kafka-configs.sh $BS --alter --entity-type clients --entity-name vejas-connector-out_slow \
    --delete-config producer_byte_rate 2>&1 | quiet > /dev/null

  # a record the topic refuses for good, between two it takes
  python3 -c 'import base64, json, os, sys
s = "vx.kafka.out.big"
big = base64.b64encode(os.urandom(15000)).decode()
for i, t in enumerate(["before", big, "after"]):
    print(json.dumps({"s": s, "h": [["Nats-Msg-Id", "%s-big-%d" % (sys.argv[1], i)]], "t": t}))
open(sys.argv[2], "w").write(big[:40])' "$P" "$S/big.head" | pub
  await_written toobig 2 60 && await_settled out_big 30 || ko "$P-toobig: the records around the refused one"
  [ "$(kread toobig | python3 -c 'import json, sys; print(" ".join(json.loads(l)["payload"] for l in sys.stdin))')" = "before after" ] \
    && ok "the records around it are written, in order" || ko "$P-toobig holds: $(kread toobig | head -c 300)"
  curl -sf "http://127.0.0.1:${PORT[O]}/dlq" > "$S/dlq-out.json"
  python3 - "$S/dlq-out.json" <<'PY' && ok "the record too large is a dead letter with the broker's reason, its message acked" || ko "the letter: $(head -c 600 "$S/dlq-out.json")"
import json, sys
letters = [l for l in json.load(open(sys.argv[1]))["dead_letters"] if l.get("unit") == "connector:out_big"]
assert len(letters) == 1, letters
text = json.dumps(letters[0])
assert "refused the record for good" in text and "MessageTooLarge" in text, text[:600]
PY
  grep -q -F "$(cat "$S/big.head")" "$S/O.log" && ko "the refused record's payload is in the log" || ok "no payload of it in the log"
  [ "$(metric O vejas_kafka_records_refused_total out_big)" = 1 ] && ok "vejas_kafka_records_refused_total 1" \
    || ko "refused: $(metric O vejas_kafka_records_refused_total out_big)"

  # a missing topic: the unit says why at each start and creates none; once
  # the topic is there, what waited on the bus is written
  series out.nope nope 3 0
  NOPE="topic $P-nope does not exist: kafka-out creates no topic, and starts once it is there"
  for _ in $(seq 40); do [ "$(grep -c -F "$NOPE" "$S/O.log")" -ge 2 ] && break; sleep 0.5; done
  if [ "$(grep -c -F "$NOPE" "$S/O.log")" -ge 2 ] && ! k kafka-topics.sh $BS --list 2>/dev/null | matches -x "$P-nope"; then
    ok "a missing topic: said at each start ($(grep -c -F "$NOPE" "$S/O.log") times), and not created"
  else
    ko "a missing topic: said $(grep -c -F "$NOPE" "$S/O.log") times, listed: $(k kafka-topics.sh $BS --list 2>/dev/null | grep -c "$P-nope")"
  fi
  topic nope 1
  await_written nope 3 60 && ok "once the topic is there, the 3 messages that waited are written" || ko "$P-nope after it was made"

  # a wrong password: each start refused, said once, no retries in between
  sleep 10
  # read in this order, each count at least the one before: a start between
  # two reads adds one
  AUTH=$(metric O vejas_kafka_auth_errors_total out_wrong)
  TRIES=$(grep -c "connector connector:out_wrong: .*refused the login" "$S/O.log")
  REFUSALS=$(docker logs --since "$SINCE" "$KNAME" 2>&1 | grep -c "Failed authentication")
  if [ "$TRIES" -ge 2 ] && [ "${AUTH:-0}" -ge $((TRIES - 1)) ] && [ "${AUTH:-0}" -le "$TRIES" ] \
    && [ "$REFUSALS" -ge "$TRIES" ] && [ "$REFUSALS" -le $((TRIES + 2)) ]; then
    ok "a wrong password: $TRIES starts refused, each said once, vejas_kafka_auth_errors_total $AUTH, $REFUSALS logins refused by the broker"
  else
    ko "a wrong password: $TRIES starts, auth errors ${AUTH:-none}, $REFUSALS logins refused by the broker"
  fi
  grep -m1 "connector connector:out_wrong: " "$S/O.log" | sed 's/^/    /'
  WROTE=$(written out)
  OUTP=$(probe O connectors/out_rt.vjs)
  case "$OUTP" in "ok $KAFKA_PLAINTEXT (Plaintext): topic $P-out, 3 partitions."*) ok "the probe: $OUTP" ;; *) ko "the probe: $OUTP" ;; esac
  WPROBE=$(probe O connectors/out_wrong.vjs)
  [ "$(printf '%s' "$WPROBE" | grep -o "refused the login" | wc -l)" = 1 ] && case "$WPROBE" in failed*) true ;; *) false ;; esac \
    && ok "the probe says a wrong password once" || ko "the probe of a wrong password: $WPROBE"
  [ "$(written out)" = "$WROTE" ] && ok "the probes wrote nothing" || ko "the probes wrote: $WROTE then $(written out)"
  stop O
  if grep -E -q "$NEVER" "$S/O.log"; then ko "a secret is in kafka-out's log"; else ok "no secret in kafka-out's log"; fi

  # a kill -9 in the middle of a stream: no gap, and copies of what was in
  # hand only, each with the id of its message
  topic kill 3
  RX=$S/x
  { out_plain kill out.kill; echo 'BATCH = 200'; } | DRIVER=kafka-out unit "$RX" out_kill
  # the sink ran before: it reads what was published since, where a sink that
  # is new on the bus reads what comes from its start on
  nats -s "$URL" consumer add VEJAS connector_out_kill --filter vx.kafka.out.kill --pull --deliver all --ack explicit --defaults > /dev/null \
    || ko "no durable connector_out_kill"
  series out.kill kill 20000 16
  VEJAS_ACK_WAIT_SECS=2 start X "$RX" || exit 1
  for _ in $(seq 240); do
    [ "$(metric X vejas_kafka_records_out_total out_kill)" -ge 4000 ] 2>/dev/null && break
    sleep 0.25
  done
  kill9 X
  KILLED=$(written kill)
  echo "  killed X: $KILLED records written"
  [ "$KILLED" -ge 4000 ] && [ "$KILLED" -lt 20000 ] || ko "X was not killed in the middle of the stream"
  VEJAS_ACK_WAIT_SECS=2 start X "$RX" || exit 1
  await_settled out_kill 120 || ko "out_kill after the restart"
  kread kill | python3 -c 'import json, sys
seen = {}
for l in sys.stdin:
    r = json.loads(l)
    h = r["headers"]
    one = dict(zip(h[0::2], h[1::2]))
    n = json.loads(r["payload"])["n"]
    assert one["Vejas-Emit-Id"].endswith("-kill-%d" % n), one
    seen[n] = seen.get(n, 0) + 1
assert sorted(seen) == list(range(20000)), "gaps: %d of 20000" % len(seen)
copies = sum(seen.values()) - 20000
assert copies <= 200, "%d copies, more than a batch" % copies
print(copies)' > "$S/kill.out" 2>&1 && ok "20,000 messages, no gap, $(cat "$S/kill.out") copies of what was in hand, each with its message's id" \
    || ko "after the kill: $(cat "$S/kill.out")"
  stop X

  # two instances share the subject: each message written once, by one
  topic shared-out 3
  RY=$S/y
  out_plain shared-out out.shared | DRIVER=kafka-out unit "$RY" out_shared
  start Y1 "$RY" || exit 1
  start Y2 "$RY" || exit 1
  series out.shared shared 4000 16
  await_settled out_shared 120 || ko "out_shared"
  Y1N=$(metric Y1 vejas_kafka_records_out_total out_shared); Y2N=$(metric Y2 vejas_kafka_records_out_total out_shared)
  kread shared-out | python3 -c 'import json, sys
ns = sorted(json.loads(json.loads(l)["payload"])["n"] for l in sys.stdin)
assert ns == list(range(4000)), "%d records" % len(ns)' > "$S/shared.out" 2>&1 \
    && [ "${Y1N:-0}" -gt 0 ] && [ "${Y2N:-0}" -gt 0 ] && [ $((Y1N + Y2N)) = 4000 ] \
    && ok "two instances: 4,000 records, each once, $Y1N written by one and $Y2N by the other" \
    || ko "two instances: $(cat "$S/shared.out"), $Y1N and $Y2N"
  stop Y1; stop Y2

  # partitions added to the topic: once the unit reads the metadata again,
  # 30 s at most, the messages with no key turn over all of them
  topic grow-out 1
  RG=$S/g
  out_plain grow-out out.grow | DRIVER=kafka-out unit "$RG" out_grow
  start G "$RG" || exit 1
  G0=$SECONDS
  series out.grow grow 3 0
  await_written grow-out 3 30 || ko "$P-grow-out before it grows"
  k kafka-topics.sh $BS --alter --topic "$P-grow-out" --partitions 3 2>&1 | quiet > /dev/null
  # the metadata is read again before a batch, once 30 s have passed
  while [ $((SECONDS - G0)) -lt 32 ]; do sleep 1; done
  for i in $(seq 0 8); do series out.grow "grown-$i" 1 0; sleep 0.3; done
  await_written grow-out 12 30 || ko "$P-grow-out once it grew"
  GROWN=$(k kafka-get-offsets.sh $BS --topic "$P-grow-out" 2>/dev/null | sort | awk -F: '{ printf "%s ", $3 }')
  if grep -q -F "kafka-out topic $P-grow-out: 3 partitions now, 1 before" "$S/G.log" && [ "$(echo "$GROWN" | awk '$2 > 0 && $3 > 0')" ]; then
    ok "partitions added are found and written to: $GROWN(records by partition)"
  else
    ko "partitions added: $GROWN; $(grep -m1 "partitions now" "$S/G.log")"
  fi
  stop G

  # a topic deleted under the sink: it says so and fails, the messages it
  # held are not acked, and once the topic is back they are written
  topic gone 1
  RD=$S/d
  out_plain gone out.gone | DRIVER=kafka-out unit "$RD" out_gone
  start D "$RD" || exit 1
  series out.gone gone 5 0
  await_written gone 5 30 || ko "$P-gone before it is deleted"
  k kafka-topics.sh $BS --delete --topic "$P-gone" 2>&1 | quiet > /dev/null
  for _ in $(seq 60); do k kafka-topics.sh $BS --list 2>/dev/null | matches -x "$P-gone" || break; sleep 0.5; done
  series out.gone after 50 0
  GONE="topic $P-gone is gone from the cluster: kafka-out creates no topic, and starts again once it is back"
  for _ in $(seq 60); do grep -q -F "$GONE" "$S/D.log" && break; sleep 0.5; done
  sleep 2
  for _ in $(seq 20); do topic gone 1; k kafka-topics.sh $BS --list 2>/dev/null | matches -x "$P-gone" && break; sleep 1; done
  await_written gone 50 90 && await_settled out_gone 30 || ko "$P-gone once it is back"
  kread gone | python3 -c 'import json, sys
ns = sorted(json.loads(json.loads(l)["payload"])["n"] for l in sys.stdin)
assert ns == list(range(50)), "%d records: %s" % (len(ns), ns[:60])' > "$S/gone.out" 2>&1 && grep -q -F "$GONE" "$S/D.log" \
    && ok "a topic deleted under the sink: said, and the 50 messages it held are written once the topic is back" \
    || ko "a topic deleted under the sink: $(cat "$S/gone.out"); $(grep -m1 "$P-gone" "$S/D.log")"
  stop D

  # a topic made again with fewer partitions while the unit is idle: the
  # unit says so and starts again on them, and each message is written once,
  # each key in order
  topic fewer 3
  RF=$S/f
  out_plain fewer out.fewer | DRIVER=kafka-out unit "$RF" out_fewer
  start F "$RF" || exit 1
  series out.fewer few 6 6
  await_written fewer 6 30 || ko "$P-fewer before it is made again"
  k kafka-topics.sh $BS --delete --topic "$P-fewer" 2>&1 | quiet > /dev/null
  for _ in $(seq 60); do k kafka-topics.sh $BS --list 2>/dev/null | matches -x "$P-fewer" || break; sleep 0.5; done
  for _ in $(seq 20); do topic fewer 1; k kafka-topics.sh $BS --list 2>/dev/null | matches -x "$P-fewer" && break; sleep 1; done
  series out.fewer fewer 30 6
  await_written fewer 30 90 && await_settled out_fewer 30 || ko "$P-fewer once it is made again"
  kread fewer | python3 -c 'import json, sys
seen = {}
for l in sys.stdin:
    r = json.loads(l)
    seen.setdefault(r["key"], []).append(json.loads(r["payload"])["n"])
ns = sorted(n for v in seen.values() for n in v)
assert ns == list(range(30)), "%d records: %s" % (len(ns), ns)
for k, v in seen.items():
    assert v == sorted(v), (k, v)' > "$S/fewer.out" 2>&1 && grep -q -F "topic $P-fewer went from 3 partitions to 1" "$S/F.log" \
    && ok "a topic made again with fewer partitions: said, the unit starts again on them, and the 30 messages are written, each key in order" \
    || ko "a topic made again with fewer partitions: $(cat "$S/fewer.out"); $(grep -m1 "partitions" "$S/F.log")"
  stop F

  # a topic that takes no write for now, as the sink's user has no right to:
  # the sink holds, and is seen to (ADR-0040); a person lets go of the first
  # message, and the others are written once the right is given
  topic ruled 1
  may() { k kafka-acls.sh $BS --add --allow-principal User:alice --operation "$1" --topic "$P-ruled" 2>&1 | quiet > /dev/null; }
  may Describe
  RI=$S/i
  DRIVER=kafka-out unit "$RI" out_ruled <<V
BROKERS = "$KAFKA_SASL_PLAINTEXT"
SECURITY = "SASL_PLAINTEXT"
SASL_MECHANISM = "SCRAM-SHA-256"
USERNAME = "alice"
PASSWORD = secret("kafka/password")
TOPIC = "$P-ruled"
SUBJECT = "kafka.out.ruled"
V
  start I "$RI" || exit 1
  series out.ruled ruled 3 0
  # its status, what it waits for, the messages behind the one it holds on
  hold_of() { curl -sf --max-time 5 "http://127.0.0.1:${PORT[I]}/topology" | python3 -c 'import json, sys
c = next(c for c in json.load(sys.stdin)["connectors"] if c["name"] == "connector:out_ruled")
h = c.get("hold") or {}
print(c["status"], h.get("service"), h.get("behind"), h.get("last_error"))'; }
  for _ in $(seq 120); do hold_of | matches '^held' && break; sleep 0.5; done
  HELD=$(hold_of)
  case "$HELD" in "held out_ruled 2 "*TopicAuthorizationFailed*) ok "a topic that takes no write: the sink says it holds: $HELD" ;; *) ko "the hold of out_ruled: $HELD" ;; esac
  RELEASED=$(curl -s --max-time 65 -X POST -H 'Content-Type: application/json' -d '{"unit":"connector:out_ruled"}' "http://127.0.0.1:${PORT[I]}/hold/release")
  may Write
  await_written ruled 2 60 && await_settled out_ruled 30 || ko "$P-ruled once it takes writes"
  curl -sf "http://127.0.0.1:${PORT[I]}/dlq" > "$S/dlq-ruled.json"
  if [ "$(kread ruled | python3 -c 'import json, sys; print([json.loads(json.loads(l)["payload"])["n"] for l in sys.stdin])')" = "[1, 2]" ] \
    && python3 -c 'import json, sys
letters = [l for l in json.load(open(sys.argv[1]))["dead_letters"] if l.get("unit") == "connector:out_ruled"]
assert len(letters) == 1 and json.loads(letters[0]["payload"]) == {"n": 0} and "released by a person" in letters[0]["last_error"], letters' "$S/dlq-ruled.json" \
    && hold_of | matches '^running'; then
    ok "released by a person, the first message is a dead letter; the two others are written, in order, once the topic takes them"
  else
    ko "after the release ($RELEASED): $(kread ruled | head -c 300), $(hold_of), $(head -c 600 "$S/dlq-ruled.json")"
  fi
  stop I
fi

# ------------------------- phase 11: the kcat sink of the Kerberos route
echo "== phase 11: the kcat sink example through exec-sink, and the bodies its guard refuses"
if ! command -v kcat > /dev/null || ! command -v jq > /dev/null; then
  ko "kcat or jq is not installed: the kcat sink of docs/examples/kafka-kerberos is not checked"
else
  RS=$S/ks
  mkdir -p "$RS/connectors"
  # the example's command as it is written, on the plaintext listener in
  # place of Kerberos, to the topic of phase 10's 40 keys
  python3 - docs/examples/kafka-kerberos/kafka_orders_out.vjs.example "$KAFKA_PLAINTEXT" "$P-keys" \
    "$PWD/docs/examples/kafka-kerberos/kcat-sink.sh" > "$S/ks.cmd" <<'PY' || ko "the example's command is not the one this phase rewrites: $(cat "$S/ks.cmd")"
import re, sys
path, broker, topic, guard = sys.argv[1:]
cmd = re.search(r'^CMD = .*$', open(path).read(), re.M).group(0)
for old, new in ((" /etc/vejas/kcat-sink.sh ", " %s " % guard),
                 (" -b broker-1.example.com:9093,broker-2.example.com:9093 ", " -b %s -X broker.address.family=v4 " % broker),
                 (" -t orders.enriched ", " -t %s " % topic)):
    if cmd.count(old) != 1:
        sys.exit(cmd)
    cmd = cmd.replace(old, new)
cmd, n = re.subn(r" -X (security\.protocol|sasl\.[a-z.]+|ssl\.[a-z.]+)=\S+", "", cmd)
if n != 6 or " -X partitioner=murmur2_random " not in cmd:
    sys.exit(cmd)
print(cmd)
PY
  { echo "# connector: kcat_keys"; echo 'driver "exec-sink"'; cat "$S/ks.cmd"
    echo 'OPTIONS = "key,headers"'; echo 'SUBJECT = "kafka.out.keys.kcat"'; } > "$RS/connectors/kcat_keys.vjs"
  start KS "$RS" || exit 1
  # the 40 keys with a header, then an empty body and a body of two lines
  python3 -c 'import json, sys
s = "vx.kafka.out.keys.kcat"
for n in range(40):
    print(json.dumps({"s": s, "h": [["Vejas-Key", "key-%d" % n], ["src", "kcat"], ["Nats-Msg-Id", "%s-kcat-%d" % (sys.argv[1], n)]], "t": "kcat"}))
print(json.dumps({"s": s, "h": [["Nats-Msg-Id", sys.argv[1] + "-kcat-empty"]], "t": ""}))
print(json.dumps({"s": s, "h": [["Nats-Msg-Id", sys.argv[1] + "-kcat-lines"]], "t": "one\ntwo"}))' "$P" | pub
  await_written keys 120 90 || ko "$P-keys: the 40 records of the kcat sink"
  kread keys | python3 -c 'import json, sys
where, mine = {}, []
for l in sys.stdin:
    r = json.loads(l)
    where.setdefault(r["key"], {})[r["payload"]] = r["partition"]
    if r["payload"] == "kcat":
        mine.append(r)
assert len(where) == 40 and len(mine) == 40, (len(where), len(mine))
odd = {k: v for k, v in where.items() if len(v) != 3 or len(set(v.values())) != 1}
assert not odd, odd
bad = [r for r in mine if r.get("headers") != ["src", "kcat"]]
assert not bad, bad[:2]' > "$S/ks.out" 2>&1 \
    && ok "the example's command: 40 keys, each on the partition the Java producer and kafka-out gave it, with its header" \
    || ko "the records of the kcat sink: $(head -c 600 "$S/ks.out")"
  EMPTY="kcat-sink.sh: refused: the body is empty"
  LINES="kcat-sink.sh: refused: the body holds a line break"
  for _ in $(seq 40); do grep -q -F "$EMPTY" "$S/KS.log" && grep -q -F "$LINES" "$S/KS.log" && break; sleep 0.5; done
  if grep -q -F "$EMPTY" "$S/KS.log" && grep -q -F "$LINES" "$S/KS.log" && [ "$(written keys)" = 120 ]; then
    ok "an empty body and a body of two lines: refused, said in the log, and no record written"
  else
    ko "the guard: $(grep -c -F "$EMPTY" "$S/KS.log") empty, $(grep -c -F "$LINES" "$S/KS.log") lines refused, $(written keys) records in $P-keys"
  fi
  stop KS
fi

# ------------------------- phase 12: a renamed file goes on from its offsets
echo "== phase 12: a source whose file is renamed"
RM="$S/root-m"
topic moved 1
{ plain moved moved; echo 'START = "latest"'; } | unit "$RM" moved_a
start M "$RM" || exit 1
for _ in $(seq 60); do grep -q "first start on topic $P-moved: from now on" "$S/M.log" && break; sleep 0.5; done
many moved 3 none
await_count moved 3 60 || ko "moved_a did not read the first records"
stop M
mv "$RM/connectors/moved_a.vjs" "$RM/connectors/moved_b.vjs"
many moved 3 none --value-prefix 1
start M "$RM" || exit 1
await_count moved 6 60
sleep 3
check "renamed while stopped: what was published meanwhile is stored once each" moved '
import json, sys
got = [json.loads(l)["text"] for l in sys.stdin]
assert sorted(got) == ["0", "1", "1.0", "1.1", "1.2", "2"], got'
if grep -q -F "[connector:moved_b] goes on where connector:moved_a stopped" "$S/M.log" \
  && [ "$(grep -c -F "first start on topic $P-moved" "$S/M.log")" = 1 ]; then
  ok "the log says that moved_b goes on, and one first start"
else
  ko "the log of the rename: $(grep -F 'connector:moved' "$S/M.log" | head -c 600)"
fi
stop M

# ------------------------- phase 13: a bus that came back empty, two units
echo "== phase 13: a bus that comes back empty under two units at latest and an interval"
RB="$S/root-b"
topic lost-a 1
topic lost-b 1
for u in a b; do { plain "lost-$u" "lost.$u"; echo 'START = "latest"'; } | unit "$RB" "lost_$u"; done
printf 'INTERVAL_SECS = 5\nSUBJECT = "kafka.lost.beat"\nPAYLOAD = {beat: true}\n' | DRIVER=timer unit "$RB" beat
many lost-a 100 none
many lost-b 100 none
NPORT4=$(free_port)
URL4=nats://127.0.0.1:$NPORT4
bus4() {
  nats-server -js -sd "$S/nats4" -a 127.0.0.1 -p "$NPORT4" >> "$S/nats4.out" 2>&1 & NP4=$!
  for _ in $(seq 100); do nats -s "$URL4" server check connection > /dev/null 2>&1 && return 0; sleep 0.1; done
  ko "the fourth nats-server never came up"
}
bus4
BUS_URL=$URL4 start O "$RB" || exit 1
for _ in $(seq 60); do [ "$(grep -c -E "first start on topic $P-lost-[ab]: from now on" "$S/O.log")" = 2 ] && break; sleep 0.5; done
many lost-a 50 none --value-prefix 1
many lost-b 50 none --value-prefix 1
for u in a b; do await_count "lost.$u" 50 60 "$URL4" || ko "lost_$u did not read the first records"; done
sleep 2
{ kill "$NP4"; wait "$NP4"; } 2>/dev/null
many lost-a 50 none --value-prefix 2
many lost-b 50 none --value-prefix 2
rm -rf "$S/nats4"
bus4
# others make the offsets' bucket again before the units look, as another unit
# or another instance does
nats -s "$URL4" kv add VEJAS_OFFSETS > /dev/null 2>&1 || ko "VEJAS_OFFSETS could not be made"
# a look comes every 30 s
for _ in $(seq 180); do [ "$(grep -c -F "offsets_lost" "$S/O.log")" -ge 2 ] && break; sleep 0.5; done
many lost-a 1 none --value-prefix 3
many lost-b 1 none --value-prefix 3
for u in a b; do
  for _ in $(seq 120); do read_bus "lost.$u" "$NPORT4" | matches -F '"text": "3.0"' && break; sleep 0.5; done
  read_bus "lost.$u" "$NPORT4" > "$S/lost.$u.jsonl"
  if out=$(python3 -c '
import collections, json, sys
got = collections.Counter(json.loads(l)["text"] for l in sys.stdin)
came = ["2.%d" % n for n in range(50)] + ["3.0"]
missing = [v for v in came if not got[v]]
often = [v for v in came if got[v] > 3]
old = sorted(set(got) - set(came))
assert not missing and not often and not old, "%d of %d missing, %d more than 3 times, %d old ones again" % (len(missing), len(came), len(often), len(old))
print("%d records, %d messages" % (len(came), sum(got.values())))' < "$S/lost.$u.jsonl" 2>&1); then
    ok "lost_$u, what came while the bus was away is stored, and nothing read before: $out"
  else
    ko "lost_$u on the bus that came back empty: $(echo "$out" | tail -1)"
  fi
done
stop O
{ kill "$NP4"; wait "$NP4"; } 2>/dev/null

# ------------------------- phase 14: the same, after a partition was handed over
echo "== phase 14: a bus that comes back empty after a partition went to an instance that is then killed"
RH="$S/root-h"
topic handed 2
{ plain handed handed; echo 'START = "latest"'; } | unit "$RH" handed_in
# "prefix.0" on, under ten keys, for both partitions to have some
keyed() { # topic prefix
  python3 -c 'import sys
for n in range(40): print("n:1\tk%d|%s.%d" % (n % 10, sys.argv[1], n))' "$2" | produce "$1" none
}
rm -rf "$S/nats4"
bus4
BUS_URL=$URL4 start H1 "$RH" || exit 1
for _ in $(seq 60); do grep -q -F "first start on topic $P-handed: from now on" "$S/H1.log" && break; sleep 0.5; done
keyed handed 0
await_count handed 40 60 "$URL4" || ko "H1 did not read the first records"
BUS_URL=$URL4 start H2 "$RH" || exit 1
for _ in $(seq 60); do [ "$(metric H2 vejas_kafka_partitions_held handed_in)" = 1 ] && break; sleep 0.2; done
[ "$(metric H2 vejas_kafka_partitions_held handed_in)" = 1 ] || ko "no partition was handed to H2"
keyed handed 1
await_count handed 80 60 "$URL4" || ko "the records after the hand-over were not read"
kill9 H2
{ kill "$NP4"; wait "$NP4"; } 2>/dev/null
keyed handed 2
rm -rf "$S/nats4"
bus4
nats -s "$URL4" kv add VEJAS_OFFSETS > /dev/null 2>&1 || ko "VEJAS_OFFSETS could not be made"
for _ in $(seq 180); do grep -q -F "offsets_lost" "$S/H1.log" && break; sleep 0.5; done
keyed handed 3
for _ in $(seq 120); do [ "$(read_bus handed "$NPORT4" | grep -c '"text": "3\.')" -ge 40 ] && break; sleep 0.5; done
read_bus handed "$NPORT4" > "$S/handed.jsonl"
# what H2 read and H1 did not may come again; what was read before H2 may not
if out=$(python3 -c '
import collections, json, sys
got = collections.Counter(json.loads(l)["text"] for l in sys.stdin)
missing = ["%d.%d" % (p, n) for p in (2, 3) for n in range(40) if not got["%d.%d" % (p, n)]]
old = [v for v in got if v.startswith("0.")]
assert not missing and not old, "%d of 80 missing (%s), %d read before the hand-over again" % (len(missing), missing[:3], len(old))
print("%d messages" % sum(got.values()))' < "$S/handed.jsonl" 2>&1); then
  ok "handed_in: what came while the bus was away is stored, on both partitions: $out"
else
  ko "handed_in after a hand-over, on the bus that came back empty: $(echo "$out" | tail -1)"
fi
stop H1
{ kill "$NP4"; wait "$NP4"; } 2>/dev/null; NP4=""

echo
if [ "$FAILED" = 0 ]; then
  echo "PASS: kafka-in reads Kafka onto the bus, kafka-out writes the bus to Kafka, and neither loses anything in silence"
else
  echo "--- the logs' last lines"
  for log in "$S"/*.log; do echo "--- $log"; tail -20 "$log"; done
  echo "FAIL"
  exit 1
fi
