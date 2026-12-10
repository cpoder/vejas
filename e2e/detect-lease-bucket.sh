#!/bin/bash
# A detect unit with state under its lease (ADR-0020, amendment of
# 2026-12-10), when the lease bucket is made again and when a holder loses
# its key while it runs: it keeps every match, and starts where its readers
# got to. A lease's TTL of 2 s throughout, and a nats-server of its own for
# each phase.
#
#   B1 made again, then a start   the bucket's revisions are raised past 400,
#                                 then the bucket is deleted under the holder,
#                                 which takes the key again at revision 1.
#                                 Sequences opened since stay open while what
#                                 it read ages out of the stream; it starts
#                                 again, and each of them closes: the start
#                                 restores the snapshot that stands furthest,
#                                 whatever revision took it
#   B2 frozen across it           the holder is frozen, the bucket deleted,
#                                 and another runtime takes the key at
#                                 revision 1, as the frozen one did: each
#                                 reads a consumer of its own. The frozen one,
#                                 continued once what the other read aged
#                                 out, leaves the other's consumer alone, and
#                                 every sequence the other opened closes
#   B3 deleted while none holds   the holder is killed, then the bucket
#                                 deleted: the runtime that stood by says so,
#                                 makes it again, and runs the unit
#   B4 lost while it runs         the key is written over under a live holder,
#                                 which is then stopped. The next holder runs
#                                 another version of the unit, with no
#                                 snapshot of its own: it starts after where
#                                 the first acked, and no pair alerts again
#
#   e2e/detect-lease-bucket.sh        (after cargo build --release --manifest-path core/Cargo.toml)
#   VEJAS_BIN=path e2e/detect-lease-bucket.sh     another build of the runtime
#   NATSD=path e2e/detect-lease-bucket.sh         another nats-server
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
BIN="${VEJAS_BIN:-$BIN}"
NATSD="${NATSD:-$(command -v nats-server || echo "$HOME/.local/bin/nats-server")}"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path core/Cargo.toml" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
[ -x "$NATS" ] || { echo "need the nats CLI on PATH or ~/.local/bin" >&2; exit 1; }
TTL=2
# how long the stream keeps a message, in B1 and B2
AGE=8
STREAM=TBKT
WORK="$(mktemp -d)"
declare -A PID PORT
NP=""; SUB_PID=""; PUB_PID=""; PH=""; SEEN=""
fail=0
ok()  { echo "  ✓ $1"; }
bad() { echo "  ✗ $1"; fail=1; }
stop_all() {
  for p in "${PID[@]}"; do [ -n "$p" ] && { kill -CONT "$p"; kill -9 "$p"; } 2>/dev/null; done
  for p in "$PUB_PID" "$SUB_PID" "$NP"; do [ -n "$p" ] && kill "$p" 2>/dev/null; done
  wait 2>/dev/null
  PID=(); PUB_PID=""; SUB_PID=""; NP=""
}
cleanup() { stop_all; rm -rf "$WORK"; }
trap cleanup EXIT
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

# the sequence; root-v2 holds another version of it, another `.within`
mkdir -p "$WORK/root/detects" "$WORK/root-v2/detects"
cat > "$WORK/root/detects/seq.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Opened:
    id: str
event Closed:
    id: str

stream Opens = Opened
    .from(Bus, topic: "vxb.opened")

stream Closes = Closed
    .from(Bus, topic: "vxb.closed")

stream OpenThenClose = Opened as o
    -> Closed where id == o.id as c
    .within(10m)
    .emit(id: c.id)
    .to(Bus, topic: "vxb.seq_alerts")
VPL
sed 's/within(10m)/within(9m)/' "$WORK/root/detects/seq.vpl" > "$WORK/root-v2/detects/seq.vpl"

# pub.py PORT KIND PREFIX N [RATE]: ids PREFIX0... each stored before the
# next (KIND pair: an Opened then its Closed; opened; closed), RATE ids a
# second, else as fast as the stream answers. Prints how many were stored.
cat > "$WORK/pub.py" <<'PY'
import socket, sys, time
port, kind, prefix, n = int(sys.argv[1]), sys.argv[2], sys.argv[3], int(sys.argv[4])
rate = float(sys.argv[5]) if len(sys.argv) > 5 else 0.0
s = socket.create_connection(("127.0.0.1", port), timeout=10)
f = s.makefile("rb")
f.readline()
s.sendall(b'CONNECT {"verbose":false,"pedantic":false,"headers":true,"no_responders":true}\r\nSUB _INBOX.bkt.* 1\r\nPING\r\n')
while not f.readline().startswith(b"PONG"):
    pass
seq = 0
def stored(subject, payload):
    global seq
    seq += 1
    reply = "_INBOX.bkt.%d" % seq
    data = payload.encode()
    s.sendall(("PUB %s %s %d\r\n" % (subject, reply, len(data))).encode() + data + b"\r\n")
    while True:
        line = f.readline()
        if not line:
            raise IOError("connection closed")
        if line.startswith(b"PING"):
            s.sendall(b"PONG\r\n")
            continue
        if line.startswith(b"MSG") or line.startswith(b"HMSG"):
            parts = line.split()
            body = f.read(int(parts[-1]) + 2)
            if parts[1].decode() == reply:
                return line.startswith(b"MSG") and b'"error"' not in body
ok = 0
t0 = time.time()
for i in range(n):
    pid = "%s%d" % (prefix, i)
    good = True
    if kind in ("pair", "opened"):
        good = stored("vxb.opened", '{"event_type":"Opened","id":"%s"}' % pid) and good
    if kind in ("pair", "closed"):
        good = stored("vxb.closed", '{"event_type":"Closed","id":"%s"}' % pid) and good
    ok += good
    if rate > 0:
        left = t0 + (i + 1) / rate - time.time()
        if left > 0:
            time.sleep(left)
print(ok)
PY
# alerts.py FILE PREFIX N: of the ids PREFIX0..PREFIX(N-1), how many never
# alerted, how many alerts were duplicates, and the first ids missing
cat > "$WORK/alerts.py" <<'PY'
import collections, json, sys
path, prefix, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
seen = collections.Counter()
for line in open(path, errors="replace"):
    try:
        alert = json.loads(line)
    except ValueError:
        continue
    if isinstance(alert, dict) and str(alert.get("id", "")).startswith(prefix):
        seen[alert["id"]] += 1
ids = [f"{prefix}{k}" for k in range(n)]
missing = [i for i in ids if seen[i] == 0]
print(len(missing), sum(seen[i] - 1 for i in ids if seen[i] > 1), " ".join(missing[:5]))
PY

fresh() { # PHASE: a nats-server of the phase's own, its alerts in $WORK/PHASE.txt
  stop_all
  PH=$1
  "$NATSD" -js -sd "$WORK/js-$PH" -a 127.0.0.1 -p -1 > "$WORK/$PH-nats.log" 2>&1 & NP=$!
  NATS_PORT=""
  for _ in $(seq 100); do
    NATS_PORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$WORK/$PH-nats.log" | grep -o '[0-9]*$')
    [ -n "$NATS_PORT" ] && break
    sleep 0.1
  done
  [ -n "$NATS_PORT" ] || { echo "nats-server never said its port: $(tail -3 "$WORK/$PH-nats.log")"; exit 1; }
  URL="nats://127.0.0.1:$NATS_PORT"
  until "$NATS" -s "$URL" rtt > /dev/null 2>&1; do sleep 0.1; done
  timeout 600 "$NATS" -s "$URL" sub vxb.seq_alerts --raw > "$WORK/$PH.txt" 2>/dev/null & SUB_PID=$!
  sleep 0.3
}
start() { # INSTANCE [ENV=VALUE...]: a runtime, its log in $WORK/PHASE-INSTANCE.log
  local name=$1; shift
  PORT[$name]=$(free_port)
  env VEJAS_INSTANCE="$name" VEJAS_LEASE_TTL_SECS="$TTL" VEJAS_ROOT="$WORK/root" NATS_URL="$URL" VEJAS_CLUSTER=1 \
    VEJAS_STREAM="$STREAM" VEJAS_SUBJECT_ROOT=vxb VEJAS_HTTP_ADDR="127.0.0.1:${PORT[$name]}" \
    VEJAS_ACK_WAIT_SECS=5 VEJAS_SNAPSHOT_SECS=1 VEJAS_IDLE_CLOSE_SECS=0 "$@" \
    "$BIN" >> "$WORK/$PH-$name.log" 2>&1 &
  PID[$name]=$!
  local deadline=$((SECONDS + 30))
  until curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:${PORT[$name]}/healthz"; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "$name never answered: $(tail -5 "$WORK/$PH-$name.log")"; exit 1; }
    sleep 0.1
  done
}
stop() { kill -TERM "${PID[$1]}" 2>/dev/null; wait "${PID[$1]}" 2>/dev/null; PID[$1]=""; }
field() { # INSTANCE FIELD: that field of the sequence in the instance's /topology
  curl -sf --max-time 2 "http://127.0.0.1:${PORT[$1]}/topology" 2>/dev/null | python3 -c "
import json, sys
d = {u['name']: u for u in json.load(sys.stdin)['detects']}
print(d.get('detect:seq', {}).get(sys.argv[1]))" "$2" 2>/dev/null
}
status() { field "$1" status; }
consumer() { field "$1" consumer; }
is() { [ "$(status "$1")" = "$2" ]; }
reading() { # INSTANCE: the consumer it reads the sequence on while it runs it, else None, from one read
  curl -sf --max-time 2 "http://127.0.0.1:${PORT[$1]}/topology" 2>/dev/null | python3 -c "
import json, sys
u = {u['name']: u for u in json.load(sys.stdin)['detects']}.get('detect:seq', {})
print(u.get('consumer') if u.get('status') == 'running' else None)" 2>/dev/null
}
# SEEN: the consumer the last of these saw
runs() { SEEN=$(reading "$1"); [ -n "$SEEN" ] && [ "$SEEN" != None ]; }
reads_another() { runs "$1" && [ "$SEEN" != "$2" ]; }
await() { # SECONDS COMMAND...: true once the command is, false after the seconds
  local deadline=$((SECONDS + $1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
pub() { python3 "$WORK/pub.py" "$NATS_PORT" "$@"; }
tally() { python3 "$WORK/alerts.py" "$WORK/$PH.txt" "$1" "$2"; }
all_alerted() { [ "$(tally "$1" "$2" | cut -d' ' -f1)" = 0 ]; }
# alerted PREFIX N WHAT: every pair of the prefix alerted, or what is missing
alerted() {
  local missing dups first
  read -r missing dups first < <(tally "$1" "$2")
  if [ "$missing" = 0 ]; then ok "$3: all $2 alerted"; else bad "$3: $missing of $2 never alerted (first: $first)"; fi
  DUPS=$dups
}
stream_state() { "$NATS" -s "$URL" stream info "$STREAM" --json 2>/dev/null | python3 -c "import json,sys; s=json.load(sys.stdin)['state']; print(s['first_seq'], s['last_seq'])"; }
info() { # CONSUMER FIELD...: fields of the consumer, as nats consumer info gives them
  "$NATS" -s "$URL" consumer info "$STREAM" "$1" --json 2>/dev/null | python3 -c "
import json, sys
c = json.load(sys.stdin)
print(' '.join(str(eval('c' + ''.join(f'[{k!r}]' for k in f.split('.')))) for f in sys.argv[1:]))" "${@:2}" 2>/dev/null
}
# aged_out SEQ: the stream holds nothing at or below SEQ any more
aged_out() { [ "$(stream_state | cut -d' ' -f1)" -gt "$1" ]; }
echo "nats-server $("$NATSD" --version 2>/dev/null | grep -o 'v[0-9][0-9.]*'), runtime $BIN"

echo "B1 the lease bucket made again under its holder, then a start"
fresh b1
start A VEJAS_STREAM_MAX_AGE_SECS="$AGE"
await 30 runs A || bad "A never ran the sequence: $(status A)"
# as days of renewals leave them: then the key is taken past revision 400
"$NATS" -s "$URL" pub '$KV.VEJAS_LEASES.raise' x --count 400 > /dev/null 2>&1
stop A; start A VEJAS_STREAM_MAX_AGE_SECS="$AGE"
await 30 runs A || bad "A never ran the sequence again: $(status A)"
FIRST=$(consumer A)
echo "    · A reads $FIRST"
pub pair p 100 > /dev/null
await 30 all_alerted p 100
"$NATS" -s "$URL" kv del VEJAS_LEASES -f > /dev/null 2>&1
if await 30 reads_another A "$FIRST"; then
  echo "    · the bucket made again: A reads $SEEN"
else
  bad "A never ran again once the bucket was deleted: $(status A) on $(consumer A)"
fi
pub opened q 50 > /dev/null
pub pair r 50 > /dev/null
await 30 all_alerted r 50
# a snapshot at the cadence, with every ack
sleep 2
LAST=$(stream_state | cut -d' ' -f2)
await $((AGE + 20)) aged_out "$LAST" || bad "what A read was never out of the stream: $(stream_state)"
stop A; start A VEJAS_STREAM_MAX_AGE_SECS="$AGE"
await 30 runs A || bad "A never ran the sequence after its start: $(status A)"
echo "    · A $(grep -o 'restored its snapshot ([^)]*)' "$WORK/b1-A.log" | tail -1), the stream at $(stream_state)"
pub closed q 50 > /dev/null
await 20 all_alerted q 50
alerted q 50 "the sequences opened in the bucket made again, closed after the start"
alerted p 100 "the pairs before"
alerted r 50 "the pairs after"

echo "B2 the holder frozen, the bucket made again, the key taken at revision 1 again"
fresh b2
start A VEJAS_STREAM_MAX_AGE_SECS="$AGE"
await 30 runs A || bad "A never ran the sequence: $(status A)"
OLD=$(consumer A)
pub pair c 300 100 > "$WORK/c.n" & PUB_PID=$!
sleep 1.5
kill -STOP "${PID[A]}"
"$NATS" -s "$URL" kv del VEJAS_LEASES -f > /dev/null 2>&1
start B VEJAS_STREAM_MAX_AGE_SECS="$AGE"
await 30 runs B || bad "B never ran the sequence: $(status B)"
NEW=$(consumer B)
[ "$NEW" != "$OLD" ] && ok "B reads a consumer of its own, $NEW, and A $OLD" || bad "B reads $NEW, the consumer A read"
wait "$PUB_PID"; PUB_PID=""
await 30 all_alerted c 300
pub opened q 50 > /dev/null
sleep 2
# a batch of its own, more than the cadence after the one before: B's next
# snapshot holds every ack
pub opened z 1 > /dev/null
sleep 2
LAST=$(stream_state | cut -d' ' -f2)
await $((AGE + 20)) aged_out "$LAST" || bad "what B read was never out of the stream: $(stream_state)"
kill -CONT "${PID[A]}"
await 10 is A standby && ok "A stands by once continued" || bad "A is $(status A) once continued"
sleep 3
if runs B && [ "$SEEN" = "$NEW" ] && [ "$(info "$NEW" name)" = "$NEW" ]; then
  ok "B still runs on $NEW"
else
  bad "B is $(status B) on $(consumer B), its consumer $NEW $([ "$(info "$NEW" name)" = "$NEW" ] && echo is there || echo is gone)"
fi
pub closed q 50 > /dev/null
await 20 all_alerted q 50
alerted q 50 "the sequences B opened, closed after A continued"
alerted c 300 "the pairs under load"

echo "B3 the bucket deleted while no instance holds the key"
fresh b3
start A
await 30 runs A || bad "A never ran the sequence: $(status A)"
start B
await 10 is B standby || bad "B is $(status B), not standing by"
kill -9 "${PID[A]}"; wait "${PID[A]}" 2>/dev/null; PID[A]=""
"$NATS" -s "$URL" kv del VEJAS_LEASES -f > /dev/null 2>&1
T0=$SECONDS
pub pair s 50 > /dev/null
if await 20 runs B; then
  ok "B runs the sequence $((SECONDS - T0)) s after the bucket was deleted"
else
  bad "B still stands by 20 s after the bucket was deleted: $(status B)"
fi
grep -q 'the bucket VEJAS_LEASES is gone' "$WORK/b3-B.log" && ok "B says the bucket is gone, and makes it again" \
  || bad "B says nothing of the bucket gone"
await 20 all_alerted s 50
alerted s 50 "the pairs since"

echo "B4 the key written over under a live holder, the next holder of another version"
fresh b4
start A
await 30 runs A || bad "A never ran the sequence: $(status A)"
start B VEJAS_ROOT="$WORK/root-v2"
await 10 is B standby || bad "B is $(status B), not standing by"
pub pair p 200 > /dev/null
await 30 all_alerted p 200
sleep 2
# another holder's write: A's next renewal fails, and no instance takes the
# key before it ages out
"$NATS" -s "$URL" kv put VEJAS_LEASES 'detect=3Aseq' elsewhere > /dev/null 2>&1
await 10 is A standby && ok "A stands by once its key is another's" || bad "A is $(status A) once its key is another's"
stop A
await $((TTL + 10)) runs B || bad "B never ran the sequence: $(status B)"
sleep 3
read -r policy from < <(info "$(consumer B)" config.deliver_policy config.opt_start_seq)
echo "    · B reads $(consumer B), deliver $policy from ${from:-?}"
read -r missing dups first < <(tally p 200)
[ "$dups" = 0 ] && ok "no pair alerted again: B started after where A acked" \
  || bad "$dups pairs alerted again: B read the stream from before where A acked"
pub pair n 20 > /dev/null
await 20 all_alerted n 20
alerted n 20 "the pairs after"

if [ "$fail" != 0 ]; then
  for f in "$WORK"/b?-?.log; do echo "--- $(basename "$f")"; grep -E 'detect:seq|lease' "$f" | grep -v 'renewed late' | tail -10; done
  echo "FAIL"
  exit 1
fi
echo "PASS"
