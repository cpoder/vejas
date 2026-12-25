#!/bin/bash
# A detect unit with state under its lease (ADR-0020, amendment of
# 2026-12-10), when the lease bucket is made again and when a holder loses
# its key while it runs: it keeps every match, and starts where its readers
# got to. Then what stands beside it: snapshots that all stand at one place,
# a NATS user that may not list a stream's consumers, an object of the
# unit's name that holds no snapshot, a start that its lease does not
# outlast, the snapshot an earlier release left. A lease's TTL of 2 s
# throughout, and a nats-server of its own for each phase.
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
#   B5 one place, many starts     a rule loses its last `.from()`: a unit of
#                                 timers alone, whose snapshots all stand at
#                                 one place, is started four times, under
#                                 holdings whose names do not sort as they
#                                 came: each start restores the snapshot taken
#                                 last, and the store keeps one or two beside
#                                 that of the version before. Put back, that
#                                 version raises nothing again
#   B6 no consumer listing        a NATS user that may not list a stream's
#                                 consumers: the stateless unit reads its
#                                 durable alone and passes every event on;
#                                 the unit with state does not start, and
#                                 /topology says the permission it needs. So
#                                 for the stream's state, a message by its
#                                 sequence and the store of the snapshots
#   B7 an object, no snapshot     an object of the unit's name that holds no
#                                 snapshot: the unit leaves it aside, says so,
#                                 restores its own and keeps every match. Then
#                                 the bytes of its snapshots are gone, and then
#                                 the store holds nothing: it says so, reads
#                                 the stream again, and the pairs opened before
#                                 alert once closed, those before them no more.
#                                 Its consumer is then the only one of the unit
#                                 on the stream
#   B8 a start that comes late    what a holder asks as it starts reaches the
#                                 server once its lease aged out and another
#                                 runtime runs the unit: it stands by, and
#                                 deletes the consumer it made
#   B9 an earlier release's       a snapshot under the unit's name alone, that
#      snapshot                   names no stream: it is left where it is,
#                                 however old, through two starts that take
#                                 snapshots, and the unit restores its own
#   B10 killed in a backlog       an absence over two days of history: the unit
#                                 is killed with half of it read, and the bytes
#                                 of its snapshot are gone, whose description
#                                 says no time told and dates it after all of
#                                 the history was stored. Every alert comes,
#                                 once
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
NP=""; SUB_PID=""; PUB_PID=""; PROXY_PID=""; PH=""; SEEN=""
# the unit the helpers below read in /topology; AUTH, user:password on the bus
UNIT="detect:seq"; AUTH=""
fail=0
ok()  { echo "  ✓ $1"; }
bad() { echo "  ✗ $1"; fail=1; }
stop_all() {
  for p in "${PID[@]}"; do [ -n "$p" ] && { kill -CONT "$p"; kill -9 "$p"; } 2>/dev/null; done
  for p in "$PUB_PID" "$SUB_PID" "$PROXY_PID" "$NP"; do [ -n "$p" ] && kill "$p" 2>/dev/null; done
  wait 2>/dev/null
  PID=(); PUB_PID=""; SUB_PID=""; PROXY_PID=""; NP=""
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
# root-beat: a unit of timers alone, whose every snapshot stands at one
# place, sequence 0 of no stream
mkdir -p "$WORK/root-beat/detects"
cat > "$WORK/root-beat/detects/beat.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

stream Beat = timer(1s)
    .emit(kind: "beat", at: timestamp)
    .to(Bus, topic: "vxb.beat")
VPL
# root-beat-reads: the same timer beside the sequence, on the bus
mkdir -p "$WORK/root-beat-reads/detects"
{ cat "$WORK/root/detects/seq.vpl"; echo; sed -n '/^stream Beat/,$p' "$WORK/root-beat/detects/beat.vpl"; } > "$WORK/root-beat-reads/detects/beat.vpl"
# root-perms: the sequence, and a stateless unit that passes each Opened on
mkdir -p "$WORK/root-perms/detects"
cp "$WORK/root/detects/seq.vpl" "$WORK/root-perms/detects/seq.vpl"
cat > "$WORK/root-perms/detects/seen.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Opened:
    id: str

stream Opens = Opened
    .from(Bus, topic: "vxb.opened")

stream Seen = Opened
    .where(id != "")
    .emit(id: id)
    .to(Bus, topic: "vxb.opens")
VPL

# root-gap: under the same name, an absence of an hour
mkdir -p "$WORK/root-gap/detects"
{ sed '/^stream OpenThenClose/,$d' "$WORK/root/detects/seq.vpl"
  cat <<'VPL'
pattern Gap = Opened as o
    -> NOT Closed where id == o.id
    within 1h

stream Gaps = Gap
    .emit(id: o.id)
    .to(Bus, topic: "vxb.seq_alerts")
VPL
} > "$WORK/root-gap/detects/seq.vpl"
# gap.py PORT NOW FIRST END: of 200 openings over the two days before NOW,
# those from FIRST to END, by their `ts`, each closed seven minutes later but
# g5, g15 and so on to g185
cat > "$WORK/gap.py" <<'PY'
import json, socket, sys
port, now, first, end = map(int, sys.argv[1:])
s = socket.create_connection(("127.0.0.1", port), timeout=10)
f = s.makefile("rb")
f.readline()
s.sendall(b'CONNECT {"verbose":false}\r\n')
for i in range(first, end):
    at = now - 172800 + i * 864
    for kind, when in (("Opened", at), ("Closed", at + 420)):
        if kind == "Closed" and i % 10 == 5 and i < 190:
            continue
        data = json.dumps({"event_type": kind, "id": "g%d" % i, "ts": when * 1000}).encode()
        s.sendall(b"PUB vxb.%s %d\r\n%s\r\n" % (kind.lower().encode(), len(data), data))
s.sendall(b"PING\r\n")
while not f.readline().startswith(b"PONG"):
    pass
PY
# later.py NATS URL: the descriptions of the snapshots, stored again as those
# of snapshots taken two days later, as long after the history as its last events are
# late, that say no time their engine was told
cat > "$WORK/later.py" <<'PY'
import base64, json, subprocess, sys, time
nats, url = sys.argv[1:]
def run(*args):
    return subprocess.run([nats, "-s", url, *args], check=True, capture_output=True, text=True).stdout
for subject in json.loads(run("stream", "subjects", "OBJ_TBKT_DETECT_STATE", "$O.TBKT_DETECT_STATE.M.>", "--json")):
    held = json.loads(run("stream", "get", "OBJ_TBKT_DETECT_STATE", "--last-for", subject, "--json"))
    info = json.loads(base64.b64decode(held["data"]))
    if not info.get("deleted"):
        info["metadata"]["vejas_taken_at"] = str(int(time.time()) + 172800)
        info["metadata"].pop("vejas_told", None)
        run("pub", "-H", "Nats-Rollup:sub", subject, json.dumps(info))
        print(info["name"])
PY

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
import json, os
connect = {"verbose": False, "pedantic": False, "headers": True, "no_responders": True}
if os.environ.get("AUTH"):
    connect["user"], connect["pass"] = os.environ["AUTH"].split(":", 1)
s.sendall(b'CONNECT ' + json.dumps(connect).encode() + b'\r\nSUB _INBOX.bkt.* 1\r\nPING\r\n')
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

fresh() { # PHASE [CONFIG]: a nats-server of the phase's own, its alerts in $WORK/PHASE.txt
  stop_all
  PH=$1
  if [ -n "${2:-}" ]; then
    "$NATSD" -c "$2" > "$WORK/$PH-nats.log" 2>&1 & NP=$!
  else
    "$NATSD" -js -sd "$WORK/js-$PH" -a 127.0.0.1 -p -1 > "$WORK/$PH-nats.log" 2>&1 & NP=$!
  fi
  NATS_PORT=""
  for _ in $(seq 100); do
    NATS_PORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$WORK/$PH-nats.log" | grep -o '[0-9]*$')
    [ -n "$NATS_PORT" ] && break
    sleep 0.1
  done
  [ -n "$NATS_PORT" ] || { echo "nats-server never said its port: $(tail -3 "$WORK/$PH-nats.log")"; exit 1; }
  URL="nats://${AUTH:+$AUTH@}127.0.0.1:$NATS_PORT"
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
field() { # INSTANCE FIELD: that field of UNIT in the instance's /topology
  curl -sf --max-time 2 "http://127.0.0.1:${PORT[$1]}/topology" 2>/dev/null | python3 -c "
import json, sys
d = {u['name']: u for u in json.load(sys.stdin)['detects']}
print(d.get(sys.argv[2], {}).get(sys.argv[1]))" "$2" "$UNIT" 2>/dev/null
}
status() { field "$1" status; }
consumer() { field "$1" consumer; }
is() { [ "$(status "$1")" = "$2" ]; }
reading() { # INSTANCE: the consumer it reads UNIT on while it runs it, else None, from one read
  curl -sf --max-time 2 "http://127.0.0.1:${PORT[$1]}/topology" 2>/dev/null | python3 -c "
import json, sys
u = {u['name']: u for u in json.load(sys.stdin)['detects']}.get(sys.argv[1], {})
print(u.get('consumer') if u.get('status') == 'running' else None)" "$UNIT" 2>/dev/null
}
# SEEN: the consumer the last of these saw
runs() { SEEN=$(reading "$1"); [ -n "$SEEN" ] && [ "$SEEN" != None ]; }
reads_another() { runs "$1" && [ "$SEEN" != "$2" ]; }
await() { # SECONDS COMMAND...: true once the command is, false after the seconds
  local deadline=$((SECONDS + $1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
read_all() { [ "$(info "$(consumer "$1")" num_pending num_ack_pending)" = "0 0" ]; }
pub() { AUTH="$AUTH" python3 "$WORK/pub.py" "$NATS_PORT" "$@"; }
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
# resets INSTANCE: the losses it counts for UNIT in streams_reset
metrics_of() { curl -s --max-time 2 "http://127.0.0.1:${PORT[$1]}/metrics"; }
resets() { metrics_of "$1" | grep -F "vejas_detect_losses_total{unit=\"$UNIT\",kind=\"streams_reset\"} " | awk '{print $2}'; }
# the consumers of the sequence's holdings, and whether A's is the only one
readers() { "$NATS" -s "$URL" consumer ls "$STREAM" 2>/dev/null | grep -o 'detect-seq-[0-9a-f-]*' | sort -u | tr '\n' ' '; }
only_as() { [ "$(readers)" = "$(consumer A) " ]; }
# aged_out SEQ: the stream holds nothing at or below SEQ any more
aged_out() { [ "$(stream_state | cut -d' ' -f1)" -gt "$1" ]; }
echo "nats-server $("$NATSD" --version 2>/dev/null | grep -o 'v[0-9][0-9.]*'), runtime $BIN"

echo "B1 the lease bucket made again under its holder, then a start"
fresh b1
start A VEJAS_STREAM_MAX_AGE_SECS="$AGE"
await 30 runs A || bad "A never ran the sequence: $(status A)"
# as days of renewals leave them: then the key is taken past revision 400
"$NATS" -s "$URL" pub '$KV.TBKT_LEASES.raise' x --count 400 > /dev/null 2>&1
stop A; start A VEJAS_STREAM_MAX_AGE_SECS="$AGE"
await 30 runs A || bad "A never ran the sequence again: $(status A)"
FIRST=$(consumer A)
echo "    · A reads $FIRST"
pub pair p 100 > /dev/null
await 30 all_alerted p 100
"$NATS" -s "$URL" kv del TBKT_LEASES -f > /dev/null 2>&1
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
"$NATS" -s "$URL" kv del TBKT_LEASES -f > /dev/null 2>&1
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
"$NATS" -s "$URL" kv del TBKT_LEASES -f > /dev/null 2>&1
T0=$SECONDS
pub pair s 50 > /dev/null
if await 20 runs B; then
  ok "B runs the sequence $((SECONDS - T0)) s after the bucket was deleted"
else
  bad "B still stands by 20 s after the bucket was deleted: $(status B)"
fi
grep -q 'the bucket TBKT_LEASES is gone' "$WORK/b3-B.log" && ok "B says the bucket is gone, and makes it again" \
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
"$NATS" -s "$URL" kv put TBKT_LEASES 'detect=3Aseq' elsewhere > /dev/null 2>&1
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

echo "B5 a unit of timers alone, started four times: its snapshots all stand at one place"
fresh b5
UNIT="detect:beat"
raise_to() { # REVISION: the bucket's next write takes a revision past it
  local last
  last=$("$NATS" -s "$URL" stream info KV_TBKT_LEASES --json 2>/dev/null | python3 -c "import json, sys; print(json.load(sys.stdin)['state']['last_seq'])")
  [ "${last:-0}" -lt "$1" ] && "$NATS" -s "$URL" pub '$KV.TBKT_LEASES.raise' x --count $(($1 - ${last:-0})) > /dev/null 2>&1
}
beats() { "$NATS" -s "$URL" object ls TBKT_DETECT_STATE 2>/dev/null | grep -o 'detect:beat/[0-9a-f-]*' | sort -u | tr '\n' ' '; }
beat() { # SECONDS: a start of A on the unit of timers alone, run that long
  start A VEJAS_ROOT="$WORK/root-beat"
  await 30 is A running || bad "A never ran the beat: $(status A) $(field A last_error)"
  sleep "$1"
}
# the version before reads the stream, and leaves a snapshot that stands there
start A VEJAS_ROOT="$WORK/root-beat-reads"
await 30 is A running || bad "A never ran the version that reads the stream: $(status A) $(field A last_error)"
pub pair p 20 > /dev/null
await 20 all_alerted p 20 || bad "the pairs never alerted: $(tally p 20)"
stop A
beat 3; stop A
# the next holding takes the key past revision 90, the one after it past
# 100, whose name, 10x-..., comes before 9x-... as text
raise_to 90; beat 3; stop A
raise_to 100; beat 10; stop A
echo "    · kept before the fourth start: $(beats)"
beat 3
AGO=$(grep -o 'detect:beat: restored its snapshot ([^)]*)' "$WORK/b5-A.log" | tail -1 | grep -o 'taken [0-9]*s' | grep -o '[0-9]*')
# the third holding stored its last snapshot as it stopped, a second or two
# ago; the second, more than 10 s ago
if [ -n "$AGO" ] && [ "$AGO" -le 6 ]; then
  ok "the fourth start restores the snapshot taken last, $AGO s ago"
else
  bad "the fourth start restores a snapshot taken ${AGO:-?} s ago, not the last one"
fi
KEPT=$(beats)
if [ -n "$KEPT" ] && [ "$(echo "$KEPT" | wc -w)" -le 3 ]; then
  ok "the store keeps $(echo "$KEPT" | wc -w) of the unit's snapshots: $KEPT"
else
  bad "the store keeps $(echo "$KEPT" | wc -w) of the unit's snapshots: $KEPT"
fi
stop A
start A VEJAS_ROOT="$WORK/root-beat-reads"
await 30 is A running || bad "A never ran the version that reads the stream again: $(status A) $(field A last_error)"
pub pair q 20 > /dev/null
await 20 all_alerted q 20
alerted q 20 "the version that reads the stream, put back"
alerted p 20 "the pairs it read before"
[ "$DUPS" = 0 ] && ok "none of those alerted again" || bad "$DUPS of those alerted again"
UNIT="detect:seq"

echo "B6 a NATS user that may not list the stream's consumers"
refused() { # SUBJECT...: the server's configuration, where the user may publish to all but these
  local deny=""
  for subject in "$@"; do deny="$deny${deny:+, }\"$subject\""; done
  cat > "$WORK/b6.conf" <<EOF
listen: "127.0.0.1:-1"
jetstream { store_dir: "$WORK/js-b6" }
accounts {
  APP {
    jetstream: enabled
    users [
      { user: "app", password: "app", permissions: {
          publish: { allow: [">"], deny: [$deny] },
          subscribe: { allow: [">"] } } }
    ]
  }
}
EOF
}
refused '$JS.API.CONSUMER.LIST.>' '$JS.API.CONSUMER.NAMES.>'
AUTH="app:app"
fresh b6 "$WORK/b6.conf"
# what the stateless unit passes on; stop_all stops it with the phase, as it does a publisher
timeout 600 "$NATS" -s "$URL" sub vxb.opens --raw > "$WORK/b6-opens.txt" 2>/dev/null & PUB_PID=$!
start A VEJAS_ROOT="$WORK/root-perms"
await 30 stream_state > /dev/null || bad "the stream was never made: $(tail -3 "$WORK/b6-A.log")"
pub pair p 20 > /dev/null
opened() { [ "$(grep -c '"id"' "$WORK/b6-opens.txt")" -ge "$1" ]; }
if await 40 opened 20; then
  ok "the stateless unit passes every event on, on its durable alone"
else
  bad "the stateless unit passed $(grep -c '"id"' "$WORK/b6-opens.txt") of 20 events on: $(UNIT=detect:seen field A last_error)"
fi
grep -q 'detect:seen: the consumers of TBKT cannot be listed .*it reads its durable detect_seen alone' "$WORK/b6-A.log" \
  && ok "its log says it reads its durable alone" || bad "its log says nothing of it"
# names_it SUBJECT: the unit says that this request had no answer, and the
# permission it takes
names_it() { local said; said=$(field A last_error); matches -F "$1" <<< "$said" && matches -F 'timed out' <<< "$said"; }
if await 30 names_it '$JS.API.CONSUMER.LIST.TBKT' && ! is A running; then
  ok "the unit with state does not start, and /topology names the permission it needs"
else
  bad "the unit with state is $(status A): $(field A last_error)"
fi
for request in STREAM.INFO.TBKT STREAM.MSG.GET.TBKT 'CONSUMER.INFO.TBKT.*' STREAM.CREATE.OBJ_TBKT_DETECT_STATE; do
  stop A
  refused "\$JS.API.$request"; kill -HUP "$NP"
  # the account has no store yet, for the last one
  "$NATS" -s "$URL" object rm TBKT_DETECT_STATE -f > /dev/null 2>&1
  start A VEJAS_ROOT="$WORK/root-perms"
  if await 30 names_it "\$JS.API.$request" && ! is A running; then
    ok "so for $request"
  else
    bad "refused $request, the unit with state is $(status A): $(field A last_error)"
  fi
done
refused; kill -HUP "$NP"
if await 40 is A running; then ok "refused nothing, it runs"; else bad "refused nothing, the unit is $(status A): $(field A last_error)"; fi
AUTH=""

echo "B7 an object of the unit's name that holds no snapshot"
fresh b7
start A
await 30 runs A || bad "A never ran the sequence: $(status A)"
pub pair p 20 > /dev/null
await 20 all_alerted p 20
stop A
printf 'not a snapshot' > "$WORK/junk.bin"
"$NATS" -s "$URL" object put TBKT_DETECT_STATE "$WORK/junk.bin" --name 'detect:seq/junk' -f > /dev/null 2>&1 \
  || bad "the object could not be put"
start A
if await 30 runs A; then
  ok "A runs the sequence beside it"
else
  bad "A never ran the sequence beside it: $(status A), $(field A last_error)"
fi
grep -q 'the object detect:seq/junk of TBKT_DETECT_STATE holds no snapshot' "$WORK/b7-A.log" \
  && ok "the log says it is left aside" || bad "the log says nothing of it"
grep -q 'detect:seq: restored its snapshot' "$WORK/b7-A.log" && ok "A restored its own snapshot" || bad "A restored no snapshot"
pub pair q 20 > /dev/null
await 20 all_alerted q 20
alerted q 20 "the pairs after"
"$NATS" -s "$URL" object info TBKT_DETECT_STATE 'detect:seq/junk' > /dev/null 2>&1 \
  && ok "the object is left where it is" || bad "the object is gone"
# opened PREFIX: 20 pairs opened, that A reads and has in its last snapshot
opened() {
  pub opened "$1" 20 > /dev/null
  await 20 read_all A || bad "A never read what was opened"
  stop A
}
# again PREFIX WHAT LOG: A starts on a store that lost what it held of the unit
again() {
  start A
  if await 30 runs A; then ok "A runs with $2"; else bad "A never ran with $2: $(status A), $(field A last_error)"; fi
  matches "detect:seq: $3: the unit reads $STREAM again, all it holds from seq 1," < "$WORK/b7-A.log" && ok "its log says it" || bad "its log says nothing of it"
  [ "$(resets A)" = 0 ] && ok "nothing counted in streams_reset" || bad "streams_reset is $(resets A), wanted 0"
  metrics_of A | matches "vejas_detect_rebuilt_total{unit=\"$UNIT\"} 1" && ok "vejas_detect_rebuilt_total=1" \
    || bad "the rebuild is not counted: $(metrics_of A | grep -F vejas_detect_rebuilt_total)"
  pub closed "$1" 20 > /dev/null
  await 20 all_alerted "$1" 20
  alerted "$1" 20 "the pairs opened before"
  for prefix in p q r; do alerted "$prefix" 20 "the pairs $prefix"; [ "$DUPS" = 0 ] || bad "$DUPS of them alerted again"; done
}
opened r
stop A
"$NATS" -s "$URL" stream purge OBJ_TBKT_DETECT_STATE --subject '$O.TBKT_DETECT_STATE.C.>' -f > /dev/null 2>&1 \
  || bad "the bytes could not be purged"
again r "the bytes of its snapshots gone" 'its snapshot .* its bytes are gone: [^:]*'
opened s
"$NATS" -s "$URL" stream purge OBJ_TBKT_DETECT_STATE -f > /dev/null 2>&1 || bad "the store could not be purged"
again s "nothing in its store" 'it read TBKT up to seq [0-9]*, and TBKT_DETECT_STATE holds no snapshot of it'
only_as && ok "its consumer is the only one of the unit" || bad "the unit's consumers are $(readers), it reads $(consumer A)"

echo "B10 killed with half of a backlog read, its snapshot gone"
fresh b10
NOW=$(date +%s)
# gaps: how many of g5 to g185 did not alert, and how many alerts came twice
gaps() { python3 -c 'import collections, json, sys
seen = collections.Counter(json.loads(line)["id"] for line in open(sys.argv[1]) if line.startswith("{"))
print(sum(not seen["g%d" % i] for i in range(5, 190, 10)), sum(n - 1 for n in seen.values()))' "$WORK/b10.txt"; }
all_gaps() { [ "$(gaps)" = "0 0" ]; }
long() { start A VEJAS_ROOT="$WORK/root-gap" VEJAS_IDLE_CLOSE_SECS=60; }
long
await 30 runs A || bad "A never ran the absence: $(status A), $(field A last_error)"
python3 "$WORK/gap.py" "$NATS_PORT" "$NOW" 0 100
await 20 read_all A || bad "A never read the first half"
kill -9 "${PID[A]}"; wait "${PID[A]}" 2>/dev/null; PID[A]=""
python3 "$WORK/gap.py" "$NATS_PORT" "$NOW" 100 200
"$NATS" -s "$URL" stream purge OBJ_TBKT_DETECT_STATE --subject '$O.TBKT_DETECT_STATE.C.>' -f > /dev/null 2>&1 \
  || bad "the bytes could not be purged"
[ -n "$(python3 "$WORK/later.py" "$NATS" "$URL")" ] || bad "no snapshot to date later"
long
await 30 runs A || bad "A never ran again: $(status A), $(field A last_error)"
grep -q 'detect:seq: its snapshot .* its bytes are gone: .*: the unit reads TBKT again' "$WORK/b10-A.log" \
  && ok "the state is read again" || bad "the log says no rebuild"
if await 20 all_gaps; then ok "the 19 alerts came, once each"; else bad "missing and doubled alerts: $(gaps)"; fi

echo "B8 a start that comes late: its lease aged out meanwhile"
fresh b8
# the consumers in the order they are made
timeout 600 "$NATS" -s "$URL" sub '$JS.EVENT.ADVISORY.CONSUMER.CREATED.>' --raw > "$WORK/b8-made.txt" 2>/dev/null & PUB_PID=$!
start A
await 30 runs A || bad "A never ran the sequence: $(status A)"
pub pair p 20 > /dev/null
await 20 all_alerted p 20
stop A
# B's request for its consumer waits 6 s on its way, and what B sends after
# it, the renewals of its lease too
mkdir "$WORK/b8-proxy"
echo '[{"name": "late", "subject": "$JS.API.CONSUMER.DURABLE.CREATE.*", "contains": "detect:seq", "action": "delay", "secs": 6}]' > "$WORK/b8-proxy/rules.json"
python3 e2e/nats-proxy.py "$WORK/b8-proxy" "$NATS_PORT" 2> "$WORK/b8-proxy.log" & PROXY_PID=$!
await 10 test -s "$WORK/b8-proxy/port" || bad "the proxy never said its port: $(tail -3 "$WORK/b8-proxy.log")"
start B NATS_URL="nats://127.0.0.1:$(cat "$WORK/b8-proxy/port")"
await 30 test -s "$WORK/b8-proxy/fired" || bad "B asked for no consumer: $(status B), $(field B last_error)"
LATE=$(grep -o 'detect-seq-[0-9a-f-]*' "$WORK/b8-proxy/fired" | head -1)
start A
await 30 runs A || bad "A never took the unit: $(status A), $(field A last_error)"
last_made() { [ "$(grep -o 'detect-seq-[0-9a-f-]*' "$WORK/b8-made.txt" | tail -1)" = "$1" ]; }
if await 15 last_made "$LATE"; then
  ok "B's consumer was made after A took the unit"
else
  bad "B's consumer $LATE was not the last made: $(grep -o 'detect-seq-[0-9a-f-]*' "$WORK/b8-made.txt" | tr '\n' ' ')"
fi
if await 10 only_as; then ok "B deleted it: A's is the only one of the unit"; else bad "the unit's consumers are $(readers), A reads $(consumer A)"; fi
is B standby && ok "B stands by" || bad "B is $(status B)"
pub pair q 20 > /dev/null
await 20 all_alerted q 20
alerted q 20 "the pairs after"

echo "B9 the snapshot an earlier release left, under the unit's name alone"
fresh b9
start A
await 30 runs A || bad "A never ran the sequence: $(status A)"
pub pair p 20 > /dev/null
await 20 all_alerted p 20
stop A
# the unit's snapshot as a release with no lease stores it, taken long ago
printf '{"version":"earlier","seq":1,"taken_at":1000,"bytes":2}\n{}' > "$WORK/left.bin"
"$NATS" -s "$URL" object put TBKT_DETECT_STATE "$WORK/left.bin" --name detect:seq -f > /dev/null 2>&1 \
  || bad "the object could not be put"
there() { "$NATS" -s "$URL" object info TBKT_DETECT_STATE detect:seq > /dev/null 2>&1; }
# then_runs PREFIX: A starts, takes pairs, and stops with a snapshot of its own
then_runs() {
  start A
  await 30 runs A || bad "A never ran the sequence: $(status A), $(field A last_error)"
  pub pair "$1" 20 > /dev/null
  await 20 all_alerted "$1" 20
  alerted "$1" 20 "the pairs after"
  stop A
}
for prefix in q r; do
  then_runs "$prefix"
  there && ok "what the earlier release left is still there" || bad "what the earlier release left is gone"
done
alerted p 20 "the pairs before"
[ "$DUPS" = 0 ] && ok "A goes on from its own: none of those alerted again" || bad "$DUPS of those alerted again"

if [ "$fail" != 0 ]; then
  for f in "$WORK"/b*-?.log; do echo "--- $(basename "$f")"; grep -E 'detect:|lease' "$f" | grep -v 'renewed late' | tail -10; done
  echo "FAIL"
  exit 1
fi
echo "PASS"
