#!/bin/bash
# Two runtimes on one bus run the same detect units (ADR-0020, amendment of
# 2026-12-10): a sequence, which keeps state, and a filter, which keeps none.
# Pairs (an Opened, then its Closed half a second later) are published at
# RATE pairs a second throughout, and an order every tenth pair.
#
#   K1 both run      SECS seconds (120) at RATE (100): one runtime holds the
#                    sequence's lease and reads a consumer of its holding, the
#                    other stands by. Every pair alerts, once. The filter runs
#                    on both, on its one durable: every order alerts, once
#   K2 clean stop    the holder is stopped under load: the other takes the
#                    lease at once, from its last snapshot, and no pair is lost
#   K3 kill -9       the holder is killed under load: the other takes the
#                    lease once it aged out, and no pair is lost
#   K4 frozen        the holder is stopped (SIGSTOP) past the TTL, then
#                    continued: the other takes the lease, and the frozen one
#                    pulls nothing of the new holder's consumer, which delivers
#                    nothing twice, and stands by. No pair is lost
#   K5 edited        the sequence's file is made a stateless unit, then given
#                    its state back: the stateless one runs on both, on the
#                    durable, from where the sequence stood, and alerts on no
#                    event of before; it deletes no consumer of a holding,
#                    which a runtime that still runs the version with state
#                    may read. The sequence then runs on one, from its
#                    snapshot, deletes the others, and alerts no pair of
#                    before again
#
# A handoff may alert some pairs twice, those the new holder replays from the
# last snapshot: each phase counts them, and K1 has none.
#
#   e2e/detect-lease.sh        (after cargo build --release --manifest-path core/Cargo.toml)
#   VEJAS_BIN=path e2e/detect-lease.sh     another build of the runtime
#   NATSD=path e2e/detect-lease.sh         another nats-server
#   SECS=30 RATE=50 e2e/detect-lease.sh    a shorter K1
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
SECS="${SECS:-120}"; RATE="${RATE:-100}"
TTL=10
STREAM=TLEASE
WORK="$(mktemp -d)"
ROOT="$WORK/root"; mkdir -p "$ROOT/detects"
declare -A PID PORT
NP=""; SUB_PID=""; BIG_PID=""; PUB_PID=""; OPENS_PID=""
fail=0
ok()  { echo "  ✓ $1"; }
bad() { echo "  ✗ $1"; fail=1; }
cleanup() {
  for p in "${PID[@]}"; do [ -n "$p" ] && { kill -CONT "$p"; kill -9 "$p"; } 2>/dev/null; done
  for p in "$PUB_PID" "$SUB_PID" "$BIG_PID" "$OPENS_PID" "$NP"; do [ -n "$p" ] && kill "$p" 2>/dev/null; done
  wait 2>/dev/null
  rm -rf "$WORK"
}
trap cleanup EXIT
now() { date +%s.%N; }
since() { python3 -c "import sys; print(f'{float(sys.argv[2]) - float(sys.argv[1]):.1f}')" "$1" "$2"; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

cat > "$ROOT/detects/seq.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Opened:
    id: str
event Closed:
    id: str

stream Opens = Opened
    .from(Bus, topic: "vxk.opened")

stream Closes = Closed
    .from(Bus, topic: "vxk.closed")

stream OpenThenClose = Opened as o
    -> Closed where id == o.id as c
    .within(10m)
    .emit(id: c.id)
    .to(Bus, topic: "vxk.seq_alerts")
VPL
cat > "$ROOT/detects/big.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
    total: float

stream Orders = Order
    .from(Bus, topic: "vxk.orders")

stream Big = Order
    .where(total > 100.0)
    .emit(id: id)
    .to(Bus, topic: "vxk.big")
VPL

# pub.py PREFIX RATE SECS: RATE pairs a second for SECS seconds, ids PREFIX0,
# PREFIX1...: an Opened, then its Closed half a second later, and an Order
# every tenth pair, over the NATS protocol with no client library. Prints how
# many pairs it published once the server answered a PING after the last.
cat > "$WORK/pub.py" <<'PY'
import collections, json, socket, sys, time
url, prefix, rate, secs = sys.argv[1], sys.argv[2], float(sys.argv[3]), float(sys.argv[4])
host, port = url.rsplit("/", 1)[-1].split(":")
s = socket.create_connection((host, int(port)))
s.recv(4096)
s.sendall(b'CONNECT {"verbose":false,"pedantic":false,"name":"detect-lease"}\r\n')
def pub(subject, payload):
    body = json.dumps(payload, separators=(",", ":")).encode()
    s.sendall(b"PUB " + subject.encode() + b" " + str(len(body)).encode() + b"\r\n" + body + b"\r\n")
n = int(rate * secs)
closes = collections.deque()
t0 = time.monotonic()
i = 0
while i < n or closes:
    at = time.monotonic() - t0
    while i < n and i / rate <= at:
        pub("vxk.opened", {"event_type": "Opened", "id": f"{prefix}{i}"})
        closes.append((i / rate + 0.5, i))
        if i % 10 == 0:
            pub("vxk.orders", {"event_type": "Order", "id": f"{prefix}{i}", "total": 500.0})
        i += 1
    while closes and closes[0][0] <= at:
        pub("vxk.closed", {"event_type": "Closed", "id": f"{prefix}{closes.popleft()[1]}"})
    time.sleep(0.002)
s.sendall(b"PING\r\n")
got = b""
while b"PONG" not in got:
    got += s.recv(4096)
print(n)
PY
# alerts.py FILE PREFIX N [EVERY]: of the ids PREFIX0..PREFIX(N-1), every
# EVERY-th, how many never alerted, how many alerts were duplicates, and the
# first ids missing
cat > "$WORK/alerts.py" <<'PY'
import collections, json, sys
path, prefix, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
every = int(sys.argv[4]) if len(sys.argv) > 4 else 1
seen = collections.Counter()
for line in open(path, errors="replace"):
    try:
        alert = json.loads(line)
    except ValueError:
        continue
    if isinstance(alert, dict) and str(alert.get("id", "")).startswith(prefix):
        seen[alert["id"]] += 1
ids = [f"{prefix}{k}" for k in range(0, n, every)]
missing = [i for i in ids if seen[i] == 0]
print(len(missing), sum(seen[i] - 1 for i in ids if seen[i] > 1), " ".join(missing[:5]))
PY

"$NATSD" -js -sd "$WORK/js" -a 127.0.0.1 -p -1 > "$WORK/nats.log" 2>&1 & NP=$!
NATS_PORT=""
for _ in $(seq 100); do
  NATS_PORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$WORK/nats.log" | grep -o '[0-9]*$')
  [ -n "$NATS_PORT" ] && break
  sleep 0.1
done
[ -n "$NATS_PORT" ] || { echo "nats-server never said its port: $(tail -3 "$WORK/nats.log")"; exit 1; }
URL="nats://127.0.0.1:$NATS_PORT"
until "$NATS" -s "$URL" rtt > /dev/null 2>&1; do sleep 0.1; done
echo "nats-server $("$NATSD" --version 2>/dev/null | grep -o 'v[0-9][0-9.]*'), runtime $BIN"
timeout 1200 "$NATS" -s "$URL" sub vxk.seq_alerts --raw > "$WORK/seq.txt" 2>/dev/null & SUB_PID=$!
timeout 1200 "$NATS" -s "$URL" sub vxk.big --raw > "$WORK/big.txt" 2>/dev/null & BIG_PID=$!
sleep 0.3

start() { # INSTANCE: a runtime, its log in $WORK/INSTANCE.log
  PORT[$1]=$(free_port)
  env VEJAS_INSTANCE="$1" VEJAS_LEASE_TTL_SECS="$TTL" VEJAS_ROOT="$ROOT" NATS_URL="$URL" \
    VEJAS_STREAM="$STREAM" VEJAS_SUBJECT_ROOT=vxk VEJAS_HTTP_ADDR="127.0.0.1:${PORT[$1]}" \
    VEJAS_ACK_WAIT_SECS=5 VEJAS_SNAPSHOT_SECS=1 VEJAS_IDLE_CLOSE_SECS=0 \
    "$BIN" >> "$WORK/$1.log" 2>&1 &
  PID[$1]=$!
  local deadline=$((SECONDS + 30))
  until curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:${PORT[$1]}/healthz"; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "$1 never answered: $(tail -5 "$WORK/$1.log")"; exit 1; }
    sleep 0.1
  done
}
unit() { # INSTANCE UNIT FIELD: the field of the unit in the instance's /topology
  curl -sf --max-time 2 "http://127.0.0.1:${PORT[$1]}/topology" 2>/dev/null | python3 -c "
import json, sys
d = {u['name']: u for u in json.load(sys.stdin)['detects']}
print(d.get(sys.argv[1], {}).get(sys.argv[2]))" "$2" "$3" 2>/dev/null
}
status() { unit "$1" detect:seq status; }
other() { if [ "$1" = A ]; then echo B; else echo A; fi; }
# holder: the instance that runs the sequence while the other stands by; with
# no lease (an earlier release), both run it, and it says A (the phases take A
# too when one of them is restarting)
holder() {
  local a b; a=$(status A); b=$(status B)
  if [ "$a" = running ] && [ "$b" = standby ]; then echo A
  elif [ "$b" = running ] && [ "$a" = standby ]; then echo B
  elif [ "$a" = running ] && [ "$b" = running ]; then echo A
  else return 1; fi
}
await() { # SECONDS COMMAND...: true once the command is, false after the seconds
  local deadline=$((SECONDS + $1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.1; done
}
is() { [ "$(status "$1")" = "$2" ]; }
# consumer INSTANCE: the consumer the instance's sequence reads, its durable
# for a release that does not say
consumer() { local c; c=$(unit "$1" detect:seq consumer); [ -z "$c" ] || [ "$c" = None ] && c=detect_seq; echo "$c"; }
info() { # CONSUMER FIELD...: fields of the consumer, as nats consumer info gives them
  "$NATS" -s "$URL" consumer info "$STREAM" "$1" --json 2>/dev/null | python3 -c "
import json, sys
c = json.load(sys.stdin)
print(' '.join(str(eval('c' + ''.join(f'[{k!r}]' for k in f.split('.')))) for f in sys.argv[1:]))" "${@:2}" 2>/dev/null
}
fetched() { # INSTANCE: the messages its sequence pulled, since it started
  curl -sf --max-time 2 "http://127.0.0.1:${PORT[$1]}/metrics" 2>/dev/null \
    | awk '/^vejas_fetch_messages_total\{unit="detect:seq"\}/ { print $2 }'
}
publish() { # PREFIX SECS: in the background, RATE pairs a second
  python3 "$WORK/pub.py" "$URL" "$1" "$RATE" "$2" > "$WORK/$1.n" 2> "$WORK/$1.err" & PUB_PID=$!
}
# published PREFIX: once the publisher is done, N is how many pairs it published
published() { wait "$PUB_PID"; PUB_PID=""; N=$(cat "$WORK/$1.n"); [ -n "$N" ] || { echo "the publisher failed: $(cat "$WORK/$1.err")"; exit 1; }; }
tally() { python3 "$WORK/alerts.py" "$WORK/seq.txt" "$1" "$2"; }
all_alerted() { [ "$(tally "$1" "$2" | cut -d' ' -f1)" = 0 ]; }
# settle PREFIX N: every pair alerted, or what is missing after 60 s
settle() { await 60 all_alerted "$1" "$2"; }
# phase PREFIX N: say what alerted of the phase's pairs
phase() {
  local missing dups first
  read -r missing dups first < <(tally "$1" "$2")
  if [ "$missing" = 0 ]; then ok "all $2 pairs alerted"; else bad "$missing of $2 pairs never alerted (first: $first)"; fi
  DUPS=$dups
}

start A; start B
await 30 holder > /dev/null || { bad "neither runs the sequence: A=$(status A), B=$(status B)"; exit 1; }

echo "K1 two runtimes, one sequence: $RATE pairs/s for $SECS s"
H=$(holder) || H=A; S=$(other "$H")
# with no lease, both run the sequence: the handoffs below are only stops
LEASED=0
if is "$S" standby; then
  LEASED=1
  ok "$H runs the sequence and $S stands by"
else
  bad "both run the sequence: A=$(status A), B=$(status B)"
fi
C1=$(consumer "$H")
[[ "$C1" =~ ^detect-seq-[0-9]+-[0-9a-f]{16}$ ]] && ok "$H reads the consumer of its holding: $C1" || bad "$H reads $C1, not a consumer of its holding"
if [ "$LEASED" = 1 ]; then
  [ "$(unit "$S" detect:seq consumer)" = None ] && ok "$S reads none" || bad "$S reads $(unit "$S" detect:seq consumer)"
fi
publish k1- "$SECS"
published k1-; N1=$N
settle k1- "$N1"
phase k1- "$N1"
[ "$DUPS" = 0 ] && ok "no pair alerted twice" || bad "$DUPS alerts were duplicates, with no handoff"
read -r bmiss bdups bfirst < <(python3 "$WORK/alerts.py" "$WORK/big.txt" k1- "$N1" 10)
[ "$bmiss" = 0 ] && [ "$bdups" = 0 ] && ok "the filter: every order alerted once ($(( (N1 + 9) / 10 )))" \
  || bad "the filter: $bmiss orders never alerted (first: $bfirst), $bdups twice"
# a release that does not say which consumer a unit reads: its durable
big_on() { local c; c=$(unit "$1" detect:big consumer); [ "$LEASED" = 0 ] && [ "$c" = None ] && c=detect_big; echo "$c"; }
[ "$(unit A detect:big status)" = running ] && [ "$(unit B detect:big status)" = running ] \
  && [ "$(big_on A)" = detect_big ] && [ "$(big_on B)" = detect_big ] \
  && ok "the filter runs on both, on its one durable detect_big" \
  || bad "the filter: A=$(unit A detect:big status) on $(unit A detect:big consumer), B=$(unit B detect:big status) on $(unit B detect:big consumer)"
SPLIT=$(for i in A B; do curl -sf "http://127.0.0.1:${PORT[$i]}/metrics" | awk -v i="$i" '/^vejas_fetch_messages_total\{unit="detect:big"\}/ { printf "%s took %s ", i, $2 }'; done)
echo "    · the filter's orders: $SPLIT"
echo "    · duplicates: $DUPS"

echo "K2 a clean stop of the holder, under load"
H=$(holder) || H=A; S=$(other "$H")
publish k2- 20
sleep 5
T0=$(now)
kill "${PID[$H]}"
if [ "$LEASED" = 0 ]; then
  bad "no lease to hand over: $S runs the sequence as it did"
elif await 15 is "$S" running; then
  T1=$(now)
  TAKE=$(since "$T0" "$T1")
  python3 -c "import sys; sys.exit(0 if float(sys.argv[1]) <= 4.0 else 1)" "$TAKE" \
    && ok "$S took the lease $TAKE s after the stop: the holder released it" \
    || bad "$S took the lease $TAKE s after the stop, past 4 s: the holder did not release it"
else
  bad "$S never ran the sequence: $(status "$S")"
fi
wait "${PID[$H]}" 2>/dev/null; PID[$H]=""
grep -q 'detect:seq: it stops: its last snapshot stands for stream seq' "$WORK/$H.log" \
  && ok "$H took its last snapshot as it stopped" || bad "$H took no last snapshot as it stopped"
published k2-; N2=$N
settle k2- "$N2"
phase k2- "$N2"
echo "    · duplicates: $DUPS"
start "$H"
await 10 is "$H" standby && ok "$H, started again, stands by" || bad "$H, started again, is $(status "$H")"

echo "K3 a kill -9 of the holder, under load"
H=$(holder) || H=A; S=$(other "$H")
publish k3- 30
sleep 5
T0=$(now)
kill -9 "${PID[$H]}"; wait "${PID[$H]}" 2>/dev/null; PID[$H]=""
if [ "$LEASED" = 0 ]; then
  bad "no lease to hand over: $S runs the sequence as it did"
elif await $((TTL + 10)) is "$S" running; then
  TAKE=$(since "$T0" "$(now)")
  python3 -c "import sys; t = float(sys.argv[1]); sys.exit(0 if 2 * int(sys.argv[2]) / 3 - 1 <= t <= int(sys.argv[2]) + 6 else 1)" "$TAKE" "$TTL" \
    && ok "$S took the lease $TAKE s after the kill, once it aged out (TTL $TTL s)" \
    || bad "$S took the lease $TAKE s after the kill (TTL $TTL s)"
else
  bad "$S never ran the sequence: $(status "$S")"
fi
published k3-; N3=$N
settle k3- "$N3"
phase k3- "$N3"
echo "    · duplicates: $DUPS"
start "$H"
await 10 is "$H" standby && ok "$H, started again, stands by" || bad "$H, started again, is $(status "$H")"

echo "K4 the holder frozen past its lease, then continued, under load"
H=$(holder) || H=A; S=$(other "$H")
OLD=$(consumer "$H")
publish k4- 40
sleep 5
kill -STOP "${PID[$H]}"
T0=$(now)
if [ "$LEASED" = 0 ]; then
  bad "no lease to hand over: $S runs the sequence as it did"
elif await $((TTL + 10)) is "$S" running; then
  ok "$S took the lease $(since "$T0" "$(now)") s after $H froze"
else
  bad "$S never ran the sequence while $H was frozen: $(status "$S")"
fi
NEW=$(consumer "$S")
# frozen TTL + 6 s in all: the new holder has run a few seconds
sleep "$(python3 -c "import sys; print(max(1.0, float(sys.argv[1]) + 6 - float(sys.argv[2])))" "$TTL" "$(since "$T0" "$(now)")")"
kill -CONT "${PID[$H]}"
echo "    · $H continued after $(since "$T0" "$(now)") s frozen"
await 10 is "$H" standby && ok "$H stands by once continued" || bad "$H is $(status "$H") once continued"
sleep 2
F1=$(fetched "$H")
sleep 8
F2=$(fetched "$H")
[ -n "$F1" ] && [ "$F1" = "$F2" ] && ok "$H pulled nothing from 2 s after it continued to 10 s after ($F1 in all)" \
  || bad "$H pulled $F1 then $F2 messages after it continued"
grep -q 'detect:seq: its lease is lost' "$WORK/$H.log" && ok "$H's log says its lease is lost" || bad "$H's log does not say its lease is lost"
published k4-; N4=$N
settle k4- "$N4"
phase k4- "$N4"
echo "    · duplicates: $DUPS"
if [ "$NEW" != "$OLD" ]; then
  read -r redelivered acking pending < <(info "$NEW" num_redelivered num_ack_pending num_pending)
  [ "$redelivered" = 0 ] && ok "$S's consumer $NEW delivered nothing twice: $H took none of its messages" \
    || bad "$S's consumer $NEW delivered ${redelivered:-?} messages twice (ack pending ${acking:-?}, pending ${pending:-?})"
  info "$OLD" name > /dev/null && bad "$H's consumer $OLD is still there" || ok "$H's consumer $OLD is gone"
else
  bad "$S reads $NEW, as $H did: the consumer is shared"
fi
LEFT=$("$NATS" -s "$URL" consumer ls "$STREAM" --names 2>/dev/null | grep -cE '^detect[-_]seq')
[ "$LEFT" = 1 ] && ok "one consumer of the sequence is left on the stream" || bad "$LEFT consumers of the sequence are on the stream: $("$NATS" -s "$URL" consumer ls "$STREAM" --names 2>/dev/null | tr '\n' ' ')"

echo "K5 the sequence made stateless, then given its state back"
seq_consumers() { "$NATS" -s "$URL" consumer ls "$STREAM" --names 2>/dev/null | grep -E '^detect[-_]seq' | sort | tr '\n' ' '; }
# alerted PREFIXES...: the alerts of the sequence, of pairs of these phases
alerted() { python3 -c "
import json, sys
n = 0
for line in open(sys.argv[1], errors='replace'):
    try: a = json.loads(line)
    except ValueError: continue
    n += isinstance(a, dict) and str(a.get('id', '')).startswith(tuple(sys.argv[2:]))
print(n)" "$WORK/seq.txt" "$@"; }
# reload: both runtimes read the edited file again
reload() { for i in A B; do curl -sf --max-time 5 -X POST -o /dev/null "http://127.0.0.1:${PORT[$i]}/reload" || bad "$i did not reload"; done; }
BEFORE5=$(alerted k1- k2- k3- k4-)
timeout 600 "$NATS" -s "$URL" sub vxk.opens --raw > "$WORK/opens.txt" 2>/dev/null & OPENS_PID=$!
sleep 0.3
cp "$ROOT/detects/seq.vpl" "$WORK/seq.vpl"
cat > "$ROOT/detects/seq.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Opened:
    id: str

stream Opens = Opened
    .from(Bus, topic: "vxk.opened")

stream Seen = Opened
    .where(id != "")
    .emit(id: id)
    .to(Bus, topic: "vxk.opens")
VPL
reload
both_on() { [ "$(status A)" = running ] && [ "$(status B)" = running ] \
  && [ "$(unit A detect:seq consumer)" = "$1" ] && [ "$(unit B detect:seq consumer)" = "$1" ]; }
if await 30 both_on detect_seq; then
  ok "the stateless one runs on both, on the durable detect_seq"
else
  bad "the stateless one: A=$(status A) on $(unit A detect:seq consumer), B=$(status B) on $(unit B detect:seq consumer)"
fi
sleep 3
LEFT=$(seq_consumers)
[[ "$LEFT" =~ ^detect-seq-[0-9]+-[0-9a-f]{16}\ detect_seq\ $ ]] \
  && ok "the durable is made, and the consumer of the holding before is left: $LEFT" || bad "the consumers of the sequence: $LEFT"
OLDN=$(grep -c '"k[1-4]-' "$WORK/opens.txt")
[ "$OLDN" = 0 ] && ok "no event of before alerted: it started where the sequence stood" \
  || bad "$OLDN events of before alerted: it did not start where the sequence stood"
publish k5- 5
published k5-; N5=$N
opens_done() { [ "$(python3 "$WORK/alerts.py" "$WORK/opens.txt" k5- "$N5" | cut -d' ' -f1)" = 0 ]; }
await 30 opens_done
read -r omiss odups ofirst < <(python3 "$WORK/alerts.py" "$WORK/opens.txt" k5- "$N5")
[ "$omiss" = 0 ] && [ "$odups" = 0 ] && ok "each of its $N5 events alerted once" \
  || bad "the stateless one: $omiss of $N5 events never alerted (first: $ofirst), $odups twice"
cp "$WORK/seq.vpl" "$ROOT/detects/seq.vpl"
reload
leased_again() { local h; h=$(holder) && is "$(other "$h")" standby && [[ "$(consumer "$h")" =~ ^detect-seq-[0-9]+-[0-9a-f]{16}$ ]] \
  && [ "$(consumer "$h")" != "$NEW" ]; }
if await 30 leased_again; then
  H=$(holder) || H=A; S=$(other "$H")
  ok "the sequence runs on $H again, on $(consumer "$H"), and $S stands by"
else
  bad "the sequence given its state back: A=$(status A) on $(unit A detect:seq consumer), B=$(status B)"
fi
one_left() { [ "$(seq_consumers | wc -w)" = 1 ]; }
await 15 one_left
LEFT=$(seq_consumers)
[[ "$LEFT" =~ ^detect-seq-[0-9]+-[0-9a-f]{16}\ $ ]] && ok "the durable and the consumer of the holding before are gone: $LEFT" || bad "the consumers of the sequence: $LEFT"
publish k6- 5
published k6-; N6=$N
settle k6- "$N6"
phase k6- "$N6"
echo "    · duplicates: $DUPS"
AFTER5=$(alerted k1- k2- k3- k4-)
[ "$AFTER5" = "$BEFORE5" ] && ok "no pair of before alerted again ($BEFORE5 alerts)" \
  || bad "pairs of before alerted again: $BEFORE5 alerts, then $AFTER5"

if [ "$fail" != 0 ]; then
  for i in A B; do echo "--- $i"; grep -E 'detect:seq|lease' "$WORK/$i.log" | tail -12; done
  echo "FAIL"
  exit 1
fi
echo "PASS"
