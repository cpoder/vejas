#!/bin/bash
# Detect-unit invariants (ADR-0031) — a VPL program under detects/, run by the
# embedded Varpulis engine, on a throwaway nats(-js)+runtime on disjoint ports.
#
#   D1 no-loss        a stateless detection (threshold) survives kill -9 mid-stream:
#                     every alert still arrives after restart (at-least-once,
#                     publish-before-ack, redelivery)
#   D2 sequence       a two-source SASE sequence with .within(2m) fires once per
#                     matching pair, judged in EVENT time: a start 3 min later in
#                     event time does not match, however soon it arrives — both
#                     when the events are consumed as they are published and
#                     when they reach the unit as one backlog (runtime paused
#                     during publication: a restart with a queue behind it)
#   D5 snapshot       a stateful sequence survives kill -9: the open sequences
#                     come back from the unit's snapshot (round A), and what was
#                     acked after the last snapshot is replayed from the bus
#                     (round B) — resume by sequence, ADR-0031 points 4-5
#   D6 count close    a count per address closes on the next event of its source
#                     past the window, from any address: a brute force whose
#                     attacker got in and stopped is still raised
#   D7 quiet source   a count on a source that goes silent still closes: past
#                     the idle grace (VEJAS_IDLE_CLOSE_SECS, 1 s here) the
#                     source's event time moves on with the wall clock
#   D8 absence        "no acknowledgement within 5s" is raised on subjects that
#                     go silent after the order, and not for an order acked
#   D9 absence, kill  an absence the unit was waiting out when killed -9 is
#                     still raised after the restart (from the snapshot), and an ack
#                     read before its order, across a restart, answers it
#   D10 and / or      `and` waits for two steps in either order, `or` for either
#                     of two, and a pattern one event completes emits at once
#   D11 timers        a detect of `timer(1s)` alone publishes beats on the bus, on
#                     the wall clock; a timer feeds a pattern (an order raised on
#                     its second beat); after kill -9 the beats resume on the
#                     schedule the snapshot kept, and the periods missed while
#                     the runtime was down are a loss (/topology, flow.events)
#   D12 timer replay  an order acked after the last snapshot and before kill -9
#                     replays ahead of the beats that came due while the runtime
#                     was down: it takes the catch-up beat, and alerts once
#   D13 NOT mid-pattern  `A -> NOT B -> C`: the C that comes next raises the
#                     orders no B followed, and only those, once each
#   D14 computed topic `.to(Bus, topic: dest)`: an alert whose subject is under
#                     the root goes there; one whose subject is not is alone a
#                     dead letter, with the reason, once, through a kill -9, and
#                     its replay keeps it
#   D15 join          `join()` pairs two sources by key: one side before a clean
#                     stop, or a kill -9, the other after it: one alert
#   D16 cap           with VEJAS_DETECT_MAX_RUNS=3, the sequences whose second step
#                     is late keep their places: it raises them, and the
#                     first steps not opened count in runs_dropped
#   D3 vpl-check      the engine's verdict on the CLI: ok / refused, with exit codes,
#                     and its warnings on stderr
#   D4 topology       /topology lists the units under "detects", lang vpl, running
#
# Redelivery latency is set low (VEJAS_ACK_WAIT_SECS=1) so the suite runs in
# seconds. No real credentials, no shared state; teardown by captured PID.
#   e2e/detect/run.sh
set -uo pipefail
cd "$(dirname "$0")/../.."
. e2e/lib.sh
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
BIN="${VEJAS_BIN:-$BIN}"   # VEJAS_BIN=path runs the suite against another build
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path core/Cargo.toml" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
export LLMFORMAT=1
# the root of this script, for its runtime and for each `vpl-check`
export VEJAS_SUBJECT_ROOT=vxt
NATS_P=4320; HTTP_P=8720
ports_free "$NATS_P" "$HTTP_P" || exit 1
URL="nats://127.0.0.1:$NATS_P"
WORK="$(mktemp -d)"
ROOT="$WORK/root"; mkdir -p "$ROOT/detects"
NATS_PID=""; RT_PID=""
fail=0
ok()   { echo "  ✓ $1"; }
bad()  { echo "  ✗ $1"; fail=1; }
cleanup() {
  # wait for the runtime to exit: its ports must be free for whoever runs next
  [ -n "$RT_PID" ] && { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; }
  [ -n "$NATS_PID" ] && { kill "$NATS_PID" 2>/dev/null; wait "$NATS_PID" 2>/dev/null; }
  rm -rf "$WORK"
}
trap cleanup EXIT

cat > "$ROOT/detects/threshold.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: int
    total: float

stream Orders = Order
    .from(Bus, topic: "vxt.orders")

stream Big = Order
    .where(total > 100.0)
    .emit(id: id, total: total)
    .to(Bus, topic: "vxt.alerts")
VPL

cat > "$ROOT/detects/lateral.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event SmbConnect:
    host: str
    target: str

event ServiceStart:
    host: str
    image: str

stream Net = SmbConnect
    .from(Bus, topic: "vxt.sysmon.net")

stream Proc = ServiceStart
    .from(Bus, topic: "vxt.sysmon.proc")

stream LateralMovement = SmbConnect as smb
    -> ServiceStart where host == smb.target as svc
    .within(2m)
    .emit(rule: "lateral_movement", from: smb.host, to: svc.host, image: svc.image)
    .to(Bus, topic: "vxt.lateral")
VPL

cat > "$ROOT/detects/bruteforce.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Auth:
    ip: str
    status: str

stream Logons = Auth
    .from(Bus, topic: "vxt.auth")

stream Failed = Auth
    .where(status == "failure")

stream Brute = Failed
    .partition_by(ip)
    .window(5m)
    .aggregate(ip: last(ip), n: count())
    .where(n >= 3)
    .emit(rule: "brute_force", ip: ip, n: n)
    .to(Bus, topic: "vxt.brute")
VPL

cat > "$ROOT/detects/quiet.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Vpn:
    ip: str
    status: str

stream Logons = Vpn
    .from(Bus, topic: "vxt.vpn")

stream Failed = Vpn
    .where(status == "failure")

stream Brute = Failed
    .partition_by(ip)
    .window(5s)
    .aggregate(ip: last(ip), n: count())
    .where(n >= 3)
    .emit(rule: "vpn_brute_force", ip: ip, n: n)
    .to(Bus, topic: "vxt.vpnbrute")
VPL

cat > "$ROOT/detects/unacked.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
event Ack:
    id: str

stream Orders = Order
    .from(Bus, topic: "vxt.shop.order")

stream Acks = Ack
    .from(Bus, topic: "vxt.shop.ack")

pattern Unacked =
    Order as o
    -> NOT Ack where id == o.id
    within 5s
    partition by id

stream Late = Unacked
    .emit(rule: "unacked", order: o.id)
    .to(Bus, topic: "vxt.unacked")
VPL

cat > "$ROOT/detects/andor.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
event Shipment:
    id: str
    carrier: str
event Invoice:
    id: str
    amount: float
event CardPayment:
    id: str
    amount: float
event Transfer:
    id: str
    amount: float
event CardDeclined:
    id: str
event TransferBounced:
    id: str

stream Orders = Order
    .from(Bus, topic: "vxt.ao.order")
stream Shipments = Shipment
    .from(Bus, topic: "vxt.ao.ship")
stream Invoices = Invoice
    .from(Bus, topic: "vxt.ao.invoice")
stream Cards = CardPayment
    .from(Bus, topic: "vxt.ao.card")
stream Transfers = Transfer
    .from(Bus, topic: "vxt.ao.transfer")
stream Declines = CardDeclined
    .from(Bus, topic: "vxt.ao.declined")
stream Bounces = TransferBounced
    .from(Bus, topic: "vxt.ao.bounced")

# shipped and invoiced, in either order
pattern ReadyToClose =
    Order as o
    -> (Shipment where id == o.id as s
        and Invoice where id == o.id as i)
    within 1h
    partition by id

stream Closable = ReadyToClose
    .emit(rule: "closable", order: o.id, carrier: s.carrier, amount: i.amount)
    .to(Bus, topic: "vxt.ao.out")

# paid by card or by transfer: both alternatives bind p
pattern Paid =
    Order as o
    -> (CardPayment where id == o.id as p
        or Transfer where id == o.id as p)
    within 1h
    partition by id

stream Payments = Paid
    .emit(rule: "paid", order: o.id, amount: p.amount)
    .to(Bus, topic: "vxt.ao.out")

# one event completes it: emitted at once, not on the next event
pattern PaymentFailed = CardDeclined as f or TransferBounced as f

stream Failures = PaymentFailed
    .emit(rule: "payment_failed", order: f.id)
    .to(Bus, topic: "vxt.ao.out")
VPL

# A detect of timers alone: no consumer, a beat a second on the bus.
cat > "$ROOT/detects/heartbeat.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

stream Beat = timer(1s)
    .emit(kind: "beat", at: timestamp)
    .to(Bus, topic: "vxt.beat")
VPL

# A timer feeding a pattern: an order is raised on its second beat.
cat > "$ROOT/detects/waited.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str

stream Orders = Order
    .from(Bus, topic: "vxt.tm.order")

stream Beat = timer(1s)
    .emit(kind: "beat")

pattern Waited =
    Order as o
    -> Beat
    -> Beat
    within 1m

stream Stale = Waited
    .emit(rule: "two_beats", order: o.id)
    .to(Bus, topic: "vxt.tm.stale")
VPL

# The same with a 2 s timer, for D12: the replayed order and the catch-up beat.
cat > "$ROOT/detects/replayed.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str

stream Orders = Order
    .from(Bus, topic: "vxt.rp.order")

stream Beat = timer(2s)
    .emit(at: timestamp)
    .to(Bus, topic: "vxt.rp.beat")

pattern Waited =
    Order as o
    -> Beat as b1
    -> Beat as b2
    within 1m

stream Stale = Waited
    .emit(rule: "two_beats", order: o.id, first: b1.at, second: b2.at)
    .to(Bus, topic: "vxt.rp.stale")
VPL

# A NOT between two steps: the next beat raises the orders not shipped before it.
cat > "$ROOT/detects/midnot.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
event Shipment:
    id: str
event Beat:
    n: int

stream Orders = Order
    .from(Bus, topic: "vxt.mn.order")
stream Shipments = Shipment
    .from(Bus, topic: "vxt.mn.ship")
stream Beats = Beat
    .from(Bus, topic: "vxt.mn.beat")

pattern Unshipped =
    Order as o
    -> NOT Shipment where id == o.id
    -> Beat as b
    within 1m

stream Stale = Unshipped
    .emit(rule: "unshipped", order: o.id, beat: b.n)
    .to(Bus, topic: "vxt.mn.stale")
VPL

start_nats() { "$NATSD" -js -sd "$WORK/js" -a 127.0.0.1 -p "$NATS_P" > /dev/null 2>&1 & NATS_PID=$!; sleep 0.5; }
# A unit with state runs under its lease (ADR-0020): after a kill -9, the
# runtime started again takes it once the key of the one killed aged out, the
# TTL after its last renewal, 2 s here. D11 and D12 wait 2.5 s before they
# start it again, and their units start at once, as with no lease.
start_rt() {
  VEJAS_ROOT="$ROOT" NATS_URL="$URL" VEJAS_STREAM=TTEST VEJAS_SUBJECT_ROOT=vxt \
    VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS=1 VEJAS_SNAPSHOT_SECS="${SNAP_SECS:-1}" \
    VEJAS_IDLE_CLOSE_SECS="${IDLE_SECS:-1}" VEJAS_LEASE_TTL_SECS=2 \
    "$BIN" >> "$WORK/rt.log" 2>&1 &
  RT_PID=$!
  until curl -sf -o /dev/null "http://127.0.0.1:$HTTP_P/healthz"; do sleep 0.05; done
  sleep 1.5
}
processed() { # unit -> events processed ok
  curl -s "http://127.0.0.1:$HTTP_P/metrics" | grep "vejas_events_processed_total{unit=\"$1\",result=\"ok\"}" | awk '{print $2}'
}
distinct_ids() { python3 - "$1" "$2" "${3:-}" <<'PY'
import json, sys
ids=set(); prefix=sys.argv[3]
for line in open(sys.argv[1], errors="replace"):
    line=line.strip()
    if not line.startswith("{"): continue
    try:
        v=json.loads(line)[sys.argv[2]]
        if str(v).startswith(prefix): ids.add(v)
    except Exception: pass
print(len(ids))
PY
}

echo "── D3 vpl-check"
want="vejas-runtime $(grep -m1 '^version' core/Cargo.toml | cut -d'"' -f2)"
# A binary without the flag starts a runtime here: give it nothing to reach.
out=$(NATS_URL=nats://127.0.0.1:1 VEJAS_ROOT="$WORK/none" timeout -k 2 5 "$BIN" --version 2>&1)
[ "$out" = "$want" ] && ok "--version answers and exits: $out" || bad "--version: expected '$want', got: $(printf '%s' "$out" | head -c 200)"
out=$("$BIN" vpl-check "$ROOT/detects/threshold.vpl" 2>&1); [ "$out" = "ok" ] && ok "threshold.vpl: ok" || bad "threshold.vpl: $out"
out=$("$BIN" vpl-check "$ROOT/detects/lateral.vpl" 2>&1); [ "$out" = "ok" ] && ok "lateral.vpl: ok" || bad "lateral.vpl: $out"
out=$("$BIN" vpl-check "$ROOT/detects/heartbeat.vpl" 2>&1); [ "$out" = "ok" ] && ok "heartbeat.vpl: ok (a timer validates as it runs)" || bad "heartbeat.vpl: $out"
out=$("$BIN" vpl-check "$ROOT/detects/midnot.vpl" 2>&1); [ "$out" = "ok" ] && ok "midnot.vpl: ok (a NOT between two steps)" || bad "midnot.vpl: $out"
printf 'event A:\n    id: int\nevent B:\n    id: int\n\npattern P = NOT A -> B within 1m\n\nstream S = P\n    .emit(x: 1)\n' > "$WORK/leadnot.vpl"
if "$BIN" vpl-check "$WORK/leadnot.vpl" > /dev/null 2>&1; then bad "a pattern that starts with NOT was accepted"; else ok "a pattern that starts with NOT is refused"; fi
printf 'event Order:\n    id: int\n\nstream Bad = Order\n    .filter(id == 1)\n    .emit(x: 1)\n' > "$WORK/bad.vpl"
if "$BIN" vpl-check "$WORK/bad.vpl" > /dev/null 2>&1; then bad "a program the engine refuses was accepted"; else ok "a refused program exits non-zero"; fi
printf 'event A:\n    k: int\n\nstream S = A\n    .window(1m)\n    .partition_by(k)\n    .aggregate(n: count())\n    .emit(n: n)\n' > "$WORK/warned.vpl"
out=$("$BIN" vpl-check "$WORK/warned.vpl" 2> "$WORK/warned.err"); code=$?
if [ "$code" = 0 ] && [ "$out" = "ok" ] && grep -q 'warning\[W002\]' "$WORK/warned.err"; then
  ok "a program the engine takes with a warning: ok, the warning on stderr"
else
  bad "warned.vpl: exit $code, out '$out', stderr: $(head -c 300 "$WORK/warned.err")"
fi

start_nats; start_rt

echo "── D4 topology"
# both units report running within a few seconds (consumer creation is a round trip each)
deadline=$((SECONDS+10))
while [ "$SECONDS" -lt "$deadline" ]; do
  topo=$(curl -s "http://127.0.0.1:$HTTP_P/topology")
  [ "$(printf '%s' "$topo" | grep -o '"status":"running"' | wc -l)" -ge 10 ] && break
  sleep 0.2
done
python3 - "$topo" <<'PY' && ok "ten detects listed, lang vpl, running" || bad "topology: $topo"
import json, sys
t=json.loads(sys.argv[1]); d=t.get("detects", [])
names=sorted(x["name"] for x in d)
assert names==["detect:andor","detect:bruteforce","detect:heartbeat","detect:lateral","detect:midnot","detect:quiet","detect:replayed","detect:threshold","detect:unacked","detect:waited"], names
assert all(x["lang"]=="vpl" for x in d), d
assert all(x["status"]=="running" for x in d), [x["status"] for x in d]
PY

echo "── D1 no-loss under kill -9 + restart (stateless threshold)"
N=300
( timeout 40 "$NATS" -s "$URL" sub vxt.alerts --raw > "$WORK/alerts.txt" 2>/dev/null ) & SUB_PID=$!
sleep 0.5
for i in $(seq 1 $((N/2))); do "$NATS" -s "$URL" pub vxt.orders "{\"event_type\":\"Order\",\"id\":$i,\"total\":150.5}" > /dev/null 2>&1; done
( for i in $(seq $((N/2+1)) $N); do "$NATS" -s "$URL" pub vxt.orders "{\"event_type\":\"Order\",\"id\":$i,\"total\":150.5}" > /dev/null 2>&1; done ) & P2=$!
sleep 0.4
kill -9 "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
wait "$P2"
start_rt   # the durables resume; un-acked messages redeliver after ack_wait (1 s)
deadline=$((SECONDS+20)); got=0
while [ "$SECONDS" -lt "$deadline" ]; do got=$(distinct_ids "$WORK/alerts.txt" id); [ "$got" -ge "$N" ] && break; sleep 0.5; done
kill "$SUB_PID" 2>/dev/null; pkill -f "[s]ub vxt.alerts" 2>/dev/null
[ "$got" -eq "$N" ] && ok "all $N alerts arrived after the crash (distinct ids)" || bad "expected $N distinct alerts, got $got (see $WORK/rt.log)"

echo "── D2 two-source sequence, judged in event time"
( timeout 60 "$NATS" -s "$URL" sub vxt.lateral --raw > "$WORK/lateral.txt" 2>/dev/null ) & SUB_PID=$!
sleep 0.5
M=20
# lateral_round <prefix> <backlog 0|1> <hour>: M SmbConnect at H:00, then M
# matching ServiceStart at H:01 (must match) plus 5 pairs three minutes apart,
# an hour later (must not). Event time moves forward from one round to the
# next, as on a real bus: the engine judges in event time, and a round dated
# before the previous round's late events would itself be late. With backlog=1
# the runtime is paused while the second step is published, so the second
# steps and the late first steps reach it as one backlog: the engine must
# still see them in the stream's order, not source by source (one consumer
# per subject broke this: 0 or 1 of 20).
lateral_round() {
  local pfx="$1" backlog="$2" h="$3" before now i t0 t1 l0 l3
  t0="2026-09-21T$(printf '%02d' "$h"):00:00Z"; t1="2026-09-21T$(printf '%02d' "$h"):01:00Z"
  l0="2026-09-21T$(printf '%02d' $((h+1))):00:00Z"; l3="2026-09-21T$(printf '%02d' $((h+1))):03:00Z"
  before=$(processed detect:lateral); before=${before:-0}
  for i in $(seq 1 $M); do "$NATS" -s "$URL" pub vxt.sysmon.net "{\"event_type\":\"SmbConnect\",\"@timestamp\":\"$t0\",\"host\":\"$pfx-ws-$i\",\"target\":\"$pfx-srv-$i\"}" > /dev/null 2>&1; done
  deadline=$((SECONDS+10)); while [ "$SECONDS" -lt "$deadline" ]; do now=$(processed detect:lateral); [ $(( ${now:-0} - before )) -ge "$M" ] && break; sleep 0.2; done
  [ "$backlog" = 1 ] && kill -STOP "$RT_PID"
  for i in $(seq 1 $M); do "$NATS" -s "$URL" pub vxt.sysmon.proc "{\"event_type\":\"ServiceStart\",\"@timestamp\":\"$t1\",\"host\":\"$pfx-srv-$i\",\"image\":\"psexesvc.exe\"}" > /dev/null 2>&1; done
  for i in $(seq 1 5); do "$NATS" -s "$URL" pub vxt.sysmon.net "{\"event_type\":\"SmbConnect\",\"@timestamp\":\"$l0\",\"host\":\"$pfx-late-$i\",\"target\":\"$pfx-lsrv-$i\"}" > /dev/null 2>&1; done
  [ "$backlog" = 1 ] || sleep 0.5
  for i in $(seq 1 5); do "$NATS" -s "$URL" pub vxt.sysmon.proc "{\"event_type\":\"ServiceStart\",\"@timestamp\":\"$l3\",\"host\":\"$pfx-lsrv-$i\",\"image\":\"psexesvc.exe\"}" > /dev/null 2>&1; done
  [ "$backlog" = 1 ] && kill -CONT "$RT_PID"
  deadline=$((SECONDS+10)); got=0
  while [ "$SECONDS" -lt "$deadline" ]; do got=$(distinct_ids "$WORK/lateral.txt" to "$pfx-"); [ "$got" -ge "$M" ] && break; sleep 0.3; done
  sleep 1.5; got=$(distinct_ids "$WORK/lateral.txt" to "$pfx-")
}
diag_lateral() {
  echo "    received $(grep -c '^{' "$WORK/lateral.txt") alert lines; first 3:"; head -3 "$WORK/lateral.txt" | sed 's/^/      /'
  echo "    unit metrics:"; curl -s "http://127.0.0.1:$HTTP_P/metrics" | grep -E '^vejas_(events_processed|emits_published|fetch_rounds|dead_letter)[a-z_]*\{unit="detect:lateral"' | sed 's/^/      /'
  local consumer
  consumer=$(curl -s "http://127.0.0.1:$HTTP_P/topology" | python3 -c 'import json,sys; print(next((d.get("consumer") or "" for d in json.load(sys.stdin)["detects"] if d["name"] == "detect:lateral"), ""))' 2>/dev/null)
  "$NATS" -s "$URL" consumer info TTEST "$consumer" 2>/dev/null | grep -E 'Filter|Unprocessed|Ack Pending|Redelivered' | sed 's/^/      /'
}
lateral_round live 0 10
[ "$got" -eq "$M" ] && ok "$M pairs within 2m matched once each; 5 pairs 3m apart did not (consumed as published)" || { bad "live: expected $M lateral alerts, got $got"; diag_lateral; }
lateral_round backlog 1 12
[ "$got" -eq "$M" ] && ok "the same $M, and no more, when the second step arrives as one backlog" || { bad "backlog: expected $M lateral alerts, got $got"; diag_lateral; }
kill "$SUB_PID" 2>/dev/null; pkill -f "[s]ub vxt.lateral" 2>/dev/null

echo "── D6 a count closes on its source's event time (the attacker stops)"
( timeout 30 "$NATS" -s "$URL" sub vxt.brute --raw > "$WORK/brute.txt" 2>/dev/null ) & SUB_PID=$!
sleep 0.5
auth() { "$NATS" -s "$URL" pub vxt.auth "{\"event_type\":\"Auth\",\"@timestamp\":\"2026-09-21T18:$1Z\",\"ip\":\"$2\",\"status\":\"$3\"}" > /dev/null 2>&1; }
for t in 00:00 00:10 00:20; do auth "$t" 10.0.0.66 failure; done
auth 00:30 10.0.0.66 success   # the attacker got in, and stops
sleep 1.5
[ "$(grep -c '^{' "$WORK/brute.txt")" -eq 0 ] && ok "nothing while the window runs" || bad "an alert before the window ended: $(cat "$WORK/brute.txt")"
auth 06:00 10.0.0.7 success    # any later logon, from anyone
deadline=$((SECONDS+10)); while [ "$SECONDS" -lt "$deadline" ]; do grep -q '10.0.0.66' "$WORK/brute.txt" && break; sleep 0.2; done
sleep 1
python3 - "$WORK/brute.txt" <<'PY' && ok "the next logon of anyone raises the brute force, with its count" || bad "brute force: $(cat "$WORK/brute.txt")"
import json, sys
alerts=[json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
assert len(alerts)==1 and alerts[0]["ip"]=="10.0.0.66" and alerts[0]["n"]==3, alerts
PY
kill "$SUB_PID" 2>/dev/null; pkill -f "[s]ub vxt.brute" 2>/dev/null

echo "── D7 a count on a source that goes quiet still closes (idle grace)"
( timeout 30 "$NATS" -s "$URL" sub vxt.vpnbrute --raw > "$WORK/vpnbrute.txt" 2>/dev/null ) & SUB_PID=$!
sleep 0.5
for s in 00 01 02; do
  "$NATS" -s "$URL" pub vxt.vpn "{\"event_type\":\"Vpn\",\"@timestamp\":\"2026-09-21T19:00:${s}Z\",\"ip\":\"10.0.0.88\",\"status\":\"failure\"}" > /dev/null 2>&1
done
# Nothing else is ever published on the VPN subject.
deadline=$((SECONDS+15)); while [ "$SECONDS" -lt "$deadline" ]; do grep -q '10.0.0.88' "$WORK/vpnbrute.txt" && break; sleep 0.2; done
sleep 1
python3 - "$WORK/vpnbrute.txt" <<'PY' && ok "the silent source's brute force is raised once the grace has passed, with its count" || bad "quiet source: $(cat "$WORK/vpnbrute.txt")"
import json, sys
alerts=[json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
assert len(alerts)==1 and alerts[0]["ip"]=="10.0.0.88" and alerts[0]["n"]==3, alerts
PY
kill "$SUB_PID" 2>/dev/null; pkill -f "[s]ub vxt.vpnbrute" 2>/dev/null

echo "── D8 an absence on subjects that go silent is raised (idle grace)"
( timeout 90 "$NATS" -s "$URL" sub vxt.unacked --raw > "$WORK/unacked.txt" 2>/dev/null ) & SUB_PID=$!
sleep 0.5
shop() { # <order|ack> <Order|Ack> <time> <id>
  "$NATS" -s "$URL" pub "vxt.shop.$1" "{\"event_type\":\"$2\",\"@timestamp\":\"2026-09-21T$3Z\",\"id\":\"$4\"}" > /dev/null 2>&1
}
shop order Order 20:00:00 o-1
shop order Order 20:00:00 o-2
shop ack Ack 20:00:01 o-2
# Nothing else is ever published on the shop subjects.
deadline=$((SECONDS+20)); while [ "$SECONDS" -lt "$deadline" ]; do grep -q '"o-1"' "$WORK/unacked.txt" && break; sleep 0.2; done
sleep 1.5
python3 - "$WORK/unacked.txt" <<'PY' && ok "the unacknowledged order is raised once its five seconds and the grace have passed, the acked one is not" || bad "absence: $(cat "$WORK/unacked.txt")"
import json, sys
alerts=[json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
assert [a["order"] for a in alerts]==["o-1"], alerts
PY

echo "── D9 an absence survives kill -9 (snapshot)"
unacked_snapshots() { curl -s "http://127.0.0.1:$HTTP_P/metrics" | grep "vejas_snapshots_total{unit=\"detect:unacked\"}" | awk '{print $2}'; }
before=$(processed detect:unacked); before=${before:-0}
# The pattern waits for the slower of its two subjects: an acknowledgement for
# another order keeps the ack subject's event time current, as on a live bus.
shop ack Ack 21:00:00 o-0
shop order Order 21:00:00 o-3
deadline=$((SECONDS+5)); while [ "$SECONDS" -lt "$deadline" ]; do now=$(processed detect:unacked); [ $(( ${now:-0} - before )) -ge 2 ] && break; sleep 0.1; done
s0=$(unacked_snapshots); s0=${s0:-0}
deadline=$((SECONDS+3)); while [ "$SECONDS" -lt "$deadline" ]; do [ "$(unacked_snapshots)" -gt "$s0" ] 2>/dev/null && break; sleep 0.1; done
kill -9 "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
grep -q '"o-3"' "$WORK/unacked.txt" && bad "o-3 was raised before the crash: the check proves nothing" || ok "o-3 still open when the runtime is killed"
start_rt
deadline=$((SECONDS+20)); while [ "$SECONDS" -lt "$deadline" ]; do grep -q '"o-3"' "$WORK/unacked.txt" && break; sleep 0.2; done
sleep 1.5
python3 - "$WORK/unacked.txt" <<'PY' && ok "the absence the unit was waiting out is raised after the restart, once" || bad "absence after kill -9: $(cat "$WORK/unacked.txt")"
import json, sys
alerts=[json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
assert [a["order"] for a in alerts]==["o-1","o-3"], alerts
PY
kill "$SUB_PID" 2>/dev/null; pkill -f "[s]ub vxt.unacked" 2>/dev/null
# The orders lag ten minutes behind the acks, so an ack is read before the order
# it answers. The unit is stopped and started between the two.
( timeout 60 "$NATS" -s "$URL" sub vxt.unacked --raw > "$WORK/unacked-late.txt" 2>/dev/null ) & SUB_PID=$!
sleep 0.5
before=$(processed detect:unacked); before=${before:-0}
shop ack Ack 22:00:01 o-4
shop ack Ack 22:10:00 o-0
deadline=$((SECONDS+5)); while [ "$SECONDS" -lt "$deadline" ]; do now=$(processed detect:unacked); [ $(( ${now:-0} - before )) -ge 2 ] && break; sleep 0.1; done
kill "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
start_rt
shop order Order 22:00:00 o-4
shop order Order 22:00:00 o-5
deadline=$((SECONDS+20)); while [ "$SECONDS" -lt "$deadline" ]; do grep -q '"o-5"' "$WORK/unacked-late.txt" && break; sleep 0.2; done
sleep 1.5
python3 - "$WORK/unacked-late.txt" <<'PY2' && ok "an ack read before its order, across a restart: only the order without an ack is raised" || bad "ack read first: $(cat "$WORK/unacked-late.txt")"
import json, sys
alerts=[json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
assert [a["order"] for a in alerts]==["o-5"], alerts
PY2
kill "$SUB_PID" 2>/dev/null; pkill -f "[s]ub vxt.unacked" 2>/dev/null

echo "── D5 a stateful sequence survives kill -9 (snapshot, resume by sequence)"
( timeout 60 "$NATS" -s "$URL" sub vxt.lateral --raw > "$WORK/lateral5.txt" 2>/dev/null ) & SUB_PID=$!
sleep 0.5
snapshots() { curl -s "http://127.0.0.1:$HTTP_P/metrics" | grep "vejas_snapshots_total{unit=\"detect:lateral\"}" | awk '{print $2}'; }
crash_and_restart() { # <snapshot cadence seconds for the new runtime>
  kill -9 "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
  SNAP_SECS="$1" start_rt
}
open_sequences() { # <prefix> <hour>: M SmbConnect, consumed
  local pfx="$1" h="$2" before now i
  before=$(processed detect:lateral); before=${before:-0}
  for i in $(seq 1 $M); do "$NATS" -s "$URL" pub vxt.sysmon.net "{\"event_type\":\"SmbConnect\",\"@timestamp\":\"2026-09-21T$h:00:00Z\",\"host\":\"$pfx-ws-$i\",\"target\":\"$pfx-srv-$i\"}" > /dev/null 2>&1; done
  deadline=$((SECONDS+10)); while [ "$SECONDS" -lt "$deadline" ]; do now=$(processed detect:lateral); [ $(( ${now:-0} - before )) -ge "$M" ] && break; sleep 0.2; done
}
close_sequences() { # <prefix> <hour>: M ServiceStart a minute on; got = distinct alerts with the prefix
  local pfx="$1" h="$2" i
  for i in $(seq 1 $M); do "$NATS" -s "$URL" pub vxt.sysmon.proc "{\"event_type\":\"ServiceStart\",\"@timestamp\":\"2026-09-21T$h:01:00Z\",\"host\":\"$pfx-srv-$i\",\"image\":\"psexesvc.exe\"}" > /dev/null 2>&1; done
  deadline=$((SECONDS+10)); got=0
  while [ "$SECONDS" -lt "$deadline" ]; do got=$(distinct_ids "$WORK/lateral5.txt" to "$pfx-"); [ "$got" -ge "$M" ] && break; sleep 0.3; done
  sleep 1.5; got=$(distinct_ids "$WORK/lateral5.txt" to "$pfx-")
}
# Round A: the open sequences are in a snapshot when the runtime dies.
open_sequences snapA 14
s0=$(snapshots); s0=${s0:-0}
deadline=$((SECONDS+3)); while [ "$SECONDS" -lt "$deadline" ]; do [ "$(snapshots)" -gt "$s0" ] 2>/dev/null && break; sleep 0.2; done
crash_and_restart 1
grep -q 'restored its snapshot' "$WORK/rt.log" && ok "the restart restored the unit's snapshot" || bad "no 'restored its snapshot' in the runtime log"
close_sequences snapA 14
[ "$got" -eq "$M" ] && ok "$M sequences opened before the crash closed after it (from the snapshot)" || { bad "round A: expected $M alerts, got $got"; diag_lateral; }
# Round B: the crash comes before any snapshot holds the open sequences
# (cadence one hour); the restart replays what was acked after the last
# snapshot, and the sequences come back from the bus.
crash_and_restart 3600
open_sequences replay 16
crash_and_restart 1
close_sequences replay 16
[ "$got" -eq "$M" ] && ok "$M sequences acked after the last snapshot came back from the bus (replay by sequence)" || { bad "round B: expected $M alerts, got $got"; diag_lateral; }
restores=$(curl -s "http://127.0.0.1:$HTTP_P/metrics" | grep 'vejas_restores_total{unit="detect:lateral"}' | awk '{print $2}')
[ "${restores:-0}" -ge 1 ] && ok "restores are counted (vejas_restores_total=$restores)" || bad "vejas_restores_total is ${restores:-missing}"
kill "$SUB_PID" 2>/dev/null; pkill -f "[s]ub vxt.lateral" 2>/dev/null

echo "── D10 and / or between the steps of a pattern"
( timeout 40 "$NATS" -s "$URL" sub vxt.ao.out --raw > "$WORK/andor.txt" 2>/dev/null ) & SUB_PID=$!
sleep 0.5
ao() { # <subject> <type> <time> <json fields>
  "$NATS" -s "$URL" pub "vxt.ao.$1" "{\"event_type\":\"$2\",\"@timestamp\":\"2026-09-22T08:$3Z\",$4}" > /dev/null 2>&1
}
ao order Order 00:00 '"id":"o1"'
ao order Order 00:01 '"id":"o2"'
ao order Order 00:02 '"id":"o3"'
ao invoice Invoice 00:03 '"id":"o1","amount":100.0'   # o1: invoiced, then shipped
ao card CardPayment 00:04 '"id":"o1","amount":100.0'
ao ship Shipment 00:05 '"id":"o1","carrier":"rail"'
ao ship Shipment 00:06 '"id":"o2","carrier":"road"'   # o2: shipped, then invoiced
ao transfer Transfer 00:07 '"id":"o2","amount":50.0'
ao invoice Invoice 00:08 '"id":"o2","amount":50.0'
ao invoice Invoice 00:09 '"id":"o3","amount":75.0'    # o3: invoiced, never shipped, never paid
ao bounced TransferBounced 00:10 '"id":"o3"'          # and nothing comes after it
deadline=$((SECONDS+10)); while [ "$SECONDS" -lt "$deadline" ]; do [ "$(grep -c '^{' "$WORK/andor.txt")" -ge 5 ] && break; sleep 0.2; done
sleep 1.5
python3 - "$WORK/andor.txt" <<'PY' && ok "and: o1 and o2 close, each in its order, o3 does not; or: a card and a transfer each pay; a one-event pattern emits with nothing after it" || bad "and/or: $(cat "$WORK/andor.txt")"
import json, sys
alerts=[json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
by=lambda r: sorted((a["order"], a.get("carrier"), a.get("amount")) for a in alerts if a["rule"]==r)
assert by("closable")==[("o1","rail",100.0),("o2","road",50.0)], alerts
assert by("paid")==[("o1",None,100.0),("o2",None,50.0)], alerts
assert by("payment_failed")==[("o3",None,None)], alerts
assert len(alerts)==5, alerts
PY
kill "$SUB_PID" 2>/dev/null; pkill -f "[s]ub vxt.ao.out" 2>/dev/null

echo "── D11 timers: beats on the wall clock, a timer in a pattern, resumed after kill -9"
( timeout 30 "$NATS" -s "$URL" sub vxt.beat --raw > "$WORK/beats.txt" 2>/dev/null ) & SUB_PID=$!
( timeout 30 "$NATS" -s "$URL" sub vxt.tm.stale --raw > "$WORK/stale.txt" 2>/dev/null ) & SUB2_PID=$!
( timeout 30 "$NATS" -s "$URL" sub vxt.flow.events --raw > "$WORK/events11.txt" 2>/dev/null ) & SUB3_PID=$!
sleep 0.5
"$NATS" -s "$URL" pub vxt.tm.order "{\"event_type\":\"Order\",\"@timestamp\":\"$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)\",\"id\":\"t-1\"}" > /dev/null 2>&1
sleep 0.8
[ "$(grep -c '^{' "$WORK/stale.txt")" -eq 0 ] && ok "the order is not raised before its second beat" || bad "raised too soon: $(cat "$WORK/stale.txt")"
deadline=$((SECONDS+5)); while [ "$SECONDS" -lt "$deadline" ]; do grep -q '"t-1"' "$WORK/stale.txt" && break; sleep 0.2; done
sleep 1.2
python3 - "$WORK/stale.txt" <<'PY' && ok "a timer fed the pattern: the order is raised on its second beat, once" || bad "timer pattern: $(cat "$WORK/stale.txt")"
import json, sys
alerts=[json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
assert [(a["rule"], a["order"]) for a in alerts]==[("two_beats","t-1")], alerts
PY
killed_ms=$(now_ms)
kill -9 "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
log_at=$(wc -l < "$WORK/rt.log")
sleep 2.5
start_rt
after_beats() { python3 -c 'import json,sys; print(sum(1 for l in open(sys.argv[1]) if l.startswith("{") and json.loads(l)["at"] > int(sys.argv[2])))' "$WORK/beats.txt" "$killed_ms"; }
deadline=$((SECONDS+6)); while [ "$SECONDS" -lt "$deadline" ]; do [ "$(after_beats)" -ge 3 ] && break; sleep 0.2; done
kill "$SUB_PID" "$SUB2_PID" 2>/dev/null; pkill -f "[s]ub vxt.beat" 2>/dev/null; pkill -f "[s]ub vxt.tm.stale" 2>/dev/null
python3 - "$WORK/beats.txt" "$killed_ms" <<'PY' && ok "beats a second apart on the wall clock, and on the same schedule after kill -9" || bad "beats: $(tr '\n' ' ' < "$WORK/beats.txt" | head -c 600)"
import json, sys, time
beats=[json.loads(l)["at"] for l in open(sys.argv[1]) if l.startswith("{")]
# split on the beat's own deadline: a beat fired before the kill is due before it
killed=int(sys.argv[2])
pre, post = [b for b in beats if b <= killed], [b for b in beats if b > killed]
assert len(pre) >= 3 and len(post) >= 3, (pre, post)
# a second apart; a machine that stalled past a period skips some, on the grid
assert all(b - a >= 1000 and (b - a) % 1000 == 0 for a, b in zip(pre, pre[1:])), ("a second apart before the crash", pre)
# after a restart a fresh schedule would start at the restart's own instant
assert all((b - pre[0]) % 1000 == 0 for b in post), ("on the snapshot's schedule", pre[0], post)
assert post[0] - pre[-1] >= 2000, ("the missed periods fired once, not one by one", pre[-1], post[0])
assert abs(post[-1] - time.time() * 1000) < 5000, ("wall clock", post[-1])
PY
tail -n +"$((log_at+1))" "$WORK/rt.log" | matches 'detect:heartbeat: restored its snapshot' && ok "the heartbeat restored its snapshot" || bad "no 'detect:heartbeat: restored its snapshot' after the restart"
topo=$(curl -s "http://127.0.0.1:$HTTP_P/topology")
python3 - "$topo" <<'PY' && ok "the periods missed while down are counted: /topology losses.timer_periods_skipped" || bad "topology losses: $(printf '%s' "$topo" | head -c 600)"
import json, sys
d={x["name"]: x for x in json.loads(sys.argv[1])["detects"]}
assert d["detect:heartbeat"]["losses"]["timer_periods_skipped"] >= 1, d["detect:heartbeat"]
PY
curl -s "http://127.0.0.1:$HTTP_P/metrics" | matches -E '^vejas_detect_losses_total\{unit="detect:heartbeat",kind="timer_periods_skipped"\} [1-9]' \
  && ok "and on /metrics" || bad "no timer_periods_skipped on /metrics"
deadline=$((SECONDS+3)); while [ "$SECONDS" -lt "$deadline" ]; do grep -q '"detect:heartbeat"' "$WORK/events11.txt" && break; sleep 0.2; done
kill "$SUB3_PID" 2>/dev/null; pkill -f "[s]ub vxt.flow.events" 2>/dev/null
python3 - "$WORK/events11.txt" <<'PY' && ok "a losses event on flow.events says the skipped periods" || bad "losses event: $(cat "$WORK/events11.txt" | head -c 600)"
import json, sys
ev=[json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
ev=[e for e in ev if e.get("transition")=="losses" and e.get("unit")=="detect:heartbeat"]
assert ev and ev[0]["timer_periods_skipped"] >= 1, ev
PY

echo "── D12 an order replayed after kill -9 comes before the beats that came due while down"
( timeout 40 "$NATS" -s "$URL" sub vxt.rp.beat --raw > "$WORK/rpbeats.txt" 2>/dev/null ) & SUB_PID=$!
( timeout 40 "$NATS" -s "$URL" sub vxt.rp.stale --raw > "$WORK/rpstale.txt" 2>/dev/null ) & SUB2_PID=$!
# A runtime whose snapshots wait an hour: the order is acked after the last one.
crash_and_restart 3600
sleep 0.5
# Just after a beat, so that the order is acked and the runtime killed well
# before the next one (2 s).
n0=$(grep -c '^{' "$WORK/rpbeats.txt")
deadline=$((SECONDS+5)); while [ "$SECONDS" -lt "$deadline" ]; do [ "$(grep -c '^{' "$WORK/rpbeats.txt")" -gt "$n0" ] && break; sleep 0.02; done
before=$(processed detect:replayed); before=${before:-0}
"$NATS" -s "$URL" pub vxt.rp.order "{\"event_type\":\"Order\",\"@timestamp\":\"$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)\",\"id\":\"r-1\"}" > /dev/null 2>&1
deadline=$((SECONDS+2)); while [ "$SECONDS" -lt "$deadline" ]; do now=$(processed detect:replayed); [ "${now:-0}" -gt "$before" ] && break; sleep 0.05; done
sleep 0.2
kill -9 "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
beats=$(grep -c '^{' "$WORK/rpbeats.txt")
[ "$(grep -c '^{' "$WORK/rpstale.txt")" -eq 0 ] && ok "r-1 acked and still open when the runtime is killed" || bad "r-1 alerted before the kill: the check proves nothing"
sleep 2.5   # a beat comes due while the runtime is down
SNAP_SECS=1 start_rt
deadline=$((SECONDS+8)); while [ "$SECONDS" -lt "$deadline" ]; do grep -q '"r-1"' "$WORK/rpstale.txt" && break; sleep 0.2; done
sleep 2.5
kill "$SUB_PID" "$SUB2_PID" 2>/dev/null; pkill -f "[s]ub vxt.rp." 2>/dev/null
python3 - "$WORK/rpstale.txt" "$WORK/rpbeats.txt" "$beats" <<'PY' && ok "the replayed order took the catch-up beat as its first, and alerted once" || bad "replay before beats: $(cat "$WORK/rpstale.txt"), beats: $(tr '\n' ' ' < "$WORK/rpbeats.txt")"
import json, sys
alerts, beats = ([json.loads(l) for l in open(p) if l.startswith("{")] for p in sys.argv[1:3])
assert [a["order"] for a in alerts]==["r-1"], alerts
# the catch-up beat is the first one after the kill, whichever deadline it stands for
assert alerts[0]["first"] == beats[int(sys.argv[3])]["at"], (alerts, beats)
assert alerts[0]["second"] - alerts[0]["first"] == 2000, alerts
PY

echo "── D13 NOT between two steps: the next step closes the absence"
( timeout 30 "$NATS" -s "$URL" sub vxt.mn.stale --raw > "$WORK/midnot.txt" 2>/dev/null ) & SUB_PID=$!
sleep 0.5
mn() { # <subject> <type> <time> <json fields>
  "$NATS" -s "$URL" pub "vxt.mn.$1" "{\"event_type\":\"$2\",\"@timestamp\":\"2026-09-23T09:$3Z\",$4}" > /dev/null 2>&1
}
mn order Order 00:00 '"id":"m1"'      # m1: never shipped
mn order Order 00:01 '"id":"m2"'      # m2: shipped before the beat
mn ship Shipment 00:02 '"id":"m2"'
mn beat Beat 00:03 '"n":1'            # raises m1, not m2
mn beat Beat 00:04 '"n":2'            # beat 1 closed m1: nothing
mn order Order 00:05 '"id":"m3"'      # m3: shipped only after the beat
mn beat Beat 00:06 '"n":3'            # raises m3
mn ship Shipment 00:07 '"id":"m3"'
deadline=$((SECONDS+10)); while [ "$SECONDS" -lt "$deadline" ]; do [ "$(grep -c '^{' "$WORK/midnot.txt")" -ge 2 ] && break; sleep 0.2; done
sleep 1.5
kill "$SUB_PID" 2>/dev/null
python3 - "$WORK/midnot.txt" <<'PY' && ok "a beat raises the orders not shipped before it (m1, m3), not the one shipped (m2), each once" || bad "NOT mid-pattern: $(cat "$WORK/midnot.txt")"
import json, sys
alerts=[json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
assert [(a["rule"], a["order"], a["beat"]) for a in alerts]==[("unshipped","m1",1),("unshipped","m3",3)], alerts
PY

echo "── D14 a topic computed from the event: under the root, or that alert alone is a dead letter"
kill "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
cat > "$ROOT/detects/routed.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Ping:
    n: int
    dest: str

stream Echo = Ping
    .from(Bus, topic: "vxt.rt.ping")
    .emit(n: n, dest: dest)
    .to(Bus, topic: dest)
VPL
cat > "$ROOT/detects/triage.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Job:
    id: str
    a: str
    b: str
    c: str
    late: str
event Done:
    id: str

stream Jobs = Job
    .from(Bus, topic: "vxt.rt.job")

stream Dones = Done
    .from(Bus, topic: "vxt.rt.done")

stream First = Job as j -> Done as d
    .where(d.id == j.id)
    .within(10m)
    .emit(at: "a", dest: j.a)
    .to(Bus, topic: dest)

stream Second = Job as j -> Done as d
    .where(d.id == j.id)
    .within(10m)
    .emit(at: "b", dest: j.b)
    .to(Bus, topic: dest)

stream Third = Job as j -> Done as d
    .where(d.id == j.id)
    .within(10m)
    .emit(at: "c", dest: j.c)
    .to(Bus, topic: dest)

pattern Silent =
    Job as j
    -> NOT Done where id == j.id
    within 3s
    partition by id

stream Late = Silent
    .emit(at: "late", dest: j.late)
    .to(Bus, topic: dest)
VPL
# no snapshot after the first: a restart reads the messages again and raises their alerts again
SNAP_SECS=600 start_rt
( timeout 90 "$NATS" -s "$URL" sub 'vxt.rt.out.>' --raw > "$WORK/routed.txt" 2>/dev/null ) & SUB_PID=$!
sleep 0.5
rt_pub() { "$NATS" -s "$URL" pub "vxt.rt.$1" "$2" > /dev/null 2>&1; }
# one message each; the first and the last go, each of those between is refused
python3 - > "$WORK/pings.jsonl" <<'PY'
import json
dests = ["vxt.rt.out.a.b", "", "vxt.rt.out a", "vxt.rt.out\nb", "vxt.rt..out", "vxt..a", ".vxt.a", "vxt.rt.out.",
         "*", ">", "vxt.rt.out.*", "vxt.rt.out.>", "other.out", "vxt", "vxt." + "a" * 1021, "vxt.rt.out.last"]
for n, dest in enumerate(dests):
    print(json.dumps({"event_type": "Ping", "n": n, "dest": dest}))
PY
while IFS= read -r ping; do rt_pub ping "$ping"; done < "$WORK/pings.jsonl"
rt_pub job '{"event_type":"Job","id":"j1","a":"vxt.rt.out.first","b":"vxt.rt.out b","c":"vxt.rt.out.third","late":"vxt.rt.out.never"}'
rt_pub done '{"event_type":"Done","id":"j1"}'
rt_pub job '{"event_type":"Job","id":"j2","a":"x","b":"x","c":"x","late":"elsewhere.late"}'
# stray: the letters of the two units, one line each: unit, subject, reason
stray() {
  curl -s "http://127.0.0.1:$HTTP_P/dlq" | python3 -c "
import json, sys
for l in json.load(sys.stdin)['dead_letters']:
    if l.get('unit') in ('detect:routed', 'detect:triage'):
        print(json.dumps([l['unit'], l['original_subject'], l['last_error']]))" | sort
}
deadline=$((SECONDS+20)); while [ "$SECONDS" -lt "$deadline" ]; do [ "$(stray | wc -l)" -ge 16 ] && break; sleep 0.3; done
sleep 1
stray > "$WORK/stray.txt"
python3 - "$WORK/routed.txt" "$WORK/stray.txt" "$WORK/pings.jsonl" <<'PY' && ok "the subjects under the root go there; each other alert is alone a dead letter with its reason, of a message and of a silence" || bad "computed topic: alerts $(tr '\n' ' ' < "$WORK/routed.txt") letters $(cut -c1-200 "$WORK/stray.txt" | tr '\n' ' ')"
import json, sys
alerts = [json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
letters = [json.loads(l) for l in open(sys.argv[2])]
assert sorted(a["dest"] for a in alerts) == ["vxt.rt.out.a.b", "vxt.rt.out.first", "vxt.rt.out.last", "vxt.rt.out.third"], alerts
refused = [json.loads(l)["dest"] for l in open(sys.argv[3])][1:-1]
assert sorted(s for u, s, _ in letters if u == "detect:routed") == sorted(refused), letters
assert sorted(s for u, s, _ in letters if u == "detect:triage") == ["elsewhere.late", "vxt.rt.out b"], letters
assert all(why.startswith("publish ") for _, _, why in letters), letters
PY
# the unit's state has not moved past the two Jobs on disk: it reads them again
kill -9 "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
sleep 2.5   # the lease of the one killed ages out
SNAP_SECS=600 start_rt
sleep 5
# what the stream holds: a second publish of an alert is dropped there, though a
# subscriber of the subject hears it
kept() {
  "$NATS" -s "$URL" stream subjects TTEST 'vxt.rt.out.>' --json 2>/dev/null \
    | python3 -c 'import json, sys; print(sum(json.load(sys.stdin).values()))'
}
[ "$(stray)" = "$(cat "$WORK/stray.txt")" ] && [ "$(kept)" = 4 ] \
  && ok "after a kill -9: the same letters, one each, and one copy of each alert on the stream" \
  || bad "after kill -9: $(kept) alerts on the stream, $(stray | wc -l) letters"
kill "$SUB_PID" 2>/dev/null
replay=$(curl -s -X POST "http://127.0.0.1:$HTTP_P/dlq/replay" -d '{"unit":"detect:triage"}')
printf '%s' "$replay" | python3 -c '
import json, sys
r = json.load(sys.stdin)
assert r["replayed"] == 0 and len(r["errors"]) == 2, r
assert any("VEJAS_SUBJECT_ROOT" in e for e in r["errors"]) and any("white space" in e for e in r["errors"]), r' \
  && [ "$(stray)" = "$(cat "$WORK/stray.txt")" ] \
  && ok "a replay publishes neither, and each stays a letter with the reason" || bad "replay of a stray alert: $replay"

echo "── D15 a join over a restart"
kill "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
cat > "$ROOT/detects/settled.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    order_id: str
    total: float
event Payment:
    order_id: str
    amount: float

stream Orders = Order
    .from(Bus, topic: "vxt.jn.order")

stream Payments = Payment
    .from(Bus, topic: "vxt.jn.payment")

stream Settled = join(Order, Payment)
    .on(Order.order_id == Payment.order_id)
    .window(5m, lag: 10m)
    .emit(order: Order.order_id, total: Order.total, paid: Payment.amount)
    .to(Bus, topic: "vxt.jn.settled")
VPL
( timeout 90 "$NATS" -s "$URL" sub vxt.jn.settled --raw > "$WORK/settled.txt" 2>/dev/null ) & SUB_PID=$!
start_rt
jn() { "$NATS" -s "$URL" pub "vxt.jn.$1" "$2" > /dev/null 2>&1; }
for stop in TERM KILL; do
  id="o-$stop"
  jn order "{\"event_type\":\"Order\",\"order_id\":\"$id\",\"total\":10.0}"
  sleep 1.5
  kill -"$stop" "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
  sleep 2.5   # the lease of the one killed ages out
  start_rt
  jn payment "{\"event_type\":\"Payment\",\"order_id\":\"$id\",\"amount\":10.0}"
  deadline=$((SECONDS+10)); while [ "$SECONDS" -lt "$deadline" ]; do grep -q "\"$id\"" "$WORK/settled.txt" && break; sleep 0.2; done
done
sleep 1
kill "$SUB_PID" 2>/dev/null
python3 - "$WORK/settled.txt" <<'PY' && ok "an order before a clean stop or a kill -9, its payment after: one alert each" || bad "join over a restart: $(cat "$WORK/settled.txt")"
import json, sys
alerts=[json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
assert [(a["order"], a["total"], a["paid"]) for a in alerts]==[("o-TERM",10.0,10.0),("o-KILL",10.0,10.0)], alerts
PY

echo "── D16 the cap keeps the sequences whose second step is late"
kill "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
ROOT="$WORK/capped"; mkdir -p "$ROOT/detects"
cat > "$ROOT/detects/capped.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event A:
    id: str
event B:
    id: str

stream As = A
    .from(Bus, topic: "vxt.cap.a")

stream Bs = B
    .from(Bus, topic: "vxt.cap.b")

stream Pairs = A as a
    -> B where id == a.id as b
    .within(10m)
    .emit(id: a.id)
    .to(Bus, topic: "vxt.cap.out")
VPL
( timeout 60 "$NATS" -s "$URL" sub vxt.cap.out --raw > "$WORK/capped.txt" 2>/dev/null ) & SUB_PID=$!
# no idle grace within the case: B is late, not silent
export VEJAS_DETECT_MAX_RUNS=3; IDLE_SECS=60; start_rt
base=$(( ($(date +%s) - 3600) * 1000 ))
cap() { "$NATS" -s "$URL" pub "vxt.cap.$1" "{\"event_type\":\"${1^^}\",\"id\":\"$2\",\"ts\":$((base + $3 * 1000))}" > /dev/null 2>&1; }
cap a u1 0; cap a u2 1; cap a u3 2
cap a u4 480
cap b x1 3; cap b x2 4   # B is read eight minutes behind A
cap a u5 720; cap a u6 780; cap a u7 840
cap b u1 5; cap b u2 6; cap b u3 7
deadline=$((SECONDS+10)); while [ "$SECONDS" -lt "$deadline" ]; do [ "$(grep -c '^{' "$WORK/capped.txt")" -ge 3 ] && break; sleep 0.2; done
sleep 1
dropped=$(curl -s "http://127.0.0.1:$HTTP_P/metrics" | grep 'vejas_detect_losses_total{unit="detect:capped",kind="runs_dropped"}' | awk '{print $2}')
kill "$SUB_PID" 2>/dev/null
raised=$(grep '^{' "$WORK/capped.txt" | python3 -c 'import json, sys; print(*sorted(json.loads(l)["id"] for l in sys.stdin))')
[ "$raised" = "u1 u2 u3" ] && [ "$dropped" = 4 ] \
  && ok "the three late second steps are raised, and runs_dropped=4" \
  || bad "cap: raised '$raised' (want u1 u2 u3), runs_dropped=$dropped (want 4)"

if [ "$fail" -eq 0 ]; then echo "detect: all invariants hold ✓"; else echo "detect: FAILED"; tail -30 "$WORK/rt.log"; fi
exit $fail
