#!/bin/bash
# A detect unit takes an event's time from its message's headers (ADR-0044,
# point 4): `Vejas-Time`, the record's time, comes after the payload's time
# fields and before the arrival time; with `Vejas-Time-Source: field` it
# comes before the payload's fields. A sequence `Login -> Fail .within(1m)`
# shows which time was taken. The payloads carry no time field unless said.
#
#   T1 arrival    without headers, a login and a fail published a second apart
#                 are stamped on arrival, and match
#   T2 bad header a Vejas-Time that is not an integer, or a record time below
#                 0, is no time: the pair matches on arrival, and the unit
#                 dead-letters nothing
#   T3 record     record times two minutes apart do not match, though the two
#                 messages are published a second apart; thirty seconds apart
#                 they match
#   T4 field      a time read from a field (Vejas-Time-Source: field) beats the
#                 payload's @timestamp: field times five minutes apart do not
#                 match, @timestamps ten seconds apart notwithstanding; without
#                 the source the same record times come after the
#                 @timestamps, and the pair matches
#   T5 unreadable a time field in no accepted form takes the record's time: the
#                 pair matches, its alert is not marked @time_unreadable, and
#                 times_unreadable_replaced counts both events on /metrics, in
#                 /topology, on the log and in the losses event
#   T6 backlog    published while the runtime is down, pairs reach the unit at
#                 once on its start and keep their record times: two minutes
#                 apart no match, thirty seconds apart a match; and after the
#                 restart no pair that did not match has matched
#
# Throwaway nats(-js)+runtime on their own ports; teardown by captured PID.
#   e2e/detect-record-time.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
BIN="${VEJAS_BIN:-$BIN}"
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path core/Cargo.toml" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
NATS_P=4333; HTTP_P=8733
ports_free "$NATS_P" "$HTTP_P" || exit 1
URL="nats://127.0.0.1:$NATS_P"
API="http://127.0.0.1:$HTTP_P"
WORK="$(mktemp -d)"
ROOT="$WORK/root"; mkdir -p "$ROOT/detects"
NATS_PID=""; RT_PID=""; SUB_PID=""; EV_PID=""
fail=0
ok()   { echo "  ✓ $1"; }
bad()  { echo "  ✗ $1"; fail=1; }
cleanup() {
  [ -n "$SUB_PID" ] && { kill "$SUB_PID" 2>/dev/null; wait "$SUB_PID" 2>/dev/null; }
  [ -n "$EV_PID" ] && { kill "$EV_PID" 2>/dev/null; wait "$EV_PID" 2>/dev/null; }
  [ -n "$RT_PID" ] && { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; }
  [ -n "$NATS_PID" ] && { kill "$NATS_PID" 2>/dev/null; wait "$NATS_PID" 2>/dev/null; }
  rm -rf "$WORK"
}
trap cleanup EXIT

cat > "$ROOT/detects/burst.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Login:
    user: str
event Fail:
    user: str

stream Logins = Login
    .from(Bus, topic: "vxr.login")

stream Fails = Fail
    .from(Bus, topic: "vxr.fail")

stream Burst = Login as l
    -> Fail where user == l.user as f
    .within(1m)
    .emit(rule: "burst", user: f.user)
    .to(Bus, topic: "vxr.alerts")
VPL

start_nats() { "$NATSD" -js -sd "$WORK/js" -a 127.0.0.1 -p "$NATS_P" > /dev/null 2>&1 & NATS_PID=$!; sleep 0.5; }
# VEJAS_IDLE_CLOSE_SECS=0: no source's time moves on with the wall clock, so
# the times below are the messages' and nothing else
start_rt() {
  VEJAS_ROOT="$ROOT" NATS_URL="$URL" VEJAS_STREAM=TRTIME VEJAS_SUBJECT_ROOT=vxr \
    VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS=1 VEJAS_SNAPSHOT_SECS=1 \
    VEJAS_IDLE_CLOSE_SECS=0 \
    "$BIN" >> "$WORK/rt.log" 2>&1 &
  RT_PID=$!
  local deadline=$((SECONDS+30))
  until curl -sf -o /dev/null "$API/healthz"; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "the runtime never answered: $(tail -5 "$WORK/rt.log")"; exit 1; }
    sleep 0.05
  done
  sleep 1.5
}
stop_rt() { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; RT_PID=""; }
# pub SUBJECT PAYLOAD [NAME:VALUE...]: one message, with these headers
pub() {
  local subject=$1 payload=$2 headers=() h
  shift 2
  for h in "$@"; do headers+=(-H "$h"); done
  "$NATS" -s "$URL" pub ${headers[@]+"${headers[@]}"} "$subject" "$payload" > /dev/null 2>&1
}
alerted() { grep -Eq "\"user\": *\"$1\"" "$WORK/alerts.txt"; }
wait_alert() { # user: its alert within 15 s
  local deadline=$((SECONDS+15))
  until alerted "$1"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.1; done
}
metric() { # name labels -> value, empty when the series is not there
  curl -s "$API/metrics" | grep -F "$1{$2} " | awk '{print $2}'
}
wait_metric() { # name labels min -> value; fails when it stays below min for 15 s
  local deadline=$((SECONDS+15)) v
  while [ "$SECONDS" -lt "$deadline" ]; do
    v=$(metric "$1" "$2"); [ "${v:-0}" -ge "$3" ] && { echo "$v"; return 0; }; sleep 0.2
  done
  echo "${v:-0}"; return 1
}
eventually() { # seconds command...: true once the command is, false after the seconds
  local deadline=$((SECONDS+$1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
# epoch milliseconds as RFC 3339, to the second
iso() { date -u -d "@$(( $1 / 1000 ))" +%Y-%m-%dT%H:%M:%SZ; }

# The record times start ten hours back, as those of a backlog, and each case is
# later than the one before. All are earlier than the arrival times of T1 and
# T2: a sequence that starts behind the unit's clock is still judged on its own
# times.
T0=$(( $(date +%s) * 1000 - 36000000 ))
H=3600000

start_nats
( timeout 300 "$NATS" -s "$URL" sub vxr.alerts --raw > "$WORK/alerts.txt" 2>/dev/null ) & SUB_PID=$!
( timeout 300 "$NATS" -s "$URL" sub vxr.flow.events --raw > "$WORK/events.txt" 2>/dev/null ) & EV_PID=$!
start_rt

echo "T1 arrival"
pub vxr.login '{"user":"a1"}'; sleep 1; pub vxr.fail '{"user":"a1"}'
wait_alert a1 && ok "no header: a second apart on arrival, a match" || bad "no alert for a1: $(cat "$WORK/alerts.txt")"

echo "T2 bad header"
pub vxr.login '{"user":"a2"}' 'Vejas-Time:soon' 'Vejas-Time-Source:field'; sleep 1
pub vxr.fail '{"user":"a2"}' 'Vejas-Time:-1'
wait_alert a2 && ok "a time that is not an integer, or below 0, is none: a match on arrival" || bad "no alert for a2"
dead=$(metric vejas_dead_letters_total 'unit="detect:burst"')
[ "${dead:-0}" = "0" ] && ok "no dead letter for a bad header" || bad "the unit dead-lettered $dead"

echo "T3 record"
R=$((T0 + H))
pub vxr.login '{"user":"r1"}' "Vejas-Time:$T0"; sleep 1
pub vxr.fail '{"user":"r1"}' "Vejas-Time:$((T0 + 120000))"
pub vxr.login '{"user":"r2"}' "Vejas-Time:$R"; sleep 1
pub vxr.fail '{"user":"r2"}' "Vejas-Time:$((R + 30000))"
# one consumer, in stream order: r2's alert comes after r1's fail was read
if wait_alert r2; then
  ok "record times thirty seconds apart: a match"
  if alerted r1; then bad "record times two minutes apart matched"; else ok "record times two minutes apart, published a second apart: no match"; fi
else
  bad "no alert for r2"
fi

echo "T4 field"
F=$((T0 + 2 * H)); G=$((T0 + 3 * H))
pub vxr.login "{\"user\":\"f1\",\"@timestamp\":\"$(iso "$F")\"}" "Vejas-Time:$F" 'Vejas-Time-Source:field'; sleep 1
pub vxr.fail "{\"user\":\"f1\",\"@timestamp\":\"$(iso $((F + 10000)))\"}" "Vejas-Time:$((F + 300000))" 'Vejas-Time-Source:field'
pub vxr.login "{\"user\":\"f2\",\"@timestamp\":\"$(iso "$G")\"}" "Vejas-Time:$G"; sleep 1
pub vxr.fail "{\"user\":\"f2\",\"@timestamp\":\"$(iso $((G + 10000)))\"}" "Vejas-Time:$((G + 300000))"
if wait_alert f2; then
  ok "a record time comes after the @timestamps, ten seconds apart: a match"
  if alerted f1; then bad "field times five minutes apart matched"; else ok "field times five minutes apart beat the @timestamps: no match"; fi
else
  bad "no alert for f2"
fi

echo "T5 unreadable"
U=$((T0 + 4 * H))
pub vxr.login '{"user":"u1","timestamp":"yesterday"}' "Vejas-Time:$U"; sleep 1
pub vxr.fail '{"user":"u1","timestamp":"yesterday"}' "Vejas-Time:$((U + 30000))"
if wait_alert u1; then
  ok "a time field in no accepted form takes the record's time: a match"
  if grep -E '"user": *"u1"' "$WORK/alerts.txt" | matches -F '@time_unreadable'; then
    bad "the alert is marked: $(grep -E '"user": *"u1"' "$WORK/alerts.txt")"
  else
    ok "the alert is not marked @time_unreadable"
  fi
else
  bad "no alert for u1"
fi
if replaced=$(wait_metric vejas_detect_losses_total 'unit="detect:burst",kind="times_unreadable_replaced"' 2); then
  ok "/metrics: times_unreadable_replaced=$replaced"
else
  bad "/metrics: times_unreadable_replaced stayed at $replaced"
fi
unreadable=$(metric vejas_detect_losses_total 'unit="detect:burst",kind="times_unreadable"')
[ "${unreadable:-0}" = "0" ] && ok "/metrics: times_unreadable=0" || bad "/metrics: times_unreadable=$unreadable"
curl -s "$API/topology" > "$WORK/topo.json"
if python3 - "$WORK/topo.json" <<'PY'
import json, sys
t = json.load(open(sys.argv[1]))
l = {u["name"]: u for u in t["detects"]}["detect:burst"]["losses"]
assert l["times_unreadable_replaced"] >= 2 and l["times_unreadable"] == 0, l
PY
then ok "/topology: times_unreadable_replaced under losses"; else bad "/topology: $(cat "$WORK/topo.json")"; fi
said_on_log() { grep -q 'detect:burst: the engine lost without an error, since start: .*times_unreadable_replaced=' "$WORK/rt.log"; }
eventually 5 said_on_log && ok "a line on the log" || bad "no log line: $(grep -F 'detect:burst' "$WORK/rt.log" | tail -3)"
said_on_bus() { python3 - "$WORK/events.txt" <<'PY'
import json, sys
said = [e for e in map(json.loads, filter(str.strip, open(sys.argv[1])))
        if e.get("transition") == "losses" and e.get("unit") == "detect:burst"]
assert said and said[-1]["times_unreadable_replaced"] >= 1, said
PY
}
eventually 5 said_on_bus 2>/dev/null && ok "a losses event on vxr.flow.events" || bad "no losses event: $(cat "$WORK/events.txt")"

echo "T6 backlog"
B=$((T0 + 5 * H)); C=$((T0 + 6 * H))
stop_rt
pub vxr.login '{"user":"b1"}' "Vejas-Time:$B"
pub vxr.fail '{"user":"b1"}' "Vejas-Time:$((B + 120000))"
pub vxr.login '{"user":"b2"}' "Vejas-Time:$C"
pub vxr.fail '{"user":"b2"}' "Vejas-Time:$((C + 30000))"
start_rt
if wait_alert b2; then
  ok "a backlog read at once: record times thirty seconds apart, a match"
  if alerted b1; then bad "a backlog pair two minutes apart matched"; else ok "a backlog pair two minutes apart: no match"; fi
else
  bad "no alert for b2 after the restart"
fi
sleep 1
for u in r1 f1 b1; do
  if alerted "$u"; then bad "$u matched after the restart"; fi
done
alerted r1 || alerted f1 || alerted b1 || ok "after the restart, no pair that did not match has matched"

echo
[ "$fail" -eq 0 ] && echo "detect-record-time: all passed" || { echo "detect-record-time: FAILED"; tail -20 "$WORK/rt.log"; }
exit "$fail"
