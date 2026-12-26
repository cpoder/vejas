#!/bin/bash
# A detect unit's consumer that goes away while the unit runs, and a clean
# stop. A consumer that is gone ends the unit's attempt with an error that
# the log says and a restart that /topology counts; a unit with state takes a
# snapshot of what it acked first, and its restart makes the consumer again
# from that snapshot. A clean stop takes each unit's last snapshot before the
# process exits.
#
#   L1 the stream   the bus stream is deleted and made again while the runtime
#                   runs: the sequence says that its consumer is gone, counts
#                   a restart, and starts again on its own. The pairs published
#                   on the new stream alert once each, the run left open before
#                   the delete closes on the new stream, and the filter alerts on
#                   the new stream's orders
#   L2 the durable  the sequence's consumer alone (the one of its holding)
#                   is deleted while the runtime runs, by hand: it still holds
#                   its lease, and starts again from its snapshot, and the pairs
#                   published meanwhile alert once each, the run left open
#                   closes, and the pairs before do not alert again. The
#                   filter's durable deleted: its orders published meanwhile
#                   alert, and a new durable reads the stream from its start
#   L3 clean stop   pairs acked with no snapshot after them (the cadence is an
#                   hour), then a stop and a start: the restore stands for the
#                   last of them, nothing alerts again, and the run left open
#                   closes on a Closed published while the runtime was down
#   L4 under way    the same while pairs are published, before, during and
#                   after the stop: each alerts once
#   L5 bus down     with the bus down, a stop is prompt and says that the
#                   unit took no last snapshot
#   L6 refused      a rule that is refused at load: its unit alone is stopped,
#                   with the line, the code and the hint, is not started again,
#                   and keeps its snapshot, which the corrected rule takes up
#   L7 in hand      a stop while the filter has orders in hand: it gives them
#                   back, and the next start alerts on each within 5 s, long
#                   before the ack wait, and on none twice
#   L8 a state      a rule without state reads a quiet subject and a busy one,
#                   through a consumer each. While it is stopped, a message
#                   comes on the quiet one, and the rule is given a state: it
#                   starts with that message, and alerts on no busy one again
#
# Throwaway nats(-js)+runtime on their own ports; teardown by captured PID.
#   e2e/detect-lifecycle.sh   (after cargo build --release --manifest-path core/Cargo.toml)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
BIN="${VEJAS_BIN:-$BIN}"   # VEJAS_BIN=path runs the script against another build
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path core/Cargo.toml" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
[ -x "$NATS" ] || { echo "need the nats CLI on PATH or ~/.local/bin" >&2; exit 1; }
NATS_P=4339; HTTP_P=8739
ports_free "$NATS_P" "$HTTP_P" || exit 1
URL="nats://127.0.0.1:$NATS_P"
API="http://127.0.0.1:$HTTP_P"
STREAM=TLIFE
WORK="$(mktemp -d)"
ROOT="$WORK/root"; mkdir -p "$ROOT/detects"
NATS_PID=""; RT_PID=""; SUB_PID=""; BIG_PID=""; FLOW_PID=""
fail=0
ok()   { echo "  ✓ $1"; }
bad()  { echo "  ✗ $1"; fail=1; }
stop_bus() {
  for p in SUB_PID BIG_PID NATS_PID; do
    [ -n "${!p}" ] && { kill "${!p}" 2>/dev/null; wait "${!p}" 2>/dev/null; }
    printf -v "$p" '%s' ""
  done
}
cleanup() {
  [ -n "$FLOW_PID" ] && { kill "$FLOW_PID" 2>/dev/null; wait "$FLOW_PID" 2>/dev/null; }
  [ -n "$RT_PID" ] && { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; }
  stop_bus
  rm -rf "$WORK"
}
trap cleanup EXIT

cat > "$ROOT/detects/seq.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Opened:
    id: str
event Closed:
    id: str

stream Opens = Opened
    .from(Bus, topic: "vxl.opened")

stream Closes = Closed
    .from(Bus, topic: "vxl.closed")

stream OpenThenClose = Opened as o
    -> Closed where id == o.id as c
    .within(10m)
    .emit(id: c.id)
    .to(Bus, topic: "vxl.seq_alerts")
VPL
cat > "$ROOT/detects/big.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
    total: float

stream Orders = Order
    .from(Bus, topic: "vxl.orders")

stream Big = Order
    .where(total > 100.0)
    .emit(id: id)
    .to(Bus, topic: "vxl.big")
VPL

# bus CASE: a nats server for the case alone, on a store of its own; the
# sequence's alerts go to $WORK/CASE.txt and the filter's to $WORK/CASE-big.txt
bus() {
  stop_bus
  "$NATSD" -js -sd "$WORK/js-$1" -a 127.0.0.1 -p "$NATS_P" > "$WORK/nats-$1.log" 2>&1 & NATS_PID=$!
  local deadline=$((SECONDS+10))
  until "$NATS" -s "$URL" rtt > /dev/null 2>&1; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "nats never answered: $(tail -3 "$WORK/nats-$1.log")"; exit 1; }
    sleep 0.1
  done
  timeout 600 "$NATS" -s "$URL" sub vxl.seq_alerts --raw > "$WORK/$1.txt" 2>/dev/null & SUB_PID=$!
  timeout 600 "$NATS" -s "$URL" sub vxl.big --raw > "$WORK/$1-big.txt" 2>/dev/null & BIG_PID=$!
  sleep 0.3
}
# start_rt: the runtime. No snapshot is taken on the cadence (an hour, 10 000
# acks): the sequence's snapshots are the start's, the ones the unit takes as
# it ends an attempt, and the clean stop's.
start_rt() {
  [ -z "$RT_PID" ] || { echo "a runtime runs already: $RT_PID"; exit 1; }
  env VEJAS_ROOT="$ROOT" NATS_URL="$URL" VEJAS_STREAM="$STREAM" VEJAS_SUBJECT_ROOT=vxl \
    VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS="${ACK_WAIT:-2}" VEJAS_SNAPSHOT_SECS=3600 \
    VEJAS_IDLE_CLOSE_SECS=0 VEJAS_EMIT_IDS="${EMIT_IDS:-on}" \
    "$BIN" >> "$WORK/rt.log" 2>&1 &
  RT_PID=$!
  local deadline=$((SECONDS+30))
  until curl -sf -o /dev/null "$API/healthz"; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "the runtime never answered: $(tail -5 "$WORK/rt.log")"; exit 1; }
    sleep 0.05
  done
  local u
  for u in ${WAITS_FOR:-seq big}; do
    eventually 20 running "detect:$u" || { echo "detect:$u never ran"; diag; exit 1; }
  done
}
stop_rt() { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; RT_PID=""; }
# pub SUBJECT PAYLOAD: published once the stream has stored it
pub() { "$NATS" -s "$URL" pub -J "$1" "$2" > /dev/null 2>&1 || bad "not stored: $1 $2"; }
opened() { pub vxl.opened "{\"event_type\":\"Opened\",\"id\":\"$1\"}"; }
closed() { pub vxl.closed "{\"event_type\":\"Closed\",\"id\":\"$1\"}"; }
pair() { opened "$1"; closed "$1"; }
order() { pub vxl.orders "{\"event_type\":\"Order\",\"id\":\"$1\",\"total\":500.0}"; }
eventually() { # seconds command...: true once the command is, false after the seconds
  local deadline=$((SECONDS+$1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
unit() { # UNIT FIELD: the field of the unit in /topology
  curl -s "$API/topology" | python3 -c "
import json, sys
d = {u['name']: u for u in json.load(sys.stdin)['detects']}
print(d.get('$1', {}).get('$2'))" 2>/dev/null
}
running() { [ "$(unit "$1" status)" = running ]; }
settled() { # UNIT: the consumer it reads now acked every message it delivered, and none waits
  "$NATS" -s "$URL" consumer info "$STREAM" "$(unit "$1" consumer)" --json 2>/dev/null | python3 -c "
import json, sys
c = json.load(sys.stdin)
sys.exit(0 if c['num_ack_pending'] == 0 and c['num_pending'] == 0 else 1)"
}
seen() { grep -cE "\"id\": *\"$2\"" "$WORK/$1"; }   # FILE ID: how many alerts of that id
once() { # FILE ID...: each id alerted once
  local id
  for id in "${@:2}"; do [ "$(seen "$1" "$id")" = 1 ] || return 1; done
}
counts() { # FILE ID...: how many times each id alerted
  local id
  for id in "${@:2}"; do printf '%s=%s ' "$id" "$(seen "$1" "$id")"; done
}
log_since() { tail -n +"$(($1 + 1))" "$WORK/rt.log"; }
restored_since() { # LINE: the stream sequence of the sequence's restores after LINE
  log_since "$1" | grep -oE 'detect:seq: restored its snapshot \([0-9]+ bytes, stream seq [0-9]+' \
    | grep -oE '[0-9]+$' | tr '\n' ' ' | sed 's/ $//'
}
diag() { echo "    log:"; grep -E 'detect:(seq|big)|shutdown' "$WORK/rt.log" | tail -14 | sed 's/^/      /'; }
remade() { # the stream deleted and made again with the same config
  "$NATS" -s "$URL" stream info "$STREAM" --json 2>/dev/null \
    | python3 -c "import json, sys; print(json.dumps(json.load(sys.stdin)['config']))" > "$WORK/stream.json"
  "$NATS" -s "$URL" stream rm "$STREAM" -f > /dev/null 2>&1 || bad "the stream was not deleted"
  "$NATS" -s "$URL" stream add "$STREAM" --config "$WORK/stream.json" > /dev/null 2>&1 || bad "the stream was not made again"
}
# went_restarting LINE: since that line of the log, the sequence ended on an
# error that says its consumer is gone, and /topology counts a restart. The
# status `restarting` lasts a second at most: a sample can miss it
went_restarting() { log_since "$1" | matches -E 'detect:seq: .*consumer .*gone' && [ "$(unit detect:seq restarts)" -ge 1 ]; }

echo "L1 the stream deleted and made again while the runtime runs"
bus l1
start_rt
pair p1; pair p2; pair p3; opened keep; order o1
l1_before() { once l1.txt p1 p2 p3 && once l1-big.txt o1 && settled detect:seq && settled detect:big; }
eventually 20 l1_before || bad "before the delete: $(counts l1.txt p1 p2 p3) $(counts l1-big.txt o1)"
LOG_AT=$(wc -l < "$WORK/rt.log")
remade
pair q1; pair q2; pair q3; closed keep; order o2
l1_after() { [ "$(seen l1.txt q3)" -ge 1 ] && [ "$(seen l1.txt keep)" -ge 1 ] && [ "$(seen l1-big.txt o2)" -ge 1 ] \
  && settled detect:seq && settled detect:big; }
eventually 30 l1_after
went_restarting "$LOG_AT" && ok "the sequence says that its consumer is gone, and counts a restart: $(log_since "$LOG_AT" | grep -m1 -E 'detect:seq: .*consumer .*gone' | cut -c1-110)" \
  || bad "the sequence never said that its consumer is gone, restarts $(unit detect:seq restarts): $(log_since "$LOG_AT" | grep -m3 'detect:seq: ' | cut -c1-120 | tr '\n' ';')"
running detect:seq && ok "and runs again, with no restart by hand" || bad "the sequence is $(unit detect:seq status)"
log_since "$LOG_AT" | matches -F 'detect:seq: the bus stream TLIFE was made again since its snapshot' \
  && ok "its restart read the stream made again from its first message" || bad "its restart did not see the stream made again"
once l1.txt q1 q2 q3 && ok "the 3 pairs published on the new stream alerted, once each" \
  || bad "the pairs on the new stream alerted: $(counts l1.txt q1 q2 q3)"
[ "$(seen l1.txt keep)" = 1 ] && ok "the run left open before the delete closed on the new stream, once: the snapshot taken as the attempt ended kept it" \
  || bad "the run left open before the delete alerted $(seen l1.txt keep) times"
once l1.txt p1 p2 p3 && ok "the 3 pairs before the delete did not alert again" || bad "the pairs before alerted: $(counts l1.txt p1 p2 p3)"
once l1-big.txt o1 o2 && ok "the filter alerted on the order of the new stream, and not again on the one before" \
  || bad "the filter alerted: $(counts l1-big.txt o1 o2)"
stop_rt

echo "L2 the durable deleted while the runtime runs"
bus l2
start_rt
pair r1; pair r2; pair r3; opened hold; order o3
l2_before() { once l2.txt r1 r2 r3 && once l2-big.txt o3 && settled detect:seq && settled detect:big; }
eventually 20 l2_before || bad "before the delete: $(counts l2.txt r1 r2 r3) $(counts l2-big.txt o3)"
LOG_AT=$(wc -l < "$WORK/rt.log")
"$NATS" -s "$URL" consumer rm "$STREAM" "$(unit detect:seq consumer)" -f > /dev/null 2>&1 || bad "the sequence's consumer was not deleted"
"$NATS" -s "$URL" consumer rm "$STREAM" "$(unit detect:big consumer)" -f > /dev/null 2>&1 || bad "the filter's durable was not deleted"
pair s1; pair s2; pair s3; closed hold; order o4
l2_after() { [ "$(seen l2.txt s3)" -ge 1 ] && [ "$(seen l2.txt hold)" -ge 1 ] && [ "$(seen l2-big.txt o4)" -ge 1 ] \
  && settled detect:seq && settled detect:big; }
eventually 30 l2_after
went_restarting "$LOG_AT" && ok "the sequence says that its consumer is gone, and counts a restart" \
  || bad "the sequence never said that its consumer is gone, restarts $(unit detect:seq restarts): $(log_since "$LOG_AT" | grep -m3 'detect:seq: ' | cut -c1-120 | tr '\n' ';')"
once l2.txt s1 s2 s3 && ok "the 3 pairs published while its consumer was gone alerted, once each: nothing skipped" \
  || bad "the pairs published while its consumer was gone alerted: $(counts l2.txt s1 s2 s3)"
[ "$(seen l2.txt hold)" = 1 ] && ok "the run left open closed, once" || bad "the run left open alerted $(seen l2.txt hold) times"
once l2.txt r1 r2 r3 && ok "the 3 pairs before did not alert again: nothing replayed" \
  || bad "the pairs before alerted: $(counts l2.txt r1 r2 r3)"
[ "$(seen l2-big.txt o4)" -ge 1 ] && ok "the filter alerted on the order published while its durable was gone" \
  || bad "the filter never alerted on o4"
echo "  · the filter's new durable reads the stream from its start: o3 alerted $(seen l2-big.txt o3) times"
stop_rt

echo "L3 a clean stop, then a start"
bus l3
start_rt
opened late
for i in 1 2 3 4 5; do pair "t$i"; done
l3_before() { once l3.txt t1 t2 t3 t4 t5 && settled detect:seq; }
eventually 20 l3_before || bad "before the stop: $(counts l3.txt t1 t2 t3 t4 t5)"
# the last message the sequence acked: the stream ends with t5's alert
LAST=$("$NATS" -s "$URL" req "\$JS.API.STREAM.MSG.GET.$STREAM" '{"last_by_subj":"vxl.closed"}' --raw 2>/dev/null \
  | python3 -c "import json, sys; print(json.load(sys.stdin)['message']['seq'])")
LOG_AT=$(wc -l < "$WORK/rt.log")
stop_rt
log_since "$LOG_AT" | matches -F 'detect:seq: the consumer reader stopped' \
  && bad "the stop said: the consumer reader stopped" || ok "the stop ended the sequence without an error"
closed late
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt
at=$(restored_since "$LOG_AT")
[ "$at" = "$LAST" ] && ok "the restore stands for the last message acked, stream seq $LAST" \
  || bad "the restore stands for stream seq '$at', not $LAST, the last message acked"
eventually 20 settled detect:seq
l3_late() { [ "$(seen l3.txt late)" -ge 1 ]; }
eventually 10 l3_late
sleep 1
[ "$(seen l3.txt late)" = 1 ] && ok "the run left open closed on the Closed published while the runtime was down, once" \
  || bad "the run left open alerted $(seen l3.txt late) times"
once l3.txt t1 t2 t3 t4 t5 && ok "the 5 pairs acked before the stop did not alert again" \
  || bad "the pairs acked before the stop alerted: $(counts l3.txt t1 t2 t3 t4 t5)"
stop_rt

echo "L4 a clean stop while pairs are published, then a start"
bus l4
start_rt
for i in 1 2 3; do pair "v$i"; done
l4_before() { once l4.txt v1 v2 v3 && settled detect:seq; }
eventually 20 l4_before || bad "before the stop: $(counts l4.txt v1 v2 v3)"
LOG_AT=$(wc -l < "$WORK/rt.log")
# 30 pairs, one after the other, over a second or two: the stop comes
# while they are published
( for i in $(seq 1 30); do pair "f$i"; sleep 0.02; done ) & FLOW_PID=$!
sleep 0.6
stop_rt
wait "$FLOW_PID"; FLOW_PID=""
log_since "$LOG_AT" | matches -F 'detect:seq: it stops: its last snapshot stands for stream seq' \
  && ok "the sequence took its last snapshot as it stopped, events arriving" \
  || bad "the sequence took no last snapshot as it stopped: $(log_since "$LOG_AT" | grep -m1 -E 'detect:seq: ' | cut -c1-120)"
start_rt
l4_after() { [ "$(seen l4.txt f30)" -ge 1 ] && settled detect:seq; }
eventually 30 l4_after
sleep 1
F=""; for i in $(seq 1 30); do F="$F f$i"; done
# shellcheck disable=SC2086
once l4.txt $F && ok "the 30 pairs published across the stop alerted once each: nothing replayed, nothing skipped" \
  || bad "the pairs published across the stop alerted: $(counts l4.txt $F)"
once l4.txt v1 v2 v3 && ok "the 3 pairs acked before them did not alert again" \
  || bad "the pairs acked before them alerted: $(counts l4.txt v1 v2 v3)"

echo "L5 a clean stop with the bus down"
pair u1
eventually 10 once l4.txt u1 || bad "u1 never alerted"
kill "$NATS_PID" 2>/dev/null; wait "$NATS_PID" 2>/dev/null; NATS_PID=""
sleep 1
LOG_AT=$(wc -l < "$WORK/rt.log")
t0=$(date +%s%N)
stop_rt
took=$(( ($(date +%s%N) - t0) / 1000000 ))
[ "$took" -lt 8000 ] && ok "the runtime stopped in ${took} ms" || bad "the runtime took ${took} ms to stop"
log_since "$LOG_AT" | matches -F 'detect:seq: it stops: no last snapshot, the connection to the bus is down' \
  && ok "the log says the sequence took no last snapshot, the bus being down" \
  || bad "the log says nothing of the sequence's last snapshot: $(log_since "$LOG_AT" | grep -m1 -E 'detect:seq: ' | cut -c1-120)"

echo "L7 a clean stop while a rule without state has orders in hand"
bus l7
ACK_WAIT=60 start_rt
stop_rt
N=20000
"$NATS" -s "$URL" pub vxl.orders '{"event_type":"Order","id":"m{{Count}}","total":500.0}' --count $N > /dev/null 2>&1
env VEJAS_ROOT="$ROOT" NATS_URL="$URL" VEJAS_STREAM="$STREAM" VEJAS_SUBJECT_ROOT=vxl \
  VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS=60 VEJAS_IDLE_CLOSE_SECS=0 \
  "$BIN" >> "$WORK/rt.log" 2>&1 & RT_PID=$!
for _ in $(seq 1 1000); do [ -s "$WORK/l7-big.txt" ] && break; sleep 0.01; done
stop_rt
sleep 0.5
alerted() { grep -c '"id"' "$WORK/l7-big.txt"; }
BEFORE=$(alerted)
[ "$BEFORE" -gt 0 ] && [ "$BEFORE" -lt $N ] && ok "stopped with $BEFORE of the $N orders alerted" \
  || bad "the stop did not come in the middle: $BEFORE of $N alerted"
ACK_WAIT=60 start_rt
all_alerted() { [ "$(alerted)" -ge $N ]; }
eventually 5 all_alerted && ok "every order alerted within 5 s of the start" || bad "5 s after the start, $(alerted) of $N alerted"
sleep 1
[ "$(alerted)" = $N ] && [ "$(grep -oE '"id": *"m[0-9]+"' "$WORK/l7-big.txt" | sort -u | wc -l)" = $N ] \
  && ok "none lost, none twice" || bad "$(alerted) alerts for $N orders"
stop_rt

echo "L6 a rule that is refused at load"
bus l6
start_rt
opened w1
eventually 10 settled detect:seq || bad "w1 was not taken"
stop_rt
cp "$ROOT/detects/seq.vpl" "$WORK/seq.vpl"
printf '\nstream NoId = Opened\n    .where(id == null)\n    .emit(id: id)\n' >> "$ROOT/detects/seq.vpl"
LOG_AT=$(wc -l < "$WORK/rt.log")
WAITS_FOR=big start_rt
refused() { [ "$(unit detect:seq status)" = failed ]; }
eventually 10 refused || bad "detect:seq is $(unit detect:seq status)"
sleep 4
why=$(unit detect:seq last_error)
printf '%s' "$why" | matches -E 'error\[E064\]' && printf '%s' "$why" | matches -F 'hint:' && printf '%s' "$why" | matches -E '[0-9]+:[0-9]+' \
  && [ "$(unit detect:seq health)" = stopped ] && [ "$(unit detect:seq restarts)" = 0 ] \
  && curl -s "$API/metrics" | matches -F 'vejas_unit_up{unit="detect:seq",kind="detect"} 0' \
  && ok "the unit is stopped with the line, the code and the hint, and is not started again" \
  || bad "refused unit: $(unit detect:seq health), $(unit detect:seq restarts) restarts: $why"
[ "$(log_since "$LOG_AT" | grep -c 'error\[E064\]')" = 1 ] && ok "the log says it once" \
  || bad "the log says it $(log_since "$LOG_AT" | grep -c 'error\[E064\]') times"
order o6
big6() { [ "$(seen l6-big.txt o6)" -ge 1 ]; }
eventually 10 big6 && ok "the other unit runs" || bad "o6 never alerted: $(unit detect:big status)"
cp "$WORK/seq.vpl" "$ROOT/detects/seq.vpl"
curl -s -m 5 -o /dev/null -X POST "$API/reload"
eventually 20 running detect:seq || bad "the corrected rule did not start: $(unit detect:seq status)"
closed w1
w1() { [ "$(seen l6.txt w1)" -ge 1 ]; }
eventually 20 w1 && once l6.txt w1 && ok "the corrected rule starts, once a reload took it, and completes what was open: its snapshot stayed" \
  || bad "w1 alerted: $(counts l6.txt w1)"
stop_rt

echo "L8 a rule is given a state while a message waits on a quiet subject"
bus l8
gain() { # STREAMS: the rule, with what it does beside
  printf 'connector Bus = nats (\n    url: "x"\n)\nevent Quiet:\n    id: str\nevent Busy:\n    id: str\n%s' "$1" > "$ROOT/detects/gain.vpl"
}
QUIET='stream Quiets = Quiet
    .from(Bus, topic: "vxl.quiet")
'
BUSY='stream Busies = Busy
    .from(Bus, topic: "vxl.busy")
    .emit(id: id)
    .to(Bus, topic: "vxl.big")
'
TWICE='stream Twice = Quiet as a
    -> Quiet where id == a.id as b
    .within(10m)
    .emit(id: b.id)
    .to(Bus, topic: "vxl.seq_alerts")
'
quiet() { pub vxl.quiet "{\"event_type\":\"Quiet\",\"id\":\"$1\"}"; }
busy() { pub vxl.busy "{\"event_type\":\"Busy\",\"id\":\"$1\"}"; }
# an alert that is raised again is seen again: the stream would drop it by its id
gain "$QUIET"
EMIT_IDS=off WAITS_FOR="seq big gain" start_rt
quiet q1
eventually 10 settled detect:gain || bad "q1 was not taken"
gain "$QUIET$BUSY"
curl -s -m 5 -o /dev/null -X POST "$API/reload"
eventually 10 running detect:gain || bad "the rule did not start again: $(unit detect:gain status)"
sleep 1
N8=""; for i in $(seq 1 12); do N8="$N8 b$i"; busy "b$i"; done
# shellcheck disable=SC2086
eventually 10 once l8-big.txt $N8 || bad "the busy subject alerted: $(counts l8-big.txt $N8)"
stop_rt
quiet q2
gain "$QUIET$BUSY$TWICE"
EMIT_IDS=off WAITS_FOR="seq big gain" start_rt
quiet q2; busy b13
eventually 10 once l8.txt q2 && ok "the rule with a state took the message that waited" || bad "q2 alerted: $(counts l8.txt q2)"
eventually 10 once l8-big.txt b13
sleep 1
# shellcheck disable=SC2086
once l8-big.txt $N8 b13 && ok "and no message of the busy subject again" || bad "the busy subject alerted: $(counts l8-big.txt $N8 b13)"
stop_rt

echo
[ "$fail" -eq 0 ] && echo "detect-lifecycle: all passed" || { echo "detect-lifecycle: FAILED"; diag; }
exit "$fail"
