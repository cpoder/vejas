#!/bin/bash
# A detect unit's snapshot names the bus stream its sequence is of: the time
# the server made the stream. A stream deleted and made again under the same
# name while the runtime is down is another stream: at its start the unit
# keeps its state, reads the new stream from its first message, says so on
# its log and counts it in streams_reset. Each case runs on a bus of its own,
# where the sequence's snapshot stands for stream seq 31: pairs up to it, each
# alerted once, and at 31 an Opened left open.
#
#   A  the stream made again with 2 pairs while the runtime is down, so that
#      it ends before seq 31: both pairs alert, once each, and the run left
#      open closes on a Closed of the new stream
#   B  the same with 20 pairs, so that it ends past seq 31: all 20 alert,
#      once each. A restart then resumes on the new stream: a pair published
#      while the runtime was down alerts once, and nothing is replayed
#   C  the stream untouched: the restart resumes at seq 32. The run left open
#      closes on the Closed published while the runtime was down, and nothing
#      before it is replayed
#
# Throwaway nats(-js)+runtime on their own ports; teardown by captured PID.
#   e2e/detect-remade.sh   (after cargo build --release --manifest-path core/Cargo.toml)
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
NATS_P=4336; HTTP_P=8736
ports_free "$NATS_P" "$HTTP_P" || exit 1
URL="nats://127.0.0.1:$NATS_P"
API="http://127.0.0.1:$HTTP_P"
STREAM=TREMADE
WORK="$(mktemp -d)"
ROOT="$WORK/root"; mkdir -p "$ROOT/detects"
NATS_PID=""; RT_PID=""; SUB_PID=""
fail=0
ok()   { echo "  ✓ $1"; }
bad()  { echo "  ✗ $1"; fail=1; }
stop_bus() {
  [ -n "$SUB_PID" ] && { kill "$SUB_PID" 2>/dev/null; wait "$SUB_PID" 2>/dev/null; SUB_PID=""; }
  [ -n "$NATS_PID" ] && { kill "$NATS_PID" 2>/dev/null; wait "$NATS_PID" 2>/dev/null; NATS_PID=""; }
}
cleanup() {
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
    .from(Bus, topic: "vxr.opened")

stream Closes = Closed
    .from(Bus, topic: "vxr.closed")

stream OpenThenClose = Opened as o
    -> Closed where id == o.id as c
    .within(10m)
    .emit(id: c.id)
    .to(Bus, topic: "vxr.alerts")
VPL

# bus CASE: a nats server for the case alone, on a store of its own, and the
# alerts it carries written to $WORK/CASE.txt
bus() {
  stop_bus
  "$NATSD" -js -sd "$WORK/js-$1" -a 127.0.0.1 -p "$NATS_P" > "$WORK/nats-$1.log" 2>&1 & NATS_PID=$!
  local deadline=$((SECONDS+10))
  until "$NATS" -s "$URL" rtt > /dev/null 2>&1; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "nats never answered: $(tail -3 "$WORK/nats-$1.log")"; exit 1; }
    sleep 0.1
  done
  timeout 600 "$NATS" -s "$URL" sub vxr.alerts --raw > "$WORK/$1.txt" 2>/dev/null & SUB_PID=$!
  sleep 0.3
}
# start_rt: the runtime. The sequence takes a snapshot after each batch, so
# that the last one stands for the last message it acked.
start_rt() {
  env VEJAS_ROOT="$ROOT" NATS_URL="$URL" VEJAS_STREAM="$STREAM" VEJAS_SUBJECT_ROOT=vxr \
    VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS=2 VEJAS_SNAPSHOT_ACKS=1 \
    VEJAS_IDLE_CLOSE_SECS=0 \
    "$BIN" >> "$WORK/rt.log" 2>&1 &
  RT_PID=$!
  local deadline=$((SECONDS+30))
  until curl -sf -o /dev/null "$API/healthz"; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "the runtime never answered: $(tail -5 "$WORK/rt.log")"; exit 1; }
    sleep 0.05
  done
  eventually 20 running || { echo "detect:seq never ran"; diag; exit 1; }
}
stop_rt() { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; RT_PID=""; }
# pub SUBJECT PAYLOAD: published once the stream has stored it
pub() { "$NATS" -s "$URL" pub -J "$1" "$2" > /dev/null 2>&1 || bad "not stored: $1 $2"; }
pair() {
  pub vxr.opened "{\"event_type\":\"Opened\",\"id\":\"$1\"}"
  pub vxr.closed "{\"event_type\":\"Closed\",\"id\":\"$1\"}"
}
eventually() { # seconds command...: true once the command is, false after the seconds
  local deadline=$((SECONDS+$1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
running() { # detect:seq is running, as /topology says
  curl -s "$API/topology" | python3 -c "
import json, sys
d = {u['name']: u for u in json.load(sys.stdin)['detects']}
sys.exit(0 if d.get('detect:seq', {}).get('status') == 'running' else 1)" 2>/dev/null
}
metric() { # name labels -> value, empty when the series is not there
  curl -s "$API/metrics" | grep -F "$1{$2} " | awk '{print $2}'
}
reset_count() { metric vejas_detect_losses_total 'unit="detect:seq",kind="streams_reset"'; }
last_seq() {
  "$NATS" -s "$URL" stream info "$STREAM" --json 2>/dev/null \
    | python3 -c "import json, sys; print(json.load(sys.stdin)['state']['last_seq'])"
}
# consumer: the consumer the sequence reads now, as /topology says (the one of
# its holding of its lease)
consumer() {
  curl -s "$API/topology" | python3 -c "
import json, sys
print(next((d.get('consumer') or '' for d in json.load(sys.stdin)['detects'] if d['name'] == 'detect:seq'), ''))" 2>/dev/null
}
# settled: the sequence's consumer acked every message it delivered, and none waits
settled() {
  "$NATS" -s "$URL" consumer info "$STREAM" "$(consumer)" --json 2>/dev/null | python3 -c "
import json, sys
c = json.load(sys.stdin)
sys.exit(0 if c['num_ack_pending'] == 0 and c['num_pending'] == 0 else 1)"
}
# seen CASE ID: how many alerts of that id the case's bus carried
seen() { grep -cE "\"id\": *\"$2\"" "$WORK/$1.txt"; }
# once CASE PREFIX FROM TO: every id PREFIXn, n from FROM to TO, alerted once
once() {
  local n
  for ((n = $3; n <= $4; n++)); do [ "$(seen "$1" "$2$n")" = 1 ] || return 1; done
}
# counts CASE PREFIX FROM TO: how many of the ids PREFIXn alerted how many times
counts() {
  local n
  for ((n = $3; n <= $4; n++)); do seen "$1" "$2$n"; done | sort -n | uniq -c \
    | awk '{printf "%s%s ids %s times", (NR > 1 ? ", " : ""), $1, $2}'
}
log_since() { tail -n +"$(($1 + 1))" "$WORK/rt.log"; }
# restored_since LINE: the stream sequence of the sequence's restore after LINE
restored_since() {
  log_since "$1" | grep -oE 'detect:seq: restored its snapshot \([0-9]+ bytes, stream seq [0-9]+' \
    | grep -oE '[0-9]+$' | tr '\n' ' ' | sed 's/ $//'
}
diag() { echo "    log:"; grep -E 'detect:seq' "$WORK/rt.log" | tail -12 | sed 's/^/      /'; }

# at_31 CASE: a bus of its own, where the sequence's snapshot stands for
# stream seq 31. A first run makes the stream and the consumer, then the pairs
# CASE1.. and, at seq 31, an Opened CASEopen are published while the runtime
# is down; a second run alerts on each pair, and its snapshot after the last
# batch stands for 31. Sets PAIRS.
at_31() {
  bus "$1"
  start_rt
  stop_rt
  local n
  n=$((31 - $(last_seq) - 1))
  [ "$n" -ge 0 ] || { echo "the first run left the stream at $(last_seq)"; exit 1; }
  if [ $((n % 2)) = 1 ]; then pub vxr.noise '{"event_type":"Noise"}'; n=$((n - 1)); fi
  PAIRS=$((n / 2))
  for ((i = 1; i <= PAIRS; i++)); do pair "$1$i"; done
  pub vxr.opened "{\"event_type\":\"Opened\",\"id\":\"$1open\"}"
  [ "$(last_seq)" = 31 ] || { echo "the stream ends at $(last_seq), not at 31"; exit 1; }
  start_rt
  all_before() { once "$1" "$1" 1 "$PAIRS" && settled; }
  eventually 20 all_before "$1" || { echo "the $PAIRS pairs before seq 31 did not alert: $(counts "$1" "$1" 1 "$PAIRS")"; diag; exit 1; }
  stop_rt
}
# remade: the stream deleted and made again with the same config
remade() {
  "$NATS" -s "$URL" stream info "$STREAM" --json 2>/dev/null \
    | python3 -c "import json, sys; print(json.dumps(json.load(sys.stdin)['config']))" > "$WORK/stream.json"
  "$NATS" -s "$URL" stream rm "$STREAM" -f > /dev/null 2>&1 || bad "the stream was not deleted"
  "$NATS" -s "$URL" stream add "$STREAM" --config "$WORK/stream.json" > /dev/null 2>&1 || bad "the stream was not made again"
  [ "$(last_seq)" = 0 ] || bad "the stream made again is not empty: it ends at $(last_seq)"
}
# restored_at_31 LINE: the restore after LINE was of the snapshot at 31
restored_at_31() {
  local at; at=$(restored_since "$1")
  [ "$at" = 31 ] && ok "the sequence restored its snapshot at stream seq 31" \
    || bad "the sequence restored its snapshot at stream seq '${at}', not 31"
}
# said_made_again LINE: the log said once, after LINE, that the stream was made again
said_made_again() {
  local n; n=$(log_since "$1" | grep -cF "detect:seq: the bus stream $STREAM was made again since its snapshot at stream seq 31")
  [ "$n" = 1 ] && ok "the log says the stream was made again: $(log_since "$1" | grep -F 'was made again' | sed 's/^.*detect:seq: //' | cut -c1-120)…" \
    || bad "the log said $n times that the stream was made again"
}

echo "A the stream made again with 2 pairs"
at_31 a
remade
pub vxr.closed '{"event_type":"Closed","id":"aopen"}'
pair anew1
pair anew2
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt
restored_at_31 "$LOG_AT"
said_made_again "$LOG_AT"
a_done() { [ "$(seen a anew1)" -ge 1 ] && [ "$(seen a anew2)" -ge 1 ] && [ "$(seen a aopen)" -ge 1 ] && settled; }
eventually 20 a_done
sleep 1
once a anew 1 2 && ok "the 2 pairs of the stream made again alerted, once each" \
  || bad "the 2 pairs of the stream made again alerted: $(counts a anew 1 2)"
[ "$(seen a aopen)" = 1 ] && ok "the run left open at the snapshot closed on the stream made again, once" \
  || bad "the run left open at the snapshot alerted $(seen a aopen) times"
once a a 1 "$PAIRS" && ok "the $PAIRS pairs before the snapshot did not alert again" \
  || bad "the $PAIRS pairs before the snapshot alerted: $(counts a a 1 "$PAIRS")"
r=$(reset_count)
[ "$r" = 1 ] && ok "streams_reset=1" || bad "streams_reset=${r:-?}"
stop_rt

echo "B the stream made again with 20 pairs"
at_31 b
remade
for ((i = 1; i <= 20; i++)); do pair "bnew$i"; done
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt
restored_at_31 "$LOG_AT"
said_made_again "$LOG_AT"
b_done() { [ "$(grep -cE '"id": *"bnew' "$WORK/b.txt")" -ge 20 ] && settled; }
eventually 20 b_done
sleep 1
once b bnew 1 20 && ok "the 20 pairs of the stream made again alerted, once each" \
  || bad "the 20 pairs of the stream made again alerted: $(counts b bnew 1 20)"
r=$(reset_count)
[ "$r" = 1 ] && ok "streams_reset=1" || bad "streams_reset=${r:-?}"
stop_rt
# The snapshots since name the new stream: a restart resumes on it.
pair bnew21
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt
b_next() { [ "$(seen b bnew21)" -ge 1 ] && settled; }
eventually 20 b_next
sleep 1
[ "$(seen b bnew21)" = 1 ] && ok "after a restart, the pair published while the runtime was down alerted once" \
  || bad "after a restart, the pair published while the runtime was down alerted $(seen b bnew21) times"
once b bnew 1 20 && ok "and the 20 pairs did not alert again" || bad "the 20 pairs alerted: $(counts b bnew 1 20)"
log_since "$LOG_AT" | matches -F 'was made again' && bad "the restart took the stream for one made again" \
  || ok "the restart took the stream for the one it read"
stop_rt

echo "C the stream untouched"
at_31 c
pub vxr.closed '{"event_type":"Closed","id":"copen"}'
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt
restored_at_31 "$LOG_AT"
c_done() { [ "$(seen c copen)" -ge 1 ] && settled; }
eventually 20 c_done
sleep 1
[ "$(seen c copen)" = 1 ] && ok "the run left open at the snapshot closed on the Closed published while the runtime was down, once" \
  || bad "the run left open at the snapshot alerted $(seen c copen) times"
once c c 1 "$PAIRS" && ok "the $PAIRS pairs before the snapshot did not alert again: nothing was replayed" \
  || bad "the $PAIRS pairs before the snapshot alerted: $(counts c c 1 "$PAIRS")"
log_since "$LOG_AT" | matches -F 'was made again' && bad "the stream untouched was taken for one made again" \
  || ok "the stream untouched was taken for the one the snapshot names"
r=$(reset_count)
[ "${r:-0}" = 0 ] && ok "streams_reset=0" || bad "streams_reset=$r"
stop_rt

echo
[ "$fail" -eq 0 ] && echo "detect-remade: all passed" || { echo "detect-remade: FAILED"; diag; }
exit "$fail"
