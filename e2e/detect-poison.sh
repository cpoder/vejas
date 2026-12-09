#!/bin/bash
# A message a detect unit's engine panics on twice is a dead letter, and the
# unit goes on (ADR-0015, Amendment D). The panics are test faults: a runtime
# built with `--features test-faults`, which no release build and no image
# has, panics as its engine takes in a payload that holds
# VEJAS_TEST_PANIC_FEED, or as the unit named by VEJAS_TEST_PANIC_RESTORE
# restores its snapshot. The backlog of each case is published while the
# runtime is down, so that the unit reads it in one batch, the poison among
# the others.
#
#   P1 sequence   a stateful `Opened -> Closed`, with the poison between two
#                 pairs: one dead letter, with attempts 2, the poison's stream
#                 sequence and a Nats-Msg-Id; a1 alerts once, a2 never; the
#                 consumer's ack floor passes the poison and nothing waits
#   P2 filter     the same for a stateless filter, by redelivery: orders 1
#                 and 3 alert once, order 2 is the dead letter
#   P3 kill -9    after the letters: the restart feeds the poison to neither
#                 unit and writes no second letter; a3 and order 4, published
#                 after it, alert once
#   P4 restore    a restore that panics twice drops the snapshot: the unit
#                 runs on from its ack floor, counts the stream that starts
#                 again in streams_reset, and the run its snapshot held is gone
#
# Throwaway nats(-js)+runtime on their own ports; teardown by captured PID.
#   VEJAS_BIN=core/target/debug/vejas-runtime e2e/detect-poison.sh
# after `cargo build --manifest-path core/Cargo.toml --features test-faults`.
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${VEJAS_BIN:-core/target/debug/vejas-runtime}"
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$BIN" ] || { echo "build first: cargo build --manifest-path core/Cargo.toml --features test-faults" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
if ! grep -q -a VEJAS_TEST_PANIC_FEED "$BIN"; then
  echo "$BIN has no test faults: cargo build --manifest-path core/Cargo.toml --features test-faults" >&2
  exit 1
fi
NATS_P=4334; HTTP_P=8734
ports_free "$NATS_P" "$HTTP_P" || exit 1
URL="nats://127.0.0.1:$NATS_P"
API="http://127.0.0.1:$HTTP_P"
WORK="$(mktemp -d)"
ROOT="$WORK/root"; mkdir -p "$ROOT/detects"
NATS_PID=""; RT_PID=""; SEQ_PID=""; BIG_PID=""
fail=0
ok()   { echo "  ✓ $1"; }
bad()  { echo "  ✗ $1"; fail=1; }
cleanup() {
  [ -n "$SEQ_PID" ] && { kill "$SEQ_PID" 2>/dev/null; wait "$SEQ_PID" 2>/dev/null; }
  [ -n "$BIG_PID" ] && { kill "$BIG_PID" 2>/dev/null; wait "$BIG_PID" 2>/dev/null; }
  [ -n "$RT_PID" ] && { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; }
  [ -n "$NATS_PID" ] && { kill "$NATS_PID" 2>/dev/null; wait "$NATS_PID" 2>/dev/null; }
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
    .from(Bus, topic: "vxq.opened")

stream Closes = Closed
    .from(Bus, topic: "vxq.closed")

stream OpenThenClose = Opened as o
    -> Closed where id == o.id as c
    .within(10m)
    .emit(id: c.id)
    .to(Bus, topic: "vxq.seq_alerts")
VPL
cat > "$ROOT/detects/big.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: int
    total: float

stream Orders = Order
    .from(Bus, topic: "vxq.orders")

stream Big = Order
    .where(total > 100.0)
    .emit(id: id)
    .to(Bus, topic: "vxq.big")
VPL

start_nats() { "$NATSD" -js -sd "$WORK/js" -a 127.0.0.1 -p "$NATS_P" > /dev/null 2>&1 & NATS_PID=$!; sleep 0.5; }
# start_rt [NAME=VALUE...]: the runtime, with these faults. Only the faults'
# snapshots are taken: the cadence is an hour, so that what a restart replays
# is what the guard left. An ack waits 2 s, so that a stateless unit has its
# messages back soon.
start_rt() {
  env "$@" VEJAS_ROOT="$ROOT" NATS_URL="$URL" VEJAS_STREAM=TPOISON VEJAS_SUBJECT_ROOT=vxq \
    VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS=2 VEJAS_SNAPSHOT_SECS=3600 \
    VEJAS_IDLE_CLOSE_SECS=0 \
    "$BIN" >> "$WORK/rt.log" 2>&1 &
  RT_PID=$!
  local deadline=$((SECONDS+30))
  until curl -sf -o /dev/null "$API/healthz"; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "the runtime never answered: $(tail -5 "$WORK/rt.log")"; exit 1; }
    sleep 0.05
  done
}
stop_rt() { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; RT_PID=""; }
crash_rt() { kill -9 "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; RT_PID=""; }
pub() { "$NATS" -s "$URL" pub "$1" "$2" > /dev/null 2>&1; }
metric() { # name labels -> value, empty when the series is not there
  curl -s "$API/metrics" | grep -F "$1{$2} " | awk '{print $2}'
}
eventually() { # seconds command...: true once the command is, false after the seconds
  local deadline=$((SECONDS+$1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
running() { # unit: its status in /topology is running
  curl -s "$API/topology" | python3 -c "
import json, sys
d = {u['name']: u for u in json.load(sys.stdin)['detects']}
sys.exit(0 if d.get('$1', {}).get('status') == 'running' else 1)" 2>/dev/null
}
# alerts FILE PATTERN: how many alerts in FILE match the extended regex
alerts() { grep -cE "$2" "$1"; }
# letters UNIT: the unit's dead letters, as /dlq lists them, one JSON per line
letters() {
  curl -s "$API/dlq" | python3 -c "
import json, sys
for l in json.load(sys.stdin)['dead_letters']:
    if l.get('unit') == '$1':
        print(json.dumps(l))"
}
lettered() { [ "$(letters "$1" | wc -l)" -ge 1 ]; }
# consumer DURABLE: ack floor, messages delivered and not acked, messages not delivered
consumer() {
  "$NATS" -s "$URL" consumer info TPOISON "$1" --json 2>/dev/null | python3 -c "
import json, sys
c = json.load(sys.stdin)
print(c['ack_floor']['stream_seq'], c['num_ack_pending'], c['num_pending'])"
}
settled() { # durable: every message delivered is acked, and none waits
  local floor waiting pending
  read -r floor waiting pending < <(consumer "$1")
  [ "${waiting:-1}" = 0 ] && [ "${pending:-1}" = 0 ]
}
# msg_id SEQ: the Nats-Msg-Id of the message at SEQ in VEJAS_DLQ
msg_id() {
  "$NATS" -s "$URL" req "\$JS.API.STREAM.MSG.GET.VEJAS_DLQ" "{\"seq\":$1}" --raw 2>/dev/null | python3 -c "
import base64, json, sys
m = json.load(sys.stdin)['message']
for line in base64.b64decode(m.get('hdrs', '')).decode().split('\r\n'):
    if line.lower().startswith('nats-msg-id:'):
        print(line.split(':', 1)[1].strip())"
}
diag() {
  echo "    log:"; grep -E 'detect:(seq|big)' "$WORK/rt.log" | tail -12 | sed 's/^/      /'
}

start_nats
( timeout 400 "$NATS" -s "$URL" sub vxq.seq_alerts --raw > "$WORK/seq.txt" 2>/dev/null ) & SEQ_PID=$!
( timeout 400 "$NATS" -s "$URL" sub vxq.big --raw > "$WORK/big.txt" 2>/dev/null ) & BIG_PID=$!

# A first run makes the stream, the consumers and the sequence's first
# snapshot, then stops: the backlog waits on the bus.
start_rt
eventually 20 running detect:seq && eventually 20 running detect:big || { echo "the units never ran"; diag; exit 1; }
sleep 1
stop_rt
pub vxq.opened '{"event_type":"Opened","id":"a1"}'
pub vxq.closed '{"event_type":"Closed","id":"a1"}'
pub vxq.opened '{"event_type":"Opened","id":"a2","note":"POISON"}'
pub vxq.closed '{"event_type":"Closed","id":"a2"}'
pub vxq.orders '{"event_type":"Order","id":1,"total":150.0}'
pub vxq.orders '{"event_type":"Order","id":2,"total":200.0,"note":"POISON"}'
pub vxq.orders '{"event_type":"Order","id":3,"total":300.0}'
start_rt VEJAS_TEST_PANIC_FEED=POISON

echo "P1 sequence"
if eventually 40 lettered detect:seq; then
  letters detect:seq > "$WORK/seq_letters.txt"
  n=$(wc -l < "$WORK/seq_letters.txt")
  [ "$n" = 1 ] && ok "one dead letter" || bad "$n dead letters: $(cat "$WORK/seq_letters.txt")"
  POISON_SEQ=$(head -1 "$WORK/seq_letters.txt" | python3 -c "import json,sys; print(json.load(sys.stdin)['original_seq'])")
  if head -1 "$WORK/seq_letters.txt" | python3 -c "
import json, sys
l = json.load(sys.stdin)
assert l['attempts'] == 2, l
assert 'POISON' in l['payload'] and '\"a2\"' in l['payload'], l
assert 'panicked on it 2 times' in l['last_error'], l
assert l['original_subject'] == 'vxq.opened', l"; then
    ok "it holds a2's Opened, attempts 2, the panic, stream seq $POISON_SEQ"
  else
    bad "the letter: $(head -1 "$WORK/seq_letters.txt")"
  fi
  LETTER_SEQ=$(head -1 "$WORK/seq_letters.txt" | python3 -c "import json,sys; print(json.load(sys.stdin)['seq'])")
  id=$(msg_id "$LETTER_SEQ")
  case "$id" in
    detect_seq:*:TPOISON:"$POISON_SEQ") ok "its Nats-Msg-Id names the unit, the version and the message: $id" ;;
    *) bad "its Nats-Msg-Id: '$id'" ;;
  esac
else
  bad "no dead letter for detect:seq"; diag
  POISON_SEQ=0
fi
eventually 10 settled detect_seq || true
a1=$(alerts "$WORK/seq.txt" '"id": *"a1"'); a2=$(alerts "$WORK/seq.txt" '"id": *"a2"')
[ "$a1" = 1 ] && ok "a1 alerted once" || bad "a1 alerted $a1 times"
[ "$a2" = 0 ] && ok "a2, whose Opened is the letter, never alerted" || bad "a2 alerted $a2 times"
read -r floor waiting pending < <(consumer detect_seq)
if [ "$POISON_SEQ" -gt 0 ] && [ "${floor:-0}" -gt "$POISON_SEQ" ] && [ "$waiting" = 0 ] && [ "$pending" = 0 ]; then
  ok "the ack floor ($floor) passed the poison ($POISON_SEQ), and nothing waits"
else
  bad "consumer detect_seq: ack floor ${floor:-?}, waiting ${waiting:-?}, pending ${pending:-?} (poison $POISON_SEQ)"
fi
p=$(metric vejas_detect_panics_total 'unit="detect:seq"')
[ "$p" = 2 ] && ok "vejas_detect_panics_total=2" || bad "vejas_detect_panics_total=$p"
running detect:seq && ok "the unit runs" || bad "detect:seq is not running"

echo "P2 filter"
if eventually 40 lettered detect:big; then
  letters detect:big > "$WORK/big_letters.txt"
  n=$(wc -l < "$WORK/big_letters.txt")
  [ "$n" = 1 ] && ok "one dead letter" || bad "$n dead letters: $(cat "$WORK/big_letters.txt")"
  if head -1 "$WORK/big_letters.txt" | python3 -c "
import json, sys
l = json.load(sys.stdin)
assert l['attempts'] == 2, l
assert 'POISON' in l['payload'] and '\"id\":2' in l['payload'].replace(' ', ''), l"; then
    ok "it holds order 2, attempts 2"
  else
    bad "the letter: $(head -1 "$WORK/big_letters.txt")"
  fi
  BIG_POISON=$(head -1 "$WORK/big_letters.txt" | python3 -c "import json,sys; print(json.load(sys.stdin)['original_seq'])")
else
  bad "no dead letter for detect:big"; diag
  BIG_POISON=0
fi
eventually 10 settled detect_big || true
for id in 1 3; do
  n=$(alerts "$WORK/big.txt" "\"id\": *$id\b")
  [ "$n" = 1 ] && ok "order $id alerted once" || bad "order $id alerted $n times"
done
n=$(alerts "$WORK/big.txt" '"id": *2\b')
[ "$n" = 0 ] && ok "order 2 never alerted" || bad "order 2 alerted $n times"
read -r floor waiting pending < <(consumer detect_big)
if [ "$BIG_POISON" -gt 0 ] && [ "${floor:-0}" -gt "$BIG_POISON" ] && [ "$waiting" = 0 ] && [ "$pending" = 0 ]; then
  ok "the ack floor ($floor) passed the poison ($BIG_POISON), and nothing waits"
else
  bad "consumer detect_big: ack floor ${floor:-?}, waiting ${waiting:-?}, pending ${pending:-?} (poison $BIG_POISON)"
fi
p=$(metric vejas_detect_panics_total 'unit="detect:big"')
[ "$p" = 2 ] && ok "vejas_detect_panics_total=2" || bad "vejas_detect_panics_total=$p"

echo "P3 kill -9"
crash_rt
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt VEJAS_TEST_PANIC_FEED=POISON
eventually 20 running detect:seq && eventually 20 running detect:big || bad "the units do not run after the restart"
# twice the ack wait: a message the stateless unit had not acked is back by then
sleep 5
restored=$(metric vejas_restore_seq 'unit="detect:seq"')
[ "$POISON_SEQ" -gt 0 ] && [ "${restored:-0}" -gt "$POISON_SEQ" ] && ok "the sequence resumed at stream seq $restored, past the poison" \
  || bad "the sequence resumed at ${restored:-?} (poison $POISON_SEQ)"
for unit in seq big; do
  p=$(metric vejas_detect_panics_total "unit=\"detect:$unit\"")
  [ "$p" = 0 ] && ok "detect:$unit: no panic, the poison was not fed again" || bad "detect:$unit: vejas_detect_panics_total=$p after the restart"
  n=$(letters "detect:$unit" | wc -l)
  [ "$n" = 1 ] && ok "detect:$unit: still one dead letter" || bad "detect:$unit: $n dead letters after the restart"
done
if tail -n +"$((LOG_AT + 1))" "$WORK/rt.log" | matches -F 'test fault'; then
  bad "a test fault after the restart: $(tail -n +"$((LOG_AT + 1))" "$WORK/rt.log" | grep -F 'test fault' | head -2)"
fi
pub vxq.opened '{"event_type":"Opened","id":"a3"}'
pub vxq.closed '{"event_type":"Closed","id":"a3"}'
pub vxq.orders '{"event_type":"Order","id":4,"total":400.0}'
a3_once() { [ "$(alerts "$WORK/seq.txt" '"id": *"a3"')" -ge 1 ] && [ "$(alerts "$WORK/big.txt" '"id": *4\b')" -ge 1 ]; }
eventually 15 a3_once || true
sleep 1
a1=$(alerts "$WORK/seq.txt" '"id": *"a1"'); a3=$(alerts "$WORK/seq.txt" '"id": *"a3"')
o1=$(alerts "$WORK/big.txt" '"id": *1\b'); o3=$(alerts "$WORK/big.txt" '"id": *3\b'); o4=$(alerts "$WORK/big.txt" '"id": *4\b')
[ "$a3" = 1 ] && ok "a3, after the restart, alerted once" || bad "a3 alerted $a3 times"
[ "$o4" = 1 ] && ok "order 4, after the restart, alerted once" || bad "order 4 alerted $o4 times"
[ "$a1" = 1 ] && [ "$o1" = 1 ] && [ "$o3" = 1 ] && ok "a1, orders 1 and 3: still once each" \
  || bad "after the restart: a1 $a1, order 1 $o1, order 3 $o3"

echo "P4 restore"
# a run the sequence holds, in the snapshot of a clean stop
pub vxq.opened '{"event_type":"Opened","id":"a5"}'
eventually 10 settled detect_seq || bad "a5's Opened was not acked"
stop_rt
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt VEJAS_TEST_PANIC_RESTORE=detect:seq
dropped() { tail -n +"$((LOG_AT + 1))" "$WORK/rt.log" | matches -F 'detect:seq: its snapshot (stream seq'; }
if eventually 30 dropped; then
  ok "the snapshot is dropped: $(tail -n +"$((LOG_AT + 1))" "$WORK/rt.log" | grep -F 'detect:seq: its snapshot (stream seq' | head -1 | sed 's/^\[vejas\] //')"
else
  bad "the snapshot was not dropped"; diag
fi
n=$(tail -n +"$((LOG_AT + 1))" "$WORK/rt.log" | grep -cF 'detect:seq: panic restoring its snapshot')
[ "$n" = 2 ] && ok "after two panics restoring it" || bad "$n panics restoring it"
eventually 20 running detect:seq && ok "the unit runs" || bad "detect:seq is not running"
p=$(metric vejas_detect_panics_total 'unit="detect:seq"')
[ "$p" = 2 ] && ok "vejas_detect_panics_total=2" || bad "vejas_detect_panics_total=$p"
r=$(metric vejas_detect_losses_total 'unit="detect:seq",kind="streams_reset"')
[ "${r:-0}" -ge 1 ] && ok "streams_reset=$r" || bad "streams_reset=${r:-?}"
r=$(metric vejas_restores_total 'unit="detect:seq"')
[ "${r:-0}" = 0 ] && ok "no restore counted" || bad "vejas_restores_total=$r"
pub vxq.closed '{"event_type":"Closed","id":"a5"}'
pub vxq.opened '{"event_type":"Opened","id":"a6"}'
pub vxq.closed '{"event_type":"Closed","id":"a6"}'
a6() { [ "$(alerts "$WORK/seq.txt" '"id": *"a6"')" -ge 1 ]; }
if eventually 15 a6; then
  ok "a6 alerted: the unit runs on from its ack floor"
  a5=$(alerts "$WORK/seq.txt" '"id": *"a5"')
  [ "$a5" = 0 ] && ok "a5, whose Opened was in the dropped snapshot, did not alert" || bad "a5 alerted $a5 times"
else
  bad "a6 never alerted"; diag
fi

echo
[ "$fail" -eq 0 ] && echo "detect-poison: all passed" || { echo "detect-poison: FAILED"; tail -30 "$WORK/rt.log"; }
exit "$fail"
