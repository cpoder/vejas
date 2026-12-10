#!/bin/bash
# A message a flow panics on twice is a dead letter, and the flow goes on
# (ADR-0015, Amendment E). The panics are test faults: a runtime built with
# `--features test-faults`, which no release build and no image has, panics
# as a flow runs a payload that holds VEJAS_TEST_PANIC_RUN, once the run
# held its emits. The backlog of each case is published while the runtime is
# down, so that the flow reads it in one round, the poison among the others.
#
#   F1 one poison   orders 1 to 5, order 3 the poison: the flow panics on it
#                   twice, then it is one dead letter, with attempts 2, its
#                   stream sequence and a fixed Nats-Msg-Id. Orders 1 and 2,
#                   before it in its round, are out before it runs alone;
#                   1, 2, 4 and 5 are out once each, 3 never; the ack floor
#                   passes the poison, nothing waits, the flow runs, and
#                   vejas_flow_panics_total counts 2. Order 6, published
#                   after, is out once
#   F2 all poison   a flow that panics on each of its three messages writes
#                   a dead letter for each, with ids of their own, counts 6
#                   panics, and runs on: a fourth message, which it does not
#                   panic on, is out once
#   F3 a reload     the flow panics on a message once, then its file is
#                   touched and reloaded: the supervisor started again does
#                   not know the message, so it takes two more panics to
#                   make it a dead letter, three in all
#
# Throwaway nats(-js)+runtime on their own ports; teardown by captured PID.
#   VEJAS_BIN=core/target/debug/vejas-runtime e2e/flow-poison.sh
# after `cargo build --manifest-path core/Cargo.toml --features test-faults`.
# The server is the nats-server on PATH, else ~/.local/bin's.
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${VEJAS_BIN:-core/target/debug/vejas-runtime}"
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$BIN" ] || { echo "build first: cargo build --manifest-path core/Cargo.toml --features test-faults" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
if ! grep -q -a VEJAS_TEST_PANIC_RUN "$BIN"; then
  echo "$BIN has no test faults: cargo build --manifest-path core/Cargo.toml --features test-faults" >&2
  exit 1
fi
NATS_P=4338; HTTP_P=8738
ports_free "$NATS_P" "$HTTP_P" || exit 1
URL="nats://127.0.0.1:$NATS_P"
API="http://127.0.0.1:$HTTP_P"
WORK="$(mktemp -d)"
ROOT="$WORK/root"; mkdir -p "$ROOT/flows"
NATS_PID=""; RT_PID=""; SUB_PIDS=()
fail=0
ok()   { echo "  ✓ $1"; }
bad()  { echo "  ✗ $1"; fail=1; }
cleanup() {
  local pid
  for pid in ${SUB_PIDS[@]+"${SUB_PIDS[@]}"}; do kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  [ -n "$RT_PID" ] && { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; }
  [ -n "$NATS_PID" ] && { kill "$NATS_PID" 2>/dev/null; wait "$NATS_PID" 2>/dev/null; }
  rm -rf "$WORK"
}
trap cleanup EXIT

# flow NAME SUBJECT: a flow that sends on each message's id
flow() {
  printf 'source "vxg.%s"\nemit "vxg.%s_out", {id: event.id}\n' "$2" "$2" > "$ROOT/flows/$1.vjs"
}
flow relay orders
flow allbad all

"$NATSD" --version
"$NATSD" -js -sd "$WORK/js" -a 127.0.0.1 -p "$NATS_P" > /dev/null 2>&1 & NATS_PID=$!
sleep 0.5
# start_rt [NAME=VALUE...]: the runtime, with these settings. An ack waits
# 2 s, so that a message comes back soon after a panic.
start_rt() {
  env VEJAS_ROOT="$ROOT" NATS_URL="$URL" VEJAS_STREAM=TFLOWP VEJAS_SUBJECT_ROOT=vxg \
    VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS=2 "$@" \
    "$BIN" >> "$WORK/rt.log" 2>&1 &
  RT_PID=$!
  local deadline=$((SECONDS+30))
  until curl -sf -o /dev/null "$API/healthz"; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "the runtime never answered: $(tail -5 "$WORK/rt.log")"; exit 1; }
    sleep 0.05
  done
}
stop_rt() { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; RT_PID=""; }
pub() { "$NATS" -s "$URL" pub "$1" "$2" > /dev/null 2>&1; }
# listen SUBJECT FILE: what the flows send on SUBJECT, one message a line
listen() {
  ( timeout 600 "$NATS" -s "$URL" sub "$1" --raw > "$2" 2>/dev/null ) & SUB_PIDS+=($!)
}
metric() { # name labels -> value, empty when the series is not there
  curl -s "$API/metrics" | grep -F "$1{$2} " | awk '{print $2}'
}
panics_of() { metric vejas_flow_panics_total "unit=\"$1\""; }
eventually() { # seconds command...: true once the command is, false after the seconds
  local deadline=$((SECONDS+$1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
# field UNIT KEY: the flow's KEY in /topology
field() {
  curl -s "$API/topology" | python3 -c "
import json, sys
f = {u['name']: u for u in json.load(sys.stdin)['flows']}
print(f.get(sys.argv[1], {}).get(sys.argv[2]))" "$1" "$2" 2>/dev/null
}
running() { [ "$(field "$1" status)" = running ]; }
# letters UNIT: the unit's dead letters, as /dlq lists them, one JSON per line
letters() {
  curl -s "$API/dlq" | python3 -c "
import json, sys
for l in json.load(sys.stdin)['dead_letters']:
    if l.get('unit') == sys.argv[1]:
        print(json.dumps(l))" "$1"
}
letter_count() { letters "$1" | wc -l; }
has_letters() { [ "$(letter_count "$1")" -ge "$2" ]; }
panics_are() { [ "$(panics_of "$1")" = "$2" ]; }
# msg_id SEQ: the Nats-Msg-Id of the message at SEQ in VEJAS_DLQ
msg_id() {
  "$NATS" -s "$URL" req "\$JS.API.STREAM.MSG.GET.VEJAS_DLQ" "{\"seq\":$1}" --raw 2>/dev/null | python3 -c "
import base64, json, sys
m = json.load(sys.stdin)['message']
for line in base64.b64decode(m.get('hdrs', '')).decode().split('\r\n'):
    if line.lower().startswith('nats-msg-id:'):
        print(line.split(':', 1)[1].strip())"
}
# consumer DURABLE: its ack floor, messages delivered and not acked, messages not delivered
consumer() {
  "$NATS" -s "$URL" consumer info TFLOWP "$1" --json 2>/dev/null | python3 -c "
import json, sys
c = json.load(sys.stdin)
print(c['ack_floor']['stream_seq'], c['num_ack_pending'], c['num_pending'])"
}
settled() { # durable: every message it delivered is acked, and none waits
  local floor waiting pending
  read -r floor waiting pending < <(consumer "$1")
  [ "${waiting:-1}" = 0 ] && [ "${pending:-1}" = 0 ]
}
# sent FILE ID: how many times the flow sent order ID
sent() { grep -cE "\"id\": *$2([^0-9]|$)" "$1"; }
# last_seq SUBJECT: the stream sequence of the last message on SUBJECT
last_seq() {
  "$NATS" -s "$URL" req "\$JS.API.STREAM.MSG.GET.TFLOWP" "{\"last_by_subj\":\"$1\"}" --raw 2>/dev/null \
    | python3 -c "import json, sys; print(json.load(sys.stdin)['message']['seq'])"
}
diag() { echo "    log:"; grep -F "$1" "$WORK/rt.log" | tail -12 | sed 's/^/      /'; }
# said UNIT TEXT: how many of the unit's log lines hold TEXT
said() { grep -F "[vejas] $1: " "$WORK/rt.log" | grep -cF "$2"; }

# A first run makes the stream and the durables, then stops: the backlog
# waits on the bus.
start_rt
eventually 20 running flow:relay && eventually 20 running flow:allbad || { echo "the flows never ran"; diag flow:; exit 1; }
stop_rt
listen vxg.orders_out "$WORK/orders.txt"
listen vxg.all_out "$WORK/all.txt"
sleep 0.3
pub vxg.orders '{"id":1}'
pub vxg.orders '{"id":2}'
pub vxg.orders '{"id":3,"note":"POISON"}'
POISON_SEQ=$(last_seq vxg.orders)
pub vxg.orders '{"id":4}'
pub vxg.orders '{"id":5}'
for id in 1 2 3; do pub vxg.all "{\"id\":$id,\"note\":\"POISON\"}"; done
start_rt VEJAS_TEST_PANIC_RUN=POISON

echo "F1 one poison among five (stream seq $POISON_SEQ)"
if eventually 30 panics_are flow:relay 2; then
  n1=$(sent "$WORK/orders.txt" 1); n2=$(sent "$WORK/orders.txt" 2); nl=$(letter_count flow:relay)
  if [ "$n1" = 1 ] && [ "$n2" = 1 ] && [ "$nl" = 0 ]; then
    ok "at the second panic, orders 1 and 2, before the poison in its round, are out, and no letter yet"
  else
    bad "at the second panic: order 1 out $n1 times, order 2 $n2 times, $nl letters"
  fi
  # the ack floor stops below the poison until its letter, two seconds of
  # restart away at least
  floor_below() { read -r floor _ < <(consumer flow_relay); [ "${floor:-0}" = $((POISON_SEQ - 1)) ]; }
  eventually 1 floor_below && ok "and acked: the ack floor is $((POISON_SEQ - 1)), just below the poison" \
    || bad "at the second panic, the ack floor is ${floor:-?}, not $((POISON_SEQ - 1))"
else
  bad "vejas_flow_panics_total of flow:relay never read 2: '$(panics_of flow:relay)'"; diag flow:relay
fi
if eventually 30 has_letters flow:relay 1; then
  letters flow:relay > "$WORK/relay_letters.txt"
  n=$(wc -l < "$WORK/relay_letters.txt")
  [ "$n" = 1 ] && ok "one dead letter" || bad "$n dead letters: $(cat "$WORK/relay_letters.txt")"
  if head -1 "$WORK/relay_letters.txt" | python3 -c "
import json, sys
l = json.load(sys.stdin)
assert l['attempts'] == 2, l
assert 'POISON' in l['payload'] and '\"id\":3' in l['payload'].replace(' ', ''), l
assert 'panicked on it 2 times' in l['last_error'], l
assert l['original_subject'] == 'vxg.orders', l
assert l['original_seq'] == int(sys.argv[1]), l" "$POISON_SEQ"; then
    ok "it holds order 3, attempts 2, the panic, stream seq $POISON_SEQ"
  else
    bad "the letter: $(head -1 "$WORK/relay_letters.txt")"
  fi
  LETTER_SEQ=$(head -1 "$WORK/relay_letters.txt" | python3 -c "import json,sys; print(json.load(sys.stdin)['seq'])")
  id=$(msg_id "$LETTER_SEQ")
  case "$id" in
    flow_relay:*:TFLOWP:"$POISON_SEQ") ok "its Nats-Msg-Id names the flow, the version and the message: $id" ;;
    *) bad "its Nats-Msg-Id: '$id'" ;;
  esac
else
  bad "no dead letter for flow:relay"; diag flow:relay
fi
eventually 10 settled flow_relay || true
counts="$(for id in 1 2 3 4 5; do printf '%s:%s ' "$id" "$(sent "$WORK/orders.txt" "$id")"; done)"
[ "$counts" = "1:1 2:1 3:0 4:1 5:1 " ] && ok "orders 1, 2, 4 and 5 are out once each, order 3 never" || bad "orders out: $counts"
read -r floor waiting pending < <(consumer flow_relay)
if [ "${floor:-0}" -gt "$POISON_SEQ" ] && [ "$waiting" = 0 ] && [ "$pending" = 0 ]; then
  ok "the ack floor ($floor) passed the poison, and nothing waits"
else
  bad "the consumer of flow:relay: ack floor ${floor:-?}, waiting ${waiting:-?}, pending ${pending:-?}"
fi
p=$(panics_of flow:relay)
[ "$p" = 2 ] && ok "vejas_flow_panics_total=2" || bad "vejas_flow_panics_total=$p"
running flow:relay && ok "the flow runs" || bad "flow:relay is not running: $(field flow:relay status)"
field flow:relay last_error | matches -F 'panicked on it 2 times' && ok "its last_error says why" \
  || bad "its last_error: $(field flow:relay last_error)"
once=$(said flow:relay "panic on the message at stream seq $POISON_SEQ: "); twice=$(said flow:relay "panic on the message at stream seq $POISON_SEQ, again: ")
[ "$once" = 1 ] && [ "$twice" = 1 ] && ok "the log says it runs once more, alone, then that it is a dead letter" \
  || bad "the log: $once first panics, $twice second ones"
pub vxg.orders '{"id":6}'
o6() { [ "$(sent "$WORK/orders.txt" 6)" = 1 ]; }
eventually 10 o6 && ok "order 6, published after, is out once" || bad "order 6 is out $(sent "$WORK/orders.txt" 6) times"

echo "F2 a flow that panics on every message"
if eventually 120 has_letters flow:allbad 3; then
  letters flow:allbad > "$WORK/all_letters.txt"
  n=$(wc -l < "$WORK/all_letters.txt")
  [ "$n" = 3 ] && ok "three dead letters" || bad "$n dead letters"
  if python3 -c "
import json, sys
ls = [json.loads(line) for line in open(sys.argv[1])]
assert all(l['attempts'] == 2 for l in ls), ls
ids = sorted(json.loads(l['payload'])['id'] for l in ls)
assert ids == [1, 2, 3], ids
assert len({l['original_seq'] for l in ls}) == 3, ls" "$WORK/all_letters.txt"; then
    ok "one for each message, attempts 2"
  else
    bad "the letters: $(cat "$WORK/all_letters.txt")"
  fi
  # each letter's Nats-Msg-Id names the flow and its own message
  ids_ok=1; ids_of=""
  while read -r s o; do
    id=$(msg_id "$s"); ids_of+="$id "
    case "$id" in flow_allbad:*:TFLOWP:"$o") ;; *) ids_ok=0 ;; esac
  done < <(python3 -c "
import json, sys
for line in open(sys.argv[1]):
    l = json.loads(line)
    print(l['seq'], l['original_seq'])" "$WORK/all_letters.txt")
  [ "$ids_ok" = 1 ] && ok "each with the id of its own message: $ids_of" || bad "their ids: $ids_of"
else
  bad "flow:allbad has $(letter_count flow:allbad) dead letters after 120 s"; diag flow:allbad
fi
p=$(panics_of flow:allbad)
[ "$p" = 6 ] && ok "vejas_flow_panics_total=6" || bad "vejas_flow_panics_total=$p"
eventually 10 settled flow_allbad && ok "nothing waits" || bad "the consumer of flow:allbad: $(consumer flow_allbad)"
n=$(wc -l < "$WORK/all.txt")
[ "$n" = 0 ] && ok "none of them sent anything" || bad "$n messages sent"
eventually 20 running flow:allbad && ok "the flow runs" || bad "flow:allbad is not running: $(field flow:allbad status)"
pub vxg.all '{"id":4}'
a4() { [ "$(sent "$WORK/all.txt" 4)" = 1 ]; }
eventually 10 a4 && ok "a fourth message, which it runs without a panic, is out once" || bad "the fourth message is out $(sent "$WORK/all.txt" 4) times"

echo "F3 a reload forgets the message"
stop_rt
flow again again
listen vxg.again_out "$WORK/again.txt"
pub vxg.again '{"id":1,"note":"POISON"}'
AGAIN_SEQ=$(last_seq vxg.again)
# a new durable, whose acks wait 6 s: time to reload between two deliveries
start_rt VEJAS_TEST_PANIC_RUN=POISON VEJAS_ACK_WAIT_SECS=6
if eventually 30 panics_are flow:again 1; then
  touch "$ROOT/flows/again.vjs"
  r=$(curl -s --max-time 5 -X POST "$API/reload")
  echo "$r" | matches -F '"started":1' && ok "the flow panicked on its message once, and was reloaded: $r" || bad "the reload: $r"
else
  bad "flow:again never panicked: '$(panics_of flow:again)'"; diag flow:again
fi
if eventually 60 has_letters flow:again 1; then
  p=$(panics_of flow:again)
  [ "$p" = 3 ] && ok "three panics before its dead letter: the supervisor started again gave it two tries of its own" \
    || bad "vejas_flow_panics_total=$p"
  n=$(letter_count flow:again)
  [ "$n" = 1 ] && ok "one dead letter" || bad "$n dead letters"
  once=$(said flow:again "panic on the message at stream seq $AGAIN_SEQ: ")
  [ "$once" = 2 ] && ok "the log says twice that it runs once more, alone" || bad "the log says it $once times"
else
  bad "no dead letter for flow:again"; diag flow:again
fi
n=$(wc -l < "$WORK/again.txt")
[ "$n" = 0 ] && ok "it sent nothing" || bad "$n messages sent"

echo
[ "$fail" -eq 0 ] && echo "flow-poison: all passed" || { echo "flow-poison: FAILED"; tail -30 "$WORK/rt.log"; }
exit "$fail"
