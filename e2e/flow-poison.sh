#!/bin/bash
# A message a flow panics on twice is a dead letter, and the flow goes on
# (ADR-0015, Amendment E). The panics are test faults: a runtime built with
# `--features test-faults`, which no release build and no image has, panics
# as a flow runs a payload that holds VEJAS_TEST_PANIC_RUN, once the run
# held its emits, or as the bus confirms the emits of a round that ran one
# that holds VEJAS_TEST_PANIC_CONFIRM. The backlog of each case is published
# while the runtime is down, so that the flow reads it in one round, the
# poison among the others.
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
#   F4 two poisons  two poisons and an order behind them, acks waiting 10 s:
#                   each poison is counted on its own, and the message a
#                   panic is put on comes back at once, a second after it:
#                   the first poison is a dead letter within 8 s, the second
#                   once it comes back after its ack wait; the order is out
#                   once
#   F5 in a row     four poisons: three dead letters, then the flow holds
#                   the fourth (status held, its last_error,
#                   vejas_breaker_trips_total, vejas_flow_held, and `held` on
#                   vxg.flow.events). Two orders published then wait behind
#                   it. A reload resumes it (`stopped`): the fourth poison is
#                   a dead letter and the orders are out once each. Four more
#                   poisons, held again, and an order: a release makes the
#                   fourth a dead letter (`released`), and the order is out.
#                   (An order published with the poisons can come back
#                   before one of them, its run passing between two letters,
#                   and the count starts again: no hold then.)
#   F6 refused      the dead letter queue refuses letters: the poison is
#                   kept in hand, its letter tried again after 1, 2, 4, 8 s
#                   and so on, said once, and
#                   its failed run is counted and recorded once; the order
#                   behind it is out meanwhile, and once the queue takes
#                   letters, the poison is one
#   F7 remade       the bus stream is deleted after a poison's letter, and
#                   made again: the message that takes the poison's stream
#                   sequence in the new stream runs, as do the others, and
#                   no letter is written for it
#   F8 unseen       the runtime stands still for 2 s, as a flow that calls a
#                   system does through a long run, with no pull of its
#                   waiting; meanwhile the stream and the flow's durable are
#                   deleted and made again. The same attempt reads the new
#                   stream: orders 11 to 17, at the stream sequences of
#                   orders 1 to 5, which it settled before, and two more, run
#                   and are out once each
#   F9 no message   a round panics as its emits are confirmed, with no
#                   message in hand (VEJAS_TEST_PANIC_CONFIRM): no dead
#                   letter, and the flow starts again on its backoff, 1, 2,
#                   then 4 s. After the third panic, the message is back on
#                   the bus within a second, for another reader, before the
#                   4 s are over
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
  # a runtime F8 stopped (SIGSTOP) takes no SIGTERM before it goes on
  [ -n "$RT_PID" ] && { kill -CONT "$RT_PID" 2>/dev/null; kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; }
  [ -n "$NATS_PID" ] && { kill "$NATS_PID" 2>/dev/null; wait "$NATS_PID" 2>/dev/null; }
  rm -rf "$WORK"
}
trap cleanup EXIT

# flow NAME SUBJECT: a flow that sends on each message's id, and that ran
# before
flow() {
  printf 'source "vxg.%s"\nemit "vxg.%s_out", {id: event.id}\n' "$2" "$2" > "$ROOT/flows/$1.vjs"
  ran_before "$1" "$2"
}
# The durable that the flow NAME of vxg.SUBJECT left when it ran before: it
# reads what was published since, where a flow that is new on the bus reads
# what comes from its start on. Before the stream is there, nothing to make.
ran_before() {
  "$NATS" -s "$URL" stream info TFLOWP > /dev/null 2>&1 || return 0
  "$NATS" -s "$URL" consumer info TFLOWP "flow_$1" > /dev/null 2>&1 && return 0
  "$NATS" -s "$URL" consumer add TFLOWP "flow_$1" --filter "vxg.$2" --pull --deliver all --ack explicit --defaults > /dev/null \
    || bad "no durable flow_$1"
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
stop_rt() { kill -CONT "$RT_PID" 2>/dev/null; kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; RT_PID=""; }
pub() { "$NATS" -s "$URL" pub "$1" "$2" > /dev/null 2>&1; }
# hold_rt: the runtime stands still, past the expiry of its last pull, so that
# what is published now takes the stream's next numbers, no emit between them
hold_rt() { kill -STOP "$RT_PID"; sleep 2; }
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
# msg_id SEQ: the Nats-Msg-Id of the message at SEQ in TFLOWP_DLQ
msg_id() {
  "$NATS" -s "$URL" req "\$JS.API.STREAM.MSG.GET.TFLOWP_DLQ" "{\"seq\":$1}" --raw 2>/dev/null | python3 -c "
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
    flow_relay:*:TFLOWP:"$POISON_SEQ":*) ok "its Nats-Msg-Id names the flow, the version and the message: $id" ;;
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
own=$(grep -c "^\[vejas\] thread 'flow:relay' panicked at src/faults.rs:[0-9:]*: test fault: " "$WORK/rt.log")
[ "$own" = 2 ] && ok "each of its panics is one line of the log" \
  || bad "$own lines for its two panics: $(grep -A1 panicked "$WORK/rt.log" | head -4)"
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
    case "$id" in flow_allbad:*:TFLOWP:"$o":*) ;; *) ids_ok=0 ;; esac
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
# the message comes back a second after its first panic, as the flow
# starts again: the reload comes within that second
start_rt VEJAS_TEST_PANIC_RUN=POISON
first_panic() { local deadline=$((SECONDS+30)); until panics_are flow:again 1; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.05; done; }
if first_panic; then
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

# letter_ids UNIT: the ids of the unit's dead letters' payloads, sorted
letter_ids() {
  letters "$1" | python3 -c "
import json, sys
print(' '.join(str(i) for i in sorted(json.loads(json.loads(l)['payload'])['id'] for l in sys.stdin)))"
}
trips_of() { metric vejas_breaker_trips_total "unit=\"$1\""; }
held() { [ "$(field "$1" status)" = held ]; }
# reload UNIT_FILE: touch the file and reload, the answer
reload() { touch "$ROOT/flows/$1"; curl -s --max-time 5 -X POST "$API/reload"; }
# transitions UNIT: the unit's hold transitions on vxg.flow.events, in order
transitions() {
  python3 -c "
import json, sys
out = []
for line in open(sys.argv[1]):
    try:
        e = json.loads(line)
    except ValueError:
        continue
    if isinstance(e, dict) and e.get('unit') == sys.argv[2] and e.get('transition') in ('held', 'resumed', 'failed', 'released', 'stopped'):
        out.append(e['transition'])
print(' '.join(out))" "$WORK/flowev.txt" "$1" 2>/dev/null
}
# event_of UNIT TRANSITION: the unit's last such event, as JSON
event_of() {
  python3 -c "
import json, sys
last = '{}'
for line in open(sys.argv[1]):
    try:
        e = json.loads(line)
    except ValueError:
        continue
    if isinstance(e, dict) and e.get('unit') == sys.argv[2] and e.get('transition') == sys.argv[3]:
        last = json.dumps(e)
print(last)" "$WORK/flowev.txt" "$1" "$2" 2>/dev/null
}
# held_gauge UNIT: vejas_flow_held of a unit held with no service
held_gauge() { metric vejas_flow_held "unit=\"$1\",service=\"\""; }
gauge_is() { [ "$(held_gauge "$1")" = "$2" ]; }

echo "F4 two poisons, acks waiting 10 s"
stop_rt
flow pair pair
listen vxg.pair_out "$WORK/pair.txt"
pub vxg.pair '{"id":1,"note":"POISON"}'
pub vxg.pair '{"id":2,"note":"POISON"}'
pub vxg.pair '{"id":3}'
start_rt VEJAS_TEST_PANIC_RUN=POISON VEJAS_ACK_WAIT_SECS=10
t0=$SECONDS
first_letter() { [ "$(letter_ids flow:pair)" = 1 ] || [ "$(letter_ids flow:pair)" = "1 2" ]; }
if eventually 8 first_letter; then
  ok "the first poison is a dead letter $((SECONDS - t0)) s after the start: it came back a second after each panic"
else
  bad "the first poison is no dead letter 8 s after the start: letters '$(letter_ids flow:pair)'"; diag flow:pair
fi
both() { [ "$(letter_ids flow:pair)" = "1 2" ]; }
if eventually 30 both; then
  ok "the second is one $((SECONDS - t0)) s after the start, after its ack wait: each counted on its own"
else
  bad "letters after 30 s: '$(letter_ids flow:pair)'"; diag flow:pair
fi
o3() { [ "$(sent "$WORK/pair.txt" 3)" = 1 ]; }
eventually 30 o3 && ok "the order behind them is out once" || bad "the order is out $(sent "$WORK/pair.txt" 3) times"
p=$(panics_of flow:pair)
[ "$p" = 4 ] && ok "vejas_flow_panics_total=4" || bad "vejas_flow_panics_total=$p"

echo "F5 four poisons in a row: the flow holds the fourth"
stop_rt
flow burst burst
listen vxg.burst_out "$WORK/burst.txt"
listen vxg.flow.events "$WORK/flowev.txt"
for id in 1 2 3 4; do pub vxg.burst "{\"id\":$id,\"note\":\"POISON\"}"; done
B4_SEQ=$(last_seq vxg.burst)
start_rt VEJAS_TEST_PANIC_RUN=POISON
if eventually 60 held flow:burst; then
  ids=$(letter_ids flow:burst)
  [ "$ids" = "1 2 3" ] && ok "three dead letters, then the flow holds" || bad "the letters as it holds: '$ids'"
  e=$(field flow:burst last_error)
  echo "$e" | matches -F 'the last 3 messages the flow took in failed in a row' && ok "its last_error says why: ${e:0:150}..." \
    || bad "its last_error: $e"
  hold_seq=$(curl -s "$API/topology" | python3 -c "
import json, sys
f = {u['name']: u for u in json.load(sys.stdin)['flows']}
print((f['flow:burst'].get('hold') or {}).get('stream_seq'))")
  [ "$hold_seq" = "$B4_SEQ" ] && ok "it holds the fourth poison, stream seq $B4_SEQ" || bad "it holds stream seq $hold_seq, not $B4_SEQ"
  t=$(trips_of flow:burst)
  [ "$t" = 1 ] && ok "vejas_breaker_trips_total=1" || bad "vejas_breaker_trips_total=$t"
  said_held() { [ "$(transitions flow:burst)" = held ]; }
  if eventually 5 said_held; then
    event_of flow:burst held | python3 -c "
import json, sys
e = json.load(sys.stdin)
assert e['service'] is None and e['in_a_row'] == 3 and e['stream_seq'] == int(sys.argv[1]), e" "$B4_SEQ" \
      && ok "on vxg.flow.events: held, at stream seq $B4_SEQ, after 3 in a row, no service" \
      || bad "the held event: $(event_of flow:burst held)"
  else
    bad "vxg.flow.events for flow:burst: '$(transitions flow:burst)'"
  fi
  eventually 5 gauge_is flow:burst 1 && ok "vejas_flow_held=1" || bad "vejas_flow_held='$(held_gauge flow:burst)'"
  pub vxg.burst '{"id":5}'
  pub vxg.burst '{"id":6}'
  sleep 3
  n5=$(sent "$WORK/burst.txt" 5); n6=$(sent "$WORK/burst.txt" 6); nl=$(letter_count flow:burst)
  [ "$n5$n6" = 00 ] && [ "$nl" = 3 ] && ok "3 s later, still held: the orders behind it wait, and no letter more" \
    || bad "3 s later: order 5 out $n5 times, order 6 $n6 times, $nl letters"
  read -r _ waiting _ < <(consumer flow_burst)
  [ "${waiting:-0}" -ge 1 ] && ok "the held message is not acked" || bad "the consumer of flow:burst: $(consumer flow_burst)"
else
  bad "flow:burst never held: status $(field flow:burst status), letters '$(letter_ids flow:burst)'"; diag flow:burst
fi
r=$(reload burst.vjs)
echo "$r" | matches -F '"started":1' && ok "reloaded: $r" || bad "the reload: $r"
said_stopped() { [ "$(transitions flow:burst)" = "held stopped" ]; }
eventually 10 said_stopped && ok "the hold's end on vxg.flow.events: stopped" \
  || bad "vxg.flow.events for flow:burst: '$(transitions flow:burst)'"
eventually 5 gauge_is flow:burst 0 && ok "vejas_flow_held=0" || bad "vejas_flow_held='$(held_gauge flow:burst)'"
four() { [ "$(letter_ids flow:burst)" = "1 2 3 4" ]; }
if eventually 30 four; then
  ok "the supervisor started again gave the fourth two tries of its own: a dead letter"
else
  bad "letters after the reload: '$(letter_ids flow:burst)'"; diag flow:burst
fi
o56() { [ "$(sent "$WORK/burst.txt" 5)$(sent "$WORK/burst.txt" 6)" = 11 ]; }
eventually 20 o56 && ok "orders 5 and 6 are out once each: nothing lost" \
  || bad "order 5 out $(sent "$WORK/burst.txt" 5) times, order 6 $(sent "$WORK/burst.txt" 6)"
eventually 10 running flow:burst && ok "the flow runs" || bad "flow:burst is $(field flow:burst status)"
# The fourth's letter can come after orders 5 and 6 passed, and start a new
# row: an order that passes after it starts the count again.
pub vxg.burst '{"id":50}'
o50() { [ "$(sent "$WORK/burst.txt" 50)" = 1 ]; }
eventually 20 o50 || bad "order 50 is out $(sent "$WORK/burst.txt" 50) times"
for id in 7 8 9 10; do pub vxg.burst "{\"id\":$id,\"note\":\"POISON\"}"; done
if eventually 60 held flow:burst; then
  ids=$(letter_ids flow:burst)
  [ "$ids" = "1 2 3 4 7 8 9" ] && ok "three more, and it holds the next again" || bad "the letters as it holds: '$ids'"
  pub vxg.burst '{"id":11}'
  r=$(curl -s --max-time 70 -X POST -H 'Content-Type: application/json' -d '{"flow":"flow:burst"}' "$API/hold/release")
  echo "$r" | matches -F '"ok":true' && ok "released: ${r:0:120}..." || bad "the release: $r"
  released() { [ "$(letter_ids flow:burst)" = "1 2 3 4 7 8 9 10" ]; }
  eventually 20 released && ok "the message released is a dead letter" || bad "letters after the release: '$(letter_ids flow:burst)'"
  o11() { [ "$(sent "$WORK/burst.txt" 11)" = 1 ]; }
  eventually 20 o11 && ok "the order behind it is out once" || bad "order 11 is out $(sent "$WORK/burst.txt" 11) times"
  eventually 10 running flow:burst && ok "the flow runs" || bad "flow:burst is $(field flow:burst status)"
  t=$(trips_of flow:burst)
  [ "$t" = 2 ] && ok "vejas_breaker_trips_total=2" || bad "vejas_breaker_trips_total=$t"
  said_released() { [ "$(transitions flow:burst)" = "held stopped held released" ]; }
  eventually 10 said_released && ok "on vxg.flow.events: held, then released" \
    || bad "vxg.flow.events for flow:burst: '$(transitions flow:burst)'"
  eventually 5 gauge_is flow:burst 0 && ok "vejas_flow_held=0" || bad "vejas_flow_held='$(held_gauge flow:burst)'"
else
  bad "flow:burst did not hold again: status $(field flow:burst status), letters '$(letter_ids flow:burst)'"; diag flow:burst
fi

echo "F6 a dead letter the queue refuses"
stop_rt
flow refuse refuse
listen vxg.refuse_out "$WORK/refuse.txt"
pub vxg.refuse '{"id":1,"note":"POISON"}'
pub vxg.refuse '{"id":2}'
touch "$WORK/refuse"
start_rt VEJAS_TEST_PANIC_RUN=POISON VEJAS_TEST_DLQ_REFUSED="$WORK/refuse"
tries() { said flow:refuse "refuses its letter"; }
refused_once() { [ "$(tries)" -ge 1 ]; }
if eventually 30 refused_once; then
  sleep 14
  n=$(tries)
  [ "$n" = 1 ] && ok "in 14 s after the first refusal, said once" || bad "in 14 s, said $n times"
  curl -s "$API/topology" | matches -E 'tried again in (8|16) s, 1 wait' \
    && ok "its last_error says when it is tried next: 1, 2, 4, 8 s apart" || bad "last_error: $(curl -s "$API/topology")"
  errors=$(metric vejas_events_processed_total 'unit="flow:refuse",result="error"')
  [ "$errors" = 1 ] && ok "its failed run is counted once" || bad "vejas_events_processed_total error=$errors"
  recorded=$(curl -s "$API/events?flow=flow:refuse" | python3 -c "
import json, sys
d = json.load(sys.stdin)
events = d if isinstance(d, list) else d.get('events', [])
print(sum(1 for e in events if 'its dead letter failed' in (e.get('error') or '')))")
  [ "$recorded" = 1 ] && ok "and recorded once" || bad "recorded $recorded times"
  o2() { [ "$(sent "$WORK/refuse.txt" 2)" = 1 ]; }
  eventually 5 o2 && ok "the order behind it is out meanwhile" || bad "order 2 is out $(sent "$WORK/refuse.txt" 2) times"
  rm -f "$WORK/refuse"
  if eventually 40 has_letters flow:refuse 1; then
    ok "once the queue takes letters, the poison is a dead letter"
    errors=$(metric vejas_events_processed_total 'unit="flow:refuse",result="error"')
    [ "$errors" = 1 ] && ok "its run still counted failed once" || bad "vejas_events_processed_total error=$errors"
  else
    bad "no dead letter for flow:refuse once the queue takes them"; diag flow:refuse
  fi
else
  bad "the letter of flow:refuse was never refused"; diag flow:refuse
fi

echo "F7 the bus stream made again"
stop_rt
# the runtime stands still while the messages are published: the n-th published
# after the stream is made again is at seq n
printf 'source "vxg.remade"\nemit "vxg.remade_out", {id: event.id}\n' > "$ROOT/flows/remade.vjs"
ran_before remade remade
listen vxg.remade_out "$WORK/remade.txt"
pub vxg.remade '{"id":1,"note":"POISON"}'
X_SEQ=$(last_seq vxg.remade)
start_rt VEJAS_TEST_PANIC_RUN=POISON
if eventually 30 has_letters flow:remade 1; then
  ok "the poison at stream seq $X_SEQ is a dead letter"
  "$NATS" -s "$URL" stream rm TFLOWP -f > /dev/null 2>&1
  made_again() { "$NATS" -s "$URL" consumer info TFLOWP flow_remade > /dev/null 2>&1; }
  if eventually 60 made_again; then
    ok "the stream TFLOWP was deleted, and the flow made it again, and its durable"
    hold_rt
    for i in $(seq 1 "$X_SEQ"); do pub vxg.remade "{\"id\":$((100 + i))}"; done
    at=$(last_seq vxg.remade)
    kill -CONT "$RT_PID"
    [ "$at" = "$X_SEQ" ] && ok "message $((100 + X_SEQ)) took stream seq $X_SEQ, the poison's" || bad "the last message is at stream seq $at"
    all_out() {
      local i
      for i in $(seq 1 "$X_SEQ"); do [ "$(sent "$WORK/remade.txt" $((100 + i)))" = 1 ] || return 1; done
    }
    if eventually 30 all_out; then
      ok "all $X_SEQ messages of the stream made again are out once, the one at stream seq $X_SEQ too"
    else
      bad "message $((100 + X_SEQ)) is out $(sent "$WORK/remade.txt" $((100 + X_SEQ))) times; the first $(sent "$WORK/remade.txt" 101)"; diag flow:remade
    fi
    n=$(letter_count flow:remade)
    [ "$n" = 1 ] && ok "still one dead letter" || bad "$n dead letters: $(letters flow:remade | tail -1 | cut -c1-200)"
  else
    bad "the stream or the durable of flow:remade was not made again"; diag flow:remade
  fi
else
  bad "no dead letter for flow:remade"; diag flow:remade
fi

echo "F8 a run outlasting the bus stream made again"
stop_rt
# This flow alone, on a stream made anew: the n-th message published after
# the stream starts, the runtime standing still, is at stream seq n.
mkdir -p "$WORK/parked"
mv "$ROOT"/flows/*.vjs "$WORK/parked/"
"$NATS" -s "$URL" stream rm TFLOWP -f > /dev/null 2>&1
printf 'source "vxg.unseen"\nemit "vxg.unseen_out", {id: event.id}\n' > "$ROOT/flows/unseen.vjs"
ran_before unseen unseen
listen vxg.unseen_out "$WORK/unseen.txt"
start_rt
eventually 20 running flow:unseen || bad "flow:unseen is $(field flow:unseen status)"
hold_rt
for id in 1 2 3 4 5; do pub vxg.unseen "{\"id\":$id}"; done
kill -CONT "$RT_PID"
out_once() { local id; for id in "$@"; do [ "$(sent "$WORK/unseen.txt" "$id")" = 1 ] || return 1; done; }
unseen_out() { grep -oE '"id": *[0-9]+' "$WORK/unseen.txt" | grep -oE '[0-9]+' | tr '\n' ' '; }
if eventually 20 out_once 1 2 3 4 5; then
  old=$(last_seq vxg.unseen)
  ok "orders 1 to 5 are out once, the last at stream seq $old"
  # what makes them again, as another instance that starts does
  "$NATS" -s "$URL" stream info TFLOWP --json 2>/dev/null \
    | python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin)["config"]))' > "$WORK/stream.json"
  "$NATS" -s "$URL" consumer info TFLOWP flow_unseen --json 2>/dev/null \
    | python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin)["config"]))' > "$WORK/durable.json"
  before=$(field flow:unseen restarts)
  # The runtime stands still, past the expiry of its last pull: the server
  # has no pull of it to answer as the consumer goes.
  kill -STOP "$RT_PID"
  sleep 2
  if "$NATS" -s "$URL" stream rm TFLOWP -f > /dev/null 2>&1 \
    && "$NATS" -s "$URL" stream add TFLOWP --config "$WORK/stream.json" > /dev/null 2>&1 \
    && "$NATS" -s "$URL" consumer add TFLOWP --config "$WORK/durable.json" > /dev/null 2>&1; then
    ok "the stream and the flow's durable were deleted and made again while the runtime stood still"
  else
    bad "the stream or the durable was not made again"
  fi
  kill -CONT "$RT_PID"
  sleep 3
  hold_rt
  for id in 11 12 13 14 15 16 17; do pub vxg.unseen "{\"id\":$id}"; done
  at=$(last_seq vxg.unseen)
  kill -CONT "$RT_PID"
  [ "$at" = 7 ] && [ "$old" -le 7 ] && ok "orders 11 to 17 took stream seq 1 to 7, those of orders 1 to 5 among them" \
    || bad "the last order is at stream seq $at, order 5 was at $old"
  if eventually 20 out_once 11 12 13 14 15 16 17; then
    ok "orders 11 to 17 are out once each: none was taken for a message the flow had settled"
  else
    bad "out: [$(unseen_out)]"; diag flow:unseen
  fi
  after=$(field flow:unseen restarts)
  [ "$after" = "$before" ] && ok "with no restart: the attempt read the stream made again" \
    || bad "the flow started again ($before, then $after): the case shows nothing"
  eventually 10 settled flow_unseen && ok "every message is acked" || bad "the consumer of flow:unseen: $(consumer flow_unseen)"
else
  bad "orders 1 to 5 are not out: [$(unseen_out)]"; diag flow:unseen
fi

echo "F9 a panic with no message in hand"
stop_rt
mv "$ROOT"/flows/*.vjs "$WORK/parked/"
printf 'source "vxg.stall"\nemit "vxg.stall_out", {id: event.id}\n' > "$ROOT/flows/stall.vjs"
ran_before stall stall
pub vxg.stall '{"id":1,"note":"STALL"}'
# Acks wait 30 s: the message comes back before that only when the flow
# gives it back.
start_rt VEJAS_TEST_PANIC_CONFIRM=STALL VEJAS_ACK_WAIT_SECS=30
unheld() { said flow:stall "panic with no message in hand"; }
three() { [ "$(unheld)" -ge 3 ]; }
if eventually 30 three; then
  t0=$(date +%s%N)
  # another reader of the durable, as another instance is
  got=$("$NATS" -s "$URL" req '$JS.API.CONSUMER.MSG.NEXT.TFLOWP.flow_stall' '{"batch":1,"expires":8000000000}' --timeout 9s --raw 2>/dev/null)
  ms=$(( ($(date +%s%N) - t0) / 1000000 ))
  if echo "$got" | matches -F STALL && [ "$ms" -lt 2500 ]; then
    ok "after the third panic, its backoff 4 s, the message is back on the bus within a second: another reader had it ${ms} ms later"
  else
    bad "after the third panic, another reader had '${got:0:80}' ${ms} ms later"
  fi
  n=$(letter_count flow:stall)
  [ "$n" = 0 ] && ok "no dead letter: a panic as a round is confirmed is put on no message" || bad "$n dead letters"
  p=$(panics_of flow:stall)
  [ "${p:-0}" -ge 3 ] && ok "vejas_flow_panics_total=$p" || bad "vejas_flow_panics_total=$p"
else
  bad "flow:stall did not panic three times with no message in hand: $(unheld)"; diag flow:stall
fi

echo
[ "$fail" -eq 0 ] && echo "flow-poison: all passed" || { echo "flow-poison: FAILED"; tail -30 "$WORK/rt.log"; }
exit "$fail"
