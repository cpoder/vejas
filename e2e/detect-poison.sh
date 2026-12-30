#!/bin/bash
# A message a detect unit's engine panics on twice is a dead letter, and the
# unit goes on (ADR-0015, Amendment D). The panics are test faults: a runtime
# built with `--features test-faults`, which no release build and no image
# has, panics as its engine takes in a payload that holds
# VEJAS_TEST_PANIC_FEED, or as the unit named by VEJAS_TEST_PANIC_RESTORE
# restores its snapshot. The backlog of each case is published while the
# runtime is down, so that the unit reads it in one batch, the poison among
# the others. The store refuses snapshots while the file VEJAS_TEST_SNAPSHOT_REFUSED
# names exists, the dead letter queue letters while VEJAS_TEST_DLQ_REFUSED's
# does, and VEJAS_TEST_BATCH_MAX bounds a batch.
#
#   P1 sequence   a stateful `Opened -> Closed`, with the poison between two
#                 pairs: one dead letter, with attempts 2, the poison's stream
#                 sequence and a Nats-Msg-Id; the stream stores a1's alert
#                 once, whether the unit read the backlog in one batch or in
#                 two and then raised it again under its id; a2 never alerts;
#                 the consumer's ack floor passes the poison and nothing waits
#   P2 filter     the same for a stateless filter, by redelivery: orders 1
#                 and 3 alert once, order 2 is the dead letter
#   P3 kill -9    after the letters: the restart feeds the poison to neither
#                 unit and writes no second letter; a3 and order 4, published
#                 after it, alert once
#   P4 restore    a snapshot whose restore panics twice is not restored
#                 again: the unit reads the stream up to where it stood. The
#                 poison is still there: it panics once more, and the next
#                 reading passes it, with no letter. Nothing alerts again, and
#                 the run its snapshot held closes; the snapshot it takes then
#                 stands for its ack floor, so a kill -9 before its next one
#                 replays nothing below it
#   P5 first      64 messages acked since the last snapshot, then the poison,
#                 with batches of one message (VEJAS_TEST_BATCH_MAX=1): the
#                 poison is first in its batch, as it is when it opens a pull
#                 round. A snapshot stands for the 64 before the poison is
#                 fed again: they alert twice, as they came and in the replay
#                 after the first panic, and the restart after the second
#                 panic replays none of them
#   P6 refused    the store refuses snapshots, as VEJAS_TEST_SNAPSHOT_REFUSED
#                 says: the unit does not feed the poison a second time, and
#                 waits at it, status `waiting`, its last_error saying why.
#                 For 60 s nothing is replayed and no alert comes again; once
#                 the store takes the snapshot, the poison fails again and is
#                 a dead letter
#   P6b a letter  the queue refuses dead letters (VEJAS_TEST_DLQ_REFUSED) and
#                 a payload that is not an event comes before the poison: the
#                 unit waits at the poison, writes the refused letter from the
#                 bytes it holds once the queue takes it, then goes on. With no
#                 poison about it goes on at once, and writes the letter once
#                 the queue takes it
#   P7 two        a poison is a dead letter while the store refuses the
#                 snapshot after it, and a second poison follows: the restart
#                 after the second one replays the first and acks it without
#                 feeding it; one letter each, and the pairs between alert
#   P8 the stream the bus stream is made again while the runtime is down; the
#                 sequence restores its snapshot of the stream that was, and
#                 alerts on the pairs that come. After a kill -9, the pair
#                 published while it was down alerts; then a new version of
#                 the program starts at the ack floor, and the pairs
#                 published while the runtime was down alert
#   P9 in a row   four poison orders: the filter writes three dead letters,
#                 then waits at the one that is left, whichever it is: a filter
#                 has no state and nothing gives its messages back in their
#                 order (status waiting, its last_error,
#                 vejas_breaker_trips_total, vejas_flow_held, and `held` on
#                 vxq.flow.events). Two orders published then wait behind
#                 it. A reload resumes it (`stopped`): the fourth poison is a
#                 dead letter, the two orders alert once each, and every
#                 message is acked
#   P10 silence   an order nobody pays raises an alert by silence; a payload
#                 that is not an event follows, then the poison: the restart
#                 reads all three again, the silence before the payload raises
#                 the alert under the id it had, and the stream drops the copy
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
NATS_PID=""; RT_PID=""; SEQ_PID=""; BIG_PID=""; EV_PID=""
fail=0
ok()   { echo "  ✓ $1"; }
bad()  { echo "  ✗ $1"; fail=1; }
cleanup() {
  [ -n "$SEQ_PID" ] && { kill "$SEQ_PID" 2>/dev/null; wait "$SEQ_PID" 2>/dev/null; }
  [ -n "$BIG_PID" ] && { kill "$BIG_PID" 2>/dev/null; wait "$BIG_PID" 2>/dev/null; }
  [ -n "$EV_PID" ] && { kill "$EV_PID" 2>/dev/null; wait "$EV_PID" 2>/dev/null; }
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
  env VEJAS_IDLE_CLOSE_SECS=0 "$@" VEJAS_ROOT="$ROOT" NATS_URL="$URL" VEJAS_STREAM=TPOISON VEJAS_SUBJECT_ROOT=vxq \
    VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS=2 VEJAS_SNAPSHOT_SECS="${SNAP_SECS:-3600}" \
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
# stored SUBJECT: the payloads that the stream stores on SUBJECT, one a line
stored() {
  local from=1 m
  while m=$("$NATS" -s "$URL" req "\$JS.API.STREAM.MSG.GET.TPOISON" "{\"seq\":$from,\"next_by_subj\":\"$1\"}" --raw 2>/dev/null \
    | python3 -c "
import base64, json, sys
m = json.load(sys.stdin).get('message') or sys.exit(1)
print(m['seq'] + 1, base64.b64decode(m['data']).decode())"); do
    echo "${m#* }"
    from=${m%% *}
  done
}
# letters UNIT: the unit's dead letters, as /dlq lists them, one JSON per line
letters() {
  curl -s "$API/dlq" | python3 -c "
import json, sys
for l in json.load(sys.stdin)['dead_letters']:
    if l.get('unit') == '$1':
        print(json.dumps(l))"
}
lettered() { [ "$(letters "$1" | wc -l)" -ge 1 ]; }
# consumer_of UNIT: the consumer it reads now, as /topology says (a unit with
# state names it after its holding of its lease)
consumer_of() {
  curl -s "$API/topology" | python3 -c "
import json, sys
print(next((d.get('consumer') or '' for d in json.load(sys.stdin)['detects'] if d['name'] == sys.argv[1]), ''))" "$1" 2>/dev/null
}
# consumer UNIT: its consumer's ack floor, messages delivered and not acked, messages not delivered
consumer() {
  "$NATS" -s "$URL" consumer info TPOISON "$(consumer_of "$1")" --json 2>/dev/null | python3 -c "
import json, sys
c = json.load(sys.stdin)
print(c['ack_floor']['stream_seq'], c['num_ack_pending'], c['num_pending'])"
}
settled() { # unit: every message its consumer delivered is acked, and none waits
  local floor waiting pending
  read -r floor waiting pending < <(consumer "$1")
  [ "${waiting:-1}" = 0 ] && [ "${pending:-1}" = 0 ]
}
# msg_id SEQ: the Nats-Msg-Id of the message at SEQ in TPOISON_DLQ
msg_id() {
  "$NATS" -s "$URL" req "\$JS.API.STREAM.MSG.GET.TPOISON_DLQ" "{\"seq\":$1}" --raw 2>/dev/null | python3 -c "
import base64, json, sys
m = json.load(sys.stdin)['message']
for line in base64.b64decode(m.get('hdrs', '')).decode().split('\r\n'):
    if line.lower().startswith('nats-msg-id:'):
        print(line.split(':', 1)[1].strip())"
}
diag() {
  echo "    log:"; grep -E 'detect:(seq|big|unpaid)' "$WORK/rt.log" | tail -12 | sed 's/^/      /'
}
# last_seq SUBJECT: the stream sequence of the last message on SUBJECT
last_seq() {
  "$NATS" -s "$URL" req "\$JS.API.STREAM.MSG.GET.TPOISON" "{\"last_by_subj\":\"$1\"}" --raw 2>/dev/null \
    | python3 -c "import json, sys; print(json.load(sys.stdin)['message']['seq'])"
}
# letter_for UNIT ID: the unit's dead letter whose payload has that id
letter_for() {
  letters "$1" | python3 -c "
import json, sys
for line in sys.stdin:
    try:
        if json.loads(json.loads(line)['payload']).get('id') == '$2':
            print(line.strip())
    except ValueError:
        pass"
}
has_letter() { [ -n "$(letter_for "$1" "$2")" ]; }
# counts_of PREFIX: how many times each alert of an id PREFIX<n> came, as the
# distinct counts, smallest first
counts_of() { grep -oE "\"id\": *\"$1[0-9]+\"" "$WORK/seq.txt" | sort | uniq -c | awk '{print $1}' | sort -n | uniq | tr '\n' ' '; }
ids() { grep -oE "\"id\": *\"$1[0-9]+\"" "$WORK/seq.txt" | sort -u | wc -l; }
# status_of UNIT: its status in /topology
status_of() {
  curl -s "$API/topology" | python3 -c "
import json, sys
d = {u['name']: u for u in json.load(sys.stdin)['detects']}
print(d.get('$1', {}).get('status'))" 2>/dev/null
}
# error_of UNIT: its last_error in /topology
error_of() {
  curl -s "$API/topology" | python3 -c "
import json, sys
d = {u['name']: u for u in json.load(sys.stdin)['detects']}
print(d.get('$1', {}).get('last_error'))" 2>/dev/null
}
# letters_with UNIT TEXT: how many of the unit's dead letters hold TEXT in their payload
letters_with() {
  letters "$1" | python3 -c "
import json, sys
print(sum(1 for line in sys.stdin if '$2' in json.loads(line)['payload']))"
}
# log_since LINE: the runtime's log after LINE
log_since() { tail -n +"$(($1 + 1))" "$WORK/rt.log"; }
# restored_since LINE: the stream sequences of the sequence's restores, in
# the log after LINE
restored_since() {
  tail -n +"$(($1 + 1))" "$WORK/rt.log" | grep -oE 'detect:seq: restored its snapshot \([0-9]+ bytes, stream seq [0-9]+' \
    | grep -oE '[0-9]+$' | tr '\n' ' '
}

start_nats
( timeout 900 "$NATS" -s "$URL" sub vxq.seq_alerts --raw > "$WORK/seq.txt" 2>/dev/null ) & SEQ_PID=$!
( timeout 900 "$NATS" -s "$URL" sub vxq.big --raw > "$WORK/big.txt" 2>/dev/null ) & BIG_PID=$!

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
    detect_seq:*:TPOISON:"$POISON_SEQ":*) ok "its Nats-Msg-Id names the unit, the version and the message: $id" ;;
    *) bad "its Nats-Msg-Id: '$id'" ;;
  esac
else
  bad "no dead letter for detect:seq"; diag
  POISON_SEQ=0
fi
eventually 10 settled detect:seq || true
a1=$(alerts <(stored vxq.seq_alerts) '"id": *"a1"'); a2=$(alerts "$WORK/seq.txt" '"id": *"a2"')
[ "$a1" = 1 ] && ok "a1's alert is stored once" || bad "a1's alert is stored $a1 times"
[ "$a2" = 0 ] && ok "a2, whose Opened is the letter, never alerted" || bad "a2 alerted $a2 times"
read -r floor waiting pending < <(consumer detect:seq)
if [ "$POISON_SEQ" -gt 0 ] && [ "${floor:-0}" -gt "$POISON_SEQ" ] && [ "$waiting" = 0 ] && [ "$pending" = 0 ]; then
  ok "the ack floor ($floor) passed the poison ($POISON_SEQ), and nothing waits"
else
  bad "the consumer of detect:seq: ack floor ${floor:-?}, waiting ${waiting:-?}, pending ${pending:-?} (poison $POISON_SEQ)"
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
eventually 10 settled detect:big || true
for id in 1 3; do
  n=$(alerts "$WORK/big.txt" "\"id\": *$id\b")
  [ "$n" = 1 ] && ok "order $id alerted once" || bad "order $id alerted $n times"
done
n=$(alerts "$WORK/big.txt" '"id": *2\b')
[ "$n" = 0 ] && ok "order 2 never alerted" || bad "order 2 alerted $n times"
read -r floor waiting pending < <(consumer detect:big)
if [ "$BIG_POISON" -gt 0 ] && [ "${floor:-0}" -gt "$BIG_POISON" ] && [ "$waiting" = 0 ] && [ "$pending" = 0 ]; then
  ok "the ack floor ($floor) passed the poison ($BIG_POISON), and nothing waits"
else
  bad "the consumer of detect:big: ack floor ${floor:-?}, waiting ${waiting:-?}, pending ${pending:-?} (poison $BIG_POISON)"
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
a1=$(alerts <(stored vxq.seq_alerts) '"id": *"a1"'); a3=$(alerts "$WORK/seq.txt" '"id": *"a3"')
stored vxq.big > "$WORK/big_stored.txt"
o1=$(alerts "$WORK/big_stored.txt" '"id": *1\b'); o3=$(alerts "$WORK/big_stored.txt" '"id": *3\b'); o4=$(alerts "$WORK/big.txt" '"id": *4\b')
[ "$a3" = 1 ] && ok "a3, after the restart, alerted once" || bad "a3 alerted $a3 times"
[ "$o4" = 1 ] && ok "order 4, after the restart, alerted once" || bad "order 4 alerted $o4 times"
[ "$a1" = 1 ] && [ "$o1" = 1 ] && [ "$o3" = 1 ] && ok "a1, orders 1 and 3: still stored once each" \
  || bad "after the restart, stored: a1 $a1, order 1 $o1, order 3 $o3"

echo "P4 restore"
# a run the sequence holds, in the snapshot of a clean stop
pub vxq.opened '{"event_type":"Opened","id":"a5"}'
eventually 10 settled detect:seq || bad "a5's Opened was not acked"
A5_SEQ=$(last_seq vxq.opened)
stop_rt
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt VEJAS_TEST_PANIC_RESTORE=detect:seq VEJAS_TEST_PANIC_FEED=POISON
rebuilt() { tail -n +"$((LOG_AT + 1))" "$WORK/rt.log" | matches -F 'detect:seq: its state is rebuilt'; }
if eventually 30 rebuilt; then
  ok "the state is rebuilt: $(tail -n +"$((LOG_AT + 1))" "$WORK/rt.log" | grep -F 'detect:seq: its snapshot (stream seq' | head -1 | sed 's/^\[vejas\] //')"
else
  bad "the state was not rebuilt"; diag
fi
n=$(tail -n +"$((LOG_AT + 1))" "$WORK/rt.log" | grep -cF 'detect:seq: panic restoring its snapshot')
[ "$n" = 2 ] && ok "after two panics restoring it" || bad "$n panics restoring it"
n=$(tail -n +"$((LOG_AT + 1))" "$WORK/rt.log" | grep -cF "detect:seq: panic on the message at stream seq $POISON_SEQ as its state is rebuilt")
[ "$n" = 1 ] && ok "and one on the poison, that the next reading passed" || bad "$n panics on the poison as the state was rebuilt"
eventually 20 running detect:seq && ok "the unit runs" || bad "detect:seq is not running"
p=$(metric vejas_detect_panics_total 'unit="detect:seq"')
[ "$p" = 3 ] && ok "vejas_detect_panics_total=3" || bad "vejas_detect_panics_total=$p"
n=$(letters detect:seq | wc -l)
[ "$n" = 1 ] && ok "still one dead letter" || bad "$n dead letters after the rebuild"
r=$(metric vejas_detect_losses_total 'unit="detect:seq",kind="streams_reset"')
[ "${r:-0}" = 0 ] && ok "streams_reset=0" || bad "streams_reset=$r"
r=$(metric vejas_restores_total 'unit="detect:seq"')
[ "${r:-0}" = 0 ] && ok "no restore counted" || bad "vejas_restores_total=$r"
# The unit made its consumer again at its ack floor, and took a snapshot
# there. Killed before any other, it restores that one at the next start.
consumes() {
  tail -n +"$((LOG_AT + 1))" "$WORK/rt.log" | sed -n '/detect:seq: its snapshot (stream seq/,$p' \
    | matches -F 'detect:seq (vpl, embedded engine) consuming'
}
eventually 10 consumes || bad "detect:seq does not consume after the rebuild"
crash_rt
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt
eventually 20 running detect:seq || bad "detect:seq is not running after the kill -9"
r=$(restored_since "$LOG_AT" | awk '{print $1}')
if [ -n "$r" ] && [ "$r" -ge "$A5_SEQ" ]; then
  ok "after a kill -9, the start restored stream seq $r: the snapshot taken after the rebuild stands for the ack floor ($A5_SEQ)"
else
  bad "after a kill -9, the start restored stream seq ${r:-none}, below the ack floor $A5_SEQ: the stream replays from there"
fi
pub vxq.closed '{"event_type":"Closed","id":"a5"}'
pub vxq.opened '{"event_type":"Opened","id":"a6"}'
pub vxq.closed '{"event_type":"Closed","id":"a6"}'
a6() { [ "$(alerts "$WORK/seq.txt" '"id": *"a6"')" -ge 1 ]; }
if eventually 15 a6; then
  ok "a6 alerted: the unit runs on from its ack floor"
  for id in a1 a3 a5; do
    n=$(alerts <(stored vxq.seq_alerts) "\"id\": *\"$id\"")
    [ "$n" = 1 ] && ok "$id, whose Opened came before, is stored once" || bad "$id is stored $n times"
  done
else
  bad "a6 never alerted"; diag
fi

echo "P5 first in its batch"
stop_rt
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt VEJAS_TEST_PANIC_FEED=POISON VEJAS_TEST_BATCH_MAX=1
eventually 20 running detect:seq || bad "detect:seq is not running"
# 32 pairs, 64 messages. The cadence is an hour, so no snapshot stands for
# them when the poison comes.
"$NATS" -s "$URL" pub vxq.opened '{"event_type":"Opened","id":"q{{Count}}"}' --count 32 > /dev/null 2>&1
"$NATS" -s "$URL" pub vxq.closed '{"event_type":"Closed","id":"q{{Count}}"}' --count 32 > /dev/null 2>&1
q_all() { [ "$(ids q)" = 32 ]; }
eventually 20 q_all || bad "the 32 pairs did not all alert: $(ids q)"
eventually 10 settled detect:seq || bad "the 64 messages were not all acked"
LAST_Q=$(last_seq vxq.closed)
pub vxq.opened '{"event_type":"Opened","id":"p5","note":"POISON"}'
pub vxq.opened '{"event_type":"Opened","id":"z5"}'
pub vxq.closed '{"event_type":"Closed","id":"z5"}'
if eventually 40 has_letter detect:seq p5; then
  n=$(letter_for detect:seq p5 | wc -l)
  [ "$n" = 1 ] && ok "one dead letter for the poison" || bad "$n dead letters for the poison"
  if letter_for detect:seq p5 | head -1 | python3 -c "
import json, sys
l = json.load(sys.stdin)
assert l['attempts'] == 2, l"; then
    ok "the poison is a dead letter, attempts 2"
  else
    bad "the letter: $(letter_for detect:seq p5)"
  fi
else
  bad "no dead letter for the poison"; diag
fi
eventually 10 settled detect:seq || true
z5() { [ "$(alerts "$WORK/seq.txt" '"id": *"z5"')" -ge 1 ]; }
eventually 10 z5 || true
t=$(counts_of q)
[ "$t" = "2 " ] && ok "each of the 32 pairs alerted twice: as it came, and in the replay after the first panic" \
  || bad "the 32 pairs alerted ${t}times each"
restores=$(restored_since "$LOG_AT")
last=$(echo "$restores" | awk '{print $NF}')
if [ -n "$LAST_Q" ] && [ "${last:-0}" -ge "$LAST_Q" ]; then
  ok "the restart after the second panic restored stream seq $last: the snapshot taken before the second feed (the 64 end at $LAST_Q)"
else
  bad "the restores were at stream seq ${restores:-none}; the 64 end at ${LAST_Q:-?}"
fi
z=$(alerts "$WORK/seq.txt" '"id": *"z5"')
[ "$z" = 1 ] && ok "z5, after the poison, alerted once" || bad "z5 alerted $z times"
p=$(metric vejas_detect_panics_total 'unit="detect:seq"')
[ "$p" = 2 ] && ok "vejas_detect_panics_total=2" || bad "vejas_detect_panics_total=$p"

echo "P6 a snapshot refused"
stop_rt
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt VEJAS_TEST_PANIC_FEED=POISON VEJAS_TEST_SNAPSHOT_REFUSED="$WORK/refused"
eventually 20 running detect:seq || bad "detect:seq is not running"
for i in 1 2 3 4; do
  pub vxq.opened "{\"event_type\":\"Opened\",\"id\":\"r$i\"}"
  pub vxq.closed "{\"event_type\":\"Closed\",\"id\":\"r$i\"}"
done
r_all() { [ "$(ids r)" = 4 ]; }
eventually 20 r_all || bad "the 4 pairs did not all alert: $(ids r)"
eventually 10 settled detect:seq || bad "the 8 messages were not all acked"
LAST_R=$(last_seq vxq.closed)
touch "$WORK/refused"
pub vxq.opened '{"event_type":"Opened","id":"p6","note":"POISON"}'
pub vxq.opened '{"event_type":"Opened","id":"z6"}'
pub vxq.closed '{"event_type":"Closed","id":"z6"}'
WAITS='once a snapshot stands for the messages before it'
waits() { log_since "$LOG_AT" | matches -F "$WAITS"; }
if eventually 30 waits; then
  ok "the unit waits and says why: $(log_since "$LOG_AT" | grep -F "$WAITS" | head -1 | sed 's/^\[vejas\] //')"
else
  bad "the unit never said it waits for the snapshot"; diag
fi
waiting_now() { [ "$(status_of detect:seq)" = waiting ]; }
eventually 5 waiting_now && ok "its status is waiting" || bad "its status is $(status_of detect:seq)"
error_of detect:seq | matches -F "the snapshot failed" && ok "its last_error says the snapshot failed" \
  || bad "its last_error: $(error_of detect:seq)"
R_AT=$(counts_of r)
[ "$R_AT" = "2 " ] && ok "each of the 4 pairs alerted twice: as it came, and in the replay after the first panic" \
  || bad "the 4 pairs alerted ${R_AT}times each"
RESTORES_AT=$(restored_since "$LOG_AT" | wc -w)
sleep 60
[ "$(counts_of r)" = "$R_AT" ] && ok "60 s later, the store still refusing, no alert came again" \
  || bad "60 s later, the 4 pairs alerted $(counts_of r)times each"
n=$(restored_since "$LOG_AT" | wc -w)
[ "$n" = "$RESTORES_AT" ] && ok "no restore and no replay meanwhile" || bad "$((n - RESTORES_AT)) restores meanwhile"
p=$(metric vejas_detect_panics_total 'unit="detect:seq"')
[ "$p" = 1 ] && ok "vejas_detect_panics_total=1: no second feed while the store refuses" || bad "vejas_detect_panics_total=$p while the store refuses"
has_letter detect:seq p6 && bad "a dead letter while the store refuses" || ok "no dead letter yet"
z=$(alerts "$WORK/seq.txt" '"id": *"z6"')
[ "$z" = 0 ] && ok "z6, behind the poison, waits too" || bad "z6 alerted $z times while the unit waits"
rm -f "$WORK/refused"
if eventually 60 has_letter detect:seq p6; then
  ok "once the store takes the snapshot, the poison is fed, fails again, and is a dead letter"
else
  bad "no dead letter once the store takes snapshots again"; diag
fi
p=$(metric vejas_detect_panics_total 'unit="detect:seq"')
[ "$p" = 2 ] && ok "vejas_detect_panics_total=2" || bad "vejas_detect_panics_total=$p"
restores=$(restored_since "$LOG_AT")
last=$(echo "$restores" | awk '{print $NF}')
[ -n "$LAST_R" ] && [ "${last:-0}" -ge "$LAST_R" ] && ok "the restart after the second panic restored stream seq $last, past the 8 (last at $LAST_R)" \
  || bad "the restores were at stream seq ${restores:-none}; the 8 end at ${LAST_R:-?}"
eventually 10 settled detect:seq || true
z6() { [ "$(alerts "$WORK/seq.txt" '"id": *"z6"')" -ge 1 ]; }
eventually 10 z6 || true
z=$(alerts "$WORK/seq.txt" '"id": *"z6"')
[ "$z" = 1 ] && ok "z6, after the poison, alerted once" || bad "z6 alerted $z times"
[ "$(counts_of r)" = "2 " ] && ok "the 4 pairs alerted twice in all" || bad "the 4 pairs alerted $(counts_of r)times each"
eventually 10 running detect:seq && ok "the unit runs again" || bad "its status is $(status_of detect:seq)"

echo "P6b a letter refused"
stop_rt
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt VEJAS_TEST_PANIC_FEED=POISON VEJAS_TEST_DLQ_REFUSED="$WORK/dlq_refused"
eventually 20 running detect:seq || bad "detect:seq is not running"
for i in 1 2 3; do
  pub vxq.opened "{\"event_type\":\"Opened\",\"id\":\"u$i\"}"
  pub vxq.closed "{\"event_type\":\"Closed\",\"id\":\"u$i\"}"
done
u_all() { [ "$(ids u)" = 3 ]; }
eventually 20 u_all || bad "the 3 pairs did not all alert: $(ids u)"
eventually 10 settled detect:seq || bad "the 6 messages were not all acked"
touch "$WORK/dlq_refused"
pub vxq.opened 'not an event: u-bad'
pub vxq.opened '{"event_type":"Opened","id":"p6b","note":"POISON"}'
pub vxq.opened '{"event_type":"Opened","id":"y1"}'
pub vxq.closed '{"event_type":"Closed","id":"y1"}'
REFUSED='the dead letter queue refuses the letter of 1 message(s) before it'
waits_letter() { log_since "$LOG_AT" | matches -F "$REFUSED"; }
if eventually 40 waits_letter; then
  ok "the unit waits and says why: $(log_since "$LOG_AT" | grep -F "$REFUSED" | head -1 | sed 's/^\[vejas\] //')"
else
  bad "the unit never said it waits for a letter"; diag
fi
U_AT=$(counts_of u)
[ "$U_AT" = "2 " ] && ok "each of the 3 pairs alerted twice: as it came, and in the replay after the first panic" \
  || bad "the 3 pairs alerted ${U_AT}times each"
sleep 20
[ "$(counts_of u)" = "$U_AT" ] && ok "20 s later, the queue still refusing, no alert came again" \
  || bad "20 s later, the 3 pairs alerted $(counts_of u)times each"
p=$(metric vejas_detect_panics_total 'unit="detect:seq"')
[ "$p" = 1 ] && ok "vejas_detect_panics_total=1" || bad "vejas_detect_panics_total=$p while the queue refuses"
n=$(letters_with detect:seq u-bad)
[ "$n" = 0 ] && ok "no letter yet for the payload that is not an event" || bad "$n letters for it while the queue refuses"
rm -f "$WORK/dlq_refused"
if eventually 60 has_letter detect:seq p6b; then
  ok "once the queue takes letters, the poison is fed again, fails, and is a dead letter"
else
  bad "no dead letter for the poison once the queue takes letters"; diag
fi
n=$(letters_with detect:seq u-bad)
[ "$n" = 1 ] && ok "one letter for the payload that is not an event, written from the bytes held" || bad "$n letters for it"
n=$(letter_for detect:seq p6b | wc -l)
[ "$n" = 1 ] && ok "one letter for the poison" || bad "$n letters for the poison"
p=$(metric vejas_detect_panics_total 'unit="detect:seq"')
[ "$p" = 2 ] && ok "vejas_detect_panics_total=2" || bad "vejas_detect_panics_total=$p"
y1() { [ "$(alerts "$WORK/seq.txt" '"id": *"y1"')" -ge 1 ]; }
eventually 15 y1 || true
y=$(alerts "$WORK/seq.txt" '"id": *"y1"')
[ "$y" = 1 ] && ok "y1, after the poison, alerted once" || bad "y1 alerted $y times"
[ "$(counts_of u)" = "2 " ] && ok "the 3 pairs alerted twice in all" || bad "the 3 pairs alerted $(counts_of u)times each"
# with no poison about, the unit goes on and tries the letter again itself
touch "$WORK/dlq_refused"
pub vxq.opened 'not an event: u-alone'
pub vxq.opened '{"event_type":"Opened","id":"y2"}'
pub vxq.closed '{"event_type":"Closed","id":"y2"}'
y2() { [ "$(alerts "$WORK/seq.txt" '"id": *"y2"')" -ge 1 ]; }
eventually 15 y2 && ok "a pair behind a letter that is refused alerts" || { bad "y2 never alerted"; diag; }
error_of detect:seq | matches -E 'its dead letter failed: .*; it is tried again in [0-9]+ s, with no snapshot until then' \
  && ok "last_error says when it is tried again, with no snapshot until then" || bad "its last_error: $(error_of detect:seq)"
rm -f "$WORK/dlq_refused"
alone() { [ "$(letters_with detect:seq u-alone)" = 1 ]; }
eventually 30 alone && running detect:seq && ok "once the queue takes letters, the running unit writes it" \
  || { bad "$(letters_with detect:seq u-alone) letters for it once the queue takes letters"; diag; }

echo "P7 two poisons, the store refusing"
stop_rt
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt VEJAS_TEST_PANIC_FEED=POISON VEJAS_TEST_SNAPSHOT_REFUSED="$WORK/refused7"
eventually 20 running detect:seq || bad "detect:seq is not running"
pub vxq.opened '{"event_type":"Opened","id":"p7a","note":"POISON"}'
# The store refuses from the first poison's second panic on: the snapshot
# taken before its second feed went through, the one after its letter does not.
again() { log_since "$LOG_AT" | matches -E 'detect:seq: panic on the message at stream seq [0-9]+, again'; }
eventually 30 again || bad "the first poison never panicked twice"
touch "$WORK/refused7"
if eventually 30 has_letter detect:seq p7a; then
  ok "p7a is a dead letter"
else
  bad "p7a is not a dead letter"; diag
fi
P7A_SEQ=$(letter_for detect:seq p7a | head -1 | python3 -c "import json,sys; print(json.load(sys.stdin)['original_seq'])" 2>/dev/null)
log_since "$LOG_AT" | matches -F 'snapshot after a dead letter: test fault' \
  && ok "the snapshot after its letter was refused" || bad "the snapshot after its letter was not refused"
for i in 1 2 3; do
  pub vxq.opened "{\"event_type\":\"Opened\",\"id\":\"t$i\"}"
  pub vxq.closed "{\"event_type\":\"Closed\",\"id\":\"t$i\"}"
done
pub vxq.opened '{"event_type":"Opened","id":"p7b","note":"POISON"}'
pub vxq.opened '{"event_type":"Opened","id":"w1"}'
pub vxq.closed '{"event_type":"Closed","id":"w1"}'
if eventually 60 waits; then
  ok "the second poison panicked once, and the unit waits at it for the snapshot"
else
  bad "the unit never waited at the second poison"; diag
fi
sleep 15
p=$(metric vejas_detect_panics_total 'unit="detect:seq"')
[ "$p" = 3 ] && ok "vejas_detect_panics_total=3 after 15 s: p7a twice, p7b once" || bad "vejas_detect_panics_total=$p"
n=$(log_since "$LOG_AT" | grep -cE "detect:seq: panic on the message at stream seq ${P7A_SEQ:-x}\b")
[ "$n" = 2 ] && ok "the replay after p7b's panic acked p7a without feeding it" || bad "p7a panicked $n times"
[ "$(counts_of t)" = "2 " ] && ok "each of the 3 pairs between them alerted twice: as it came, and in the replay after p7b's panic" \
  || bad "the 3 pairs between them alerted $(counts_of t)times each"
rm -f "$WORK/refused7"
if eventually 60 has_letter detect:seq p7b; then
  ok "once the store takes the snapshot, p7b is a dead letter"
else
  bad "p7b is not a dead letter"; diag
fi
n=$(letter_for detect:seq p7a | wc -l); m=$(letter_for detect:seq p7b | wc -l)
[ "$n" = 1 ] && [ "$m" = 1 ] && ok "one letter each" || bad "$n letters for p7a, $m for p7b"
p=$(metric vejas_detect_panics_total 'unit="detect:seq"')
[ "$p" = 4 ] && ok "vejas_detect_panics_total=4" || bad "vejas_detect_panics_total=$p"
w1() { [ "$(alerts "$WORK/seq.txt" '"id": *"w1"')" -ge 1 ]; }
eventually 15 w1 || true
w=$(alerts "$WORK/seq.txt" '"id": *"w1"')
[ "$w" = 1 ] && ok "w1, after the second poison, alerted once" || bad "w1 alerted $w times"
[ "$(counts_of t)" = "2 " ] && ok "the 3 pairs between them alerted twice in all" || bad "the 3 pairs between them alerted $(counts_of t)times each"

echo "P8 the stream made again"
stop_rt
"$NATS" -s "$URL" stream rm TPOISON -f > /dev/null 2>&1 || bad "the bus stream was not removed"
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt
eventually 20 running detect:seq || bad "detect:seq is not running"
# The runtime made the stream again, empty, and the sequence restored its
# snapshot, which stands for a sequence of the stream that was.
log_since "$LOG_AT" | matches -F 'detect:seq: restored its snapshot' \
  && ok "the sequence restored its snapshot of the stream that was, at stream seq $(restored_since "$LOG_AT")" \
  || bad "the sequence did not restore its snapshot"
for i in 1 2 3; do
  pub vxq.opened "{\"event_type\":\"Opened\",\"id\":\"s$i\"}"
  pub vxq.closed "{\"event_type\":\"Closed\",\"id\":\"s$i\"}"
done
s_live() { [ "$(ids s)" = 3 ]; }
eventually 20 s_live && ok "the 3 pairs on the stream made again alerted" || bad "the 3 pairs alerted: $(ids s) of them"
eventually 10 settled detect:seq || bad "the 6 messages were not all acked"
# Killed before any snapshot of its own: the next start restores what the
# start on the stream made again left.
crash_rt
pub vxq.opened '{"event_type":"Opened","id":"s4"}'
pub vxq.closed '{"event_type":"Closed","id":"s4"}'
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt
eventually 20 running detect:seq || bad "detect:seq is not running"
s4() { [ "$(alerts "$WORK/seq.txt" '"id": *"s4"')" -ge 1 ]; }
if eventually 20 s4; then
  ok "s4, published while the runtime was down, alerted after the restore at stream seq $(restored_since "$LOG_AT")"
else
  bad "s4, published while the runtime was down, never alerted: the restore was at stream seq $(restored_since "$LOG_AT")"
fi
eventually 10 settled detect:seq || bad "the messages were not all acked"
stop_rt
pub vxq.opened '{"event_type":"Opened","id":"s5"}'
pub vxq.closed '{"event_type":"Closed","id":"s5"}'
pub vxq.opened '{"event_type":"Opened","id":"s6"}'
pub vxq.closed '{"event_type":"Closed","id":"s6"}'
# A new version of the program: no snapshot of it, so it starts at the ack floor.
sed -i "s/within(10m)/within(11m)/" "$ROOT/detects/seq.vpl"
LOG_AT=$(wc -l < "$WORK/rt.log")
start_rt
eventually 20 running detect:seq || bad "detect:seq is not running"
log_since "$LOG_AT" | matches -F 'detect:seq: its snapshot is of another version' \
  && ok "the new version ignores the snapshot" || bad "the new version did not ignore the snapshot"
s_down() { [ "$(ids s)" = 6 ]; }
if eventually 20 s_down; then
  ok "s5 and s6, published while the runtime was down, alerted: the new version started at the ack floor"
else
  bad "s5 and s6, published while the runtime was down, never alerted: $(consumer detect:seq)"
fi
n=$(alerts "$WORK/seq.txt" '"id": *"s[456]"')
[ "$n" = 3 ] && ok "s4, s5 and s6 alerted once each" || bad "s4, s5 and s6 alerted $n times in all"

echo "P9 four poisons in a row"
stop_rt
( timeout 600 "$NATS" -s "$URL" sub vxq.flow.events --raw > "$WORK/flowev.txt" 2>/dev/null ) & EV_PID=$!
sleep 0.3
declare -A SEQ_OF=()
for id in 91 92 93 94; do
  pub vxq.orders "{\"event_type\":\"Order\",\"id\":$id,\"total\":500.0,\"note\":\"POISON\"}"
  SEQ_OF[$id]=$(last_seq vxq.orders)
done
# transitions UNIT: the unit's hold transitions on vxq.flow.events, in order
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
# held_gauge UNIT: vejas_flow_held of a unit held with no service
held_gauge() { metric vejas_flow_held "unit=\"$1\",service=\"\""; }
gauge_is() { [ "$(held_gauge "$1")" = "$2" ]; }
# big_letters: the ids above 90 of the filter's dead letters, sorted
big_letters() {
  letters detect:big | python3 -c "
import json, sys
ids = []
for line in sys.stdin:
    try:
        i = json.loads(json.loads(line)['payload']).get('id')
    except ValueError:
        continue
    if isinstance(i, int) and i > 90:
        ids.append(i)
print(' '.join(str(i) for i in sorted(ids)))"
}
alerted() { alerts "$WORK/big.txt" "\"id\": *$1\b"; }
waits() { [ "$(status_of detect:big)" = waiting ]; }
start_rt VEJAS_TEST_PANIC_FEED=POISON
if eventually 90 waits; then
  ids=$(big_letters)
  # the one of the four that is not a letter is the one it waits at
  left=""; for id in 91 92 93 94; do [[ " $ids " == *" $id "* ]] || left="$left $id"; done
  left=${left# }
  W_SEQ=${SEQ_OF[${left:-91}]:-}
  [ "$(wc -w <<< "$ids")" = 3 ] && [ "$(wc -w <<< "$left")" = 1 ] && ok "three dead letters, then the unit waits at order $left" \
    || bad "the letters as it waits: '$ids'"
  e=$(error_of detect:big)
  echo "$e" | matches -F "stream seq $W_SEQ:" && ok "its last_error names stream seq $W_SEQ" || bad "its last_error names no stream seq $W_SEQ: $e"
  echo "$e" | matches -F 'the last 3 messages the engine took in failed in a row' && ok "its last_error says why: ${e:0:150}..." \
    || bad "its last_error: $e"
  t=$(metric vejas_breaker_trips_total 'unit="detect:big"')
  [ "$t" = 1 ] && ok "vejas_breaker_trips_total=1" || bad "vejas_breaker_trips_total=$t"
  said_held() { [ "$(transitions detect:big)" = held ]; }
  if eventually 5 said_held; then
    python3 -c "
import json, sys
for line in open(sys.argv[1]):
    try:
        e = json.loads(line)
    except ValueError:
        continue
    if isinstance(e, dict) and e.get('unit') == 'detect:big' and e.get('transition') == 'held':
        assert e['service'] is None and e['in_a_row'] == 3 and e['stream_seq'] == int(sys.argv[2]), e
        break" "$WORK/flowev.txt" "$W_SEQ" \
      && ok "on vxq.flow.events: held, at stream seq $W_SEQ, after 3 in a row, no service" \
      || bad "the held event: $(grep -F detect:big "$WORK/flowev.txt" | head -2)"
  else
    bad "vxq.flow.events for detect:big: '$(transitions detect:big)'"
  fi
  eventually 5 gauge_is detect:big 1 && ok "vejas_flow_held=1" || bad "vejas_flow_held='$(held_gauge detect:big)'"
  pub vxq.orders '{"event_type":"Order","id":95,"total":500.0}'
  pub vxq.orders '{"event_type":"Order","id":96,"total":500.0}'
  sleep 3
  if [ "$(alerted 95)$(alerted 96)" = 00 ] && [ "$(big_letters)" = "$ids" ] && waits; then
    ok "3 s later, it still waits: orders 95 and 96 wait, and no letter more"
  else
    bad "3 s later: order 95 alerted $(alerted 95) times, 96 $(alerted 96), letters '$(big_letters)', status $(status_of detect:big)"
  fi
  read -r _ waiting _ < <(consumer detect:big)
  [ "${waiting:-0}" -ge 1 ] && ok "the message it waits at is not acked" || bad "the consumer of detect:big: $(consumer detect:big)"
else
  bad "detect:big never waited: status $(status_of detect:big), letters '$(big_letters)'"; diag
fi
touch "$ROOT/detects/big.vpl"
r=$(curl -s --max-time 5 -X POST "$API/reload")
echo "$r" | matches -F '"started":1' && ok "reloaded: $r" || bad "the reload: $r"
said_stopped() { [ "$(transitions detect:big)" = "held stopped" ]; }
eventually 10 said_stopped && ok "the wait's end on vxq.flow.events: stopped" \
  || bad "vxq.flow.events for detect:big: '$(transitions detect:big)'"
eventually 5 gauge_is detect:big 0 && ok "vejas_flow_held=0" || bad "vejas_flow_held='$(held_gauge detect:big)'"
four() { [ "$(big_letters)" = "91 92 93 94" ]; }
eventually 30 four && ok "the unit started again gave the fourth two tries of its own: a dead letter" \
  || bad "letters after the reload: '$(big_letters)'"
both() { [ "$(alerted 95)$(alerted 96)" = 11 ]; }
eventually 20 both && ok "orders 95 and 96 alerted once each: nothing lost" \
  || bad "order 95 alerted $(alerted 95) times, 96 $(alerted 96)"
eventually 10 running detect:big && ok "the unit runs" || bad "detect:big is $(status_of detect:big)"
eventually 10 settled detect:big && ok "every message is acked" || bad "the consumer of detect:big: $(consumer detect:big)"
# health_of UNIT: its health and its last_error in /topology
health_of() {
  curl -s "$API/topology" | python3 -c "
import json, sys
d = {u['name']: u for u in json.load(sys.stdin)['detects']}
print(d.get('$1', {}).get('health'), d.get('$1', {}).get('last_error'))" 2>/dev/null
}
healthy() { [ "$(health_of "$1")" = "ok None" ]; }
# one more order: the bus may have given the fourth poison back after 95 and
# 96, and a unit whose last event is a dead letter reads `failing`
pub vxq.orders '{"event_type":"Order","id":97,"total":500.0}'
eventually 10 healthy detect:big && ok "its health is ok: the row was the run's before" || bad "detect:big: $(health_of detect:big)"

echo "P10 a silence before a payload that is not an event"
stop_rt
cat > "$ROOT/detects/unpaid.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Placed:
    id: str
event Paid:
    id: str

stream Orders = Placed
    .from(Bus, topic: "vxq.placed")

stream Payments = Paid
    .from(Bus, topic: "vxq.paid")

pattern Open =
    Placed as o
    -> NOT Paid where id == o.id
    within 1s
    partition by id

stream Unpaid = Open
    .emit(id: o.id)
    .to(Bus, topic: "vxq.unpaid")
VPL
# unpaid N: the stream holds N alerts of the unit
unpaid() {
  [ "$("$NATS" -s "$URL" req "\$JS.API.STREAM.INFO.TPOISON" '{"subjects_filter":"vxq.unpaid"}' --raw 2>/dev/null | python3 -c "
import json, sys
print((json.load(sys.stdin)['state'].get('subjects') or {}).get('vxq.unpaid', 0))")" = "$1" ]
}
start_rt VEJAS_IDLE_CLOSE_SECS=1 VEJAS_TEST_PANIC_FEED=POISON
eventually 20 running detect:unpaid || bad "detect:unpaid is not running"
pub vxq.placed '{"event_type":"Placed","id":"s1"}'
eventually 10 unpaid 1 && ok "silence raises the order that nobody paid" || { bad "no alert for s1"; diag; }
pub vxq.placed 'not an event: u-silent'
pub vxq.paid '{"event_type":"Paid","id":"s2","note":"POISON"}'
eventually 30 has_letter detect:unpaid s2 && ok "the poison is a dead letter, after two tries" || { bad "the poison is not a dead letter"; diag; }
copied() { [ "$(metric vejas_emit_duplicates_total 'flow="detect:unpaid"')" = 1 ]; }
eventually 10 copied; sleep 1
copied && unpaid 1 && ok "read again, the alert is raised again and stored once" \
  || bad "copies dropped: $(metric vejas_emit_duplicates_total 'flow="detect:unpaid"'); $(unpaid 2 && echo 2) alerts on the stream"
n=$(letters_with detect:unpaid u-silent)
[ "$n" = 1 ] && ok "one letter for the payload" || bad "$n letters for the payload"

echo "── a slow snapshot: a long pause before the next, and nothing lost to a kill in it"
# Each snapshot takes 3 s longer, so the next comes 27 s later at the soonest.
stop_rt
SNAP_SECS=1 start_rt VEJAS_TEST_SNAPSHOT_SLOW_MS=3000
eventually 30 running detect:seq || bad "detect:seq is not running"
taken() { metric vejas_snapshots_total 'unit="detect:seq"'; }
for i in 1 2 3 4 5; do pub vxq.opened "{\"event_type\":\"Opened\",\"id\":\"slow-$i\"}"; done
pub vxq.closed '{"event_type":"Closed","id":"slow-1"}'
slow_stored() { [ "$(stored vxq.seq_alerts | grep -c '"slow-')" = "$1" ]; }
eventually 30 slow_stored 1 || { bad "no alert for slow-1"; diag; }
said() { grep -qE 'detect:seq: its snapshot takes 3\.[0-9] s \([0-9.]+ MB\): one every 3[0-9] s' "$WORK/rt.log"; }
eventually 40 said && ok "the pause is said" || { bad "nothing is said of the pause"; diag; }
before=$(taken)
pub vxq.closed '{"event_type":"Closed","id":"slow-2"}'
eventually 10 slow_stored 2 || { bad "no alert for slow-2"; diag; }
sleep 3
[ "$(taken)" = "$before" ] && ok "no snapshot in the pause, past the cadence" || bad "snapshots: $before then $(taken)"
curl -s "$API/topology" | python3 -c "
import json, sys
d = {u['name']: u for u in json.load(sys.stdin)['detects']}
sys.exit(0 if d['detect:seq'].get('snapshot_seconds', 0) >= 3 else 1)" \
  && ok "/topology says how long the snapshot took" || bad "no snapshot_seconds of 3 s in /topology"
crash_rt
start_rt
eventually 40 running detect:seq || bad "detect:seq is not running after the kill"
for i in 3 4 5; do pub vxq.closed "{\"event_type\":\"Closed\",\"id\":\"slow-$i\"}"; done
eventually 30 slow_stored 5; sleep 1
ids=$(stored vxq.seq_alerts | grep -o 'slow-[0-9]' | sort | tr '\n' ' ')
[ "$ids" = "slow-1 slow-2 slow-3 slow-4 slow-5 " ] && ok "after the kill: each alert on the stream, once" \
  || { bad "alerts on the stream: $ids"; diag; }

echo
[ "$fail" -eq 0 ] && echo "detect-poison: all passed" || { echo "detect-poison: FAILED"; tail -30 "$WORK/rt.log"; }
exit "$fail"
