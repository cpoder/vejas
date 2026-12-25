#!/bin/bash
# A flow keeps the letters that the dead letter queue refuses (ADR-0015). The
# queue here is a stream made with a bound and `discard new`.
#
#   O1 goes on    10 messages that are not JSON among 100 that pass: those
#                 that pass are out while the queue refuses; the 10 wait in
#                 hand, past several ack waits, and last_error says so. Once
#                 the queue takes letters, each is one
#   O2 the bound  80 of them: 64 are kept and the flow asks for no more; then
#                 all 80 are letters
#   O3 a stop     a stop with 10 kept gives them back: the next start writes
#                 each, once
#   O4 the four   an emit that the stream refuses for good, and a run whose
#                 deliveries are spent, wait in hand the same way
#   O5 the size   a queue whose messages have a limit of their own, 900 bytes:
#                 a large message's letter holds its beginning, one with large
#                 headers its whole payload, and the others are not kept waiting
#   O6 a hold     three messages that panicked twice, their letters refused,
#                 then a fourth, which the flow holds: the three are letters
#                 once the queue takes them, with the flow still held
#
# Throwaway nats(-js)+runtime on their own ports; teardown by captured PID.
#   cargo build --manifest-path core/Cargo.toml --features test-faults
#   VEJAS_BIN=core/target/debug/vejas-runtime e2e/letters-owed.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${VEJAS_BIN:-core/target/debug/vejas-runtime}"
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$BIN" ] || { echo "build first: cargo build --manifest-path core/Cargo.toml --features test-faults" >&2; exit 1; }
grep -q -a VEJAS_TEST_PANIC_RUN "$BIN" || { echo "$BIN has no test faults: build it with --features test-faults" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
NATS_P=4367; HTTP_P=8767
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

printf 'source "vxo.in"\nemit "vxo.out", {id: id}\n' > "$ROOT/flows/plain.vjs"
printf 'source "vxo.big"\nemit "vxo.big_out", {t: t + t + t + t}\n' > "$ROOT/flows/big.vjs"
printf 'source "vxo.spent"\nemit lower("vxo.bad subject"), {id: id}\n' > "$ROOT/flows/spent.vjs"

"$NATSD" -js -sd "$WORK/js" -a 127.0.0.1 -p "$NATS_P" > /dev/null 2>&1 & NATS_PID=$!
sleep 0.5
n() { "$NATS" -s "$URL" "$@"; }
pub() { n pub "$1" "$2" > /dev/null 2>&1; }
# the queue: it holds one letter at first, and takes no other
n stream add TOWE_DLQ --subjects 'vxodlq.>' --storage file --discard new --max-msgs 1 --defaults > /dev/null 2>&1
pub vxodlq.other '{"unit":"flow:other","payload":"{}"}'
letters_now() { n stream info TOWE_DLQ -j | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["messages"])'; }
# refuse: the queue takes nothing more; accept: it takes again
refuse() { n stream edit TOWE_DLQ --max-msgs "$(letters_now)" -f > /dev/null 2>&1; }
accept() { n stream edit TOWE_DLQ --max-msgs 100000 -f > /dev/null 2>&1; }

start_rt() { # VAR=value...
  env VEJAS_ROOT="$ROOT" NATS_URL="$URL" VEJAS_STREAM=TOWE VEJAS_SUBJECT_ROOT=vxo \
    VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS=2 "$@" "$BIN" >> "$WORK/rt.log" 2>&1 &
  RT_PID=$!
  local deadline=$((SECONDS+30))
  until curl -sf -o /dev/null "$API/healthz"; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "the runtime never answered: $(tail -5 "$WORK/rt.log")"; exit 1; }
    sleep 0.05
  done
}
stop_rt() { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; RT_PID=""; }
eventually() { # seconds command...: true once the command is, false after the seconds
  local deadline=$((SECONDS+$1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
# of the durable of flow $1: a field of its consumer
consumer() { n consumer info TOWE "flow_$1" -j 2>/dev/null | python3 -c "import json,sys; print(json.load(sys.stdin).get('$2', 0))"; }
is() { [ "$(consumer "$1" "$2")" = "$3" ]; }
says() { curl -s "$API/topology" | python3 -c "
import json,sys
d=json.load(sys.stdin)
print(next((u.get('$2') or '' for u in d.get('flows', d.get('units', [])) if u.get('name')=='flow:$1'), ''))"; }
last_error() { says "$1" last_error; }
out() { wc -l < "$WORK/out.txt"; }
# the payloads of the letters of flow $1 that hold $2, one a line, as the queue holds them
letters() { curl -s "$API/dlq?limit=1000" | python3 -c "
import json,sys
ls=[l for l in json.load(sys.stdin)['dead_letters'] if l.get('unit')=='flow:$1' and '$2' in str(l.get('payload'))]
for l in sorted(ls, key=lambda l: l['seq']): print(l['payload'])"; }
count() { [ "$(letters "$1" "$2" | wc -l)" = "$3" ]; }
# whether the letters of flow plain holding $1 are $1 1 to $1 $2, each once
each() { [ "$(letters plain "$1 " | sort)" = "$(for i in $(seq 1 "$2"); do echo "$1 $i"; done | sort)" ]; }

start_rt
( timeout 600 "$NATS" -s "$URL" sub vxo.out --raw > "$WORK/out.txt" 2>/dev/null ) & SUB_PIDS+=($!)
sleep 1

echo "O1 the flow goes on past them"
for i in $(seq 1 100); do
  pub vxo.in "{\"id\":$i}"
  [ $((i % 10)) = 0 ] && pub vxo.in "one $((i / 10))"
done
all_out() { [ "$(out)" -ge "$1" ]; }
eventually 20 all_out 100 && ok "the 100 that pass are out while the queue refuses" || bad "$(out) of 100 are out"
sleep 6
is plain num_ack_pending 10 && is plain num_redelivered 0 \
  && ok "10 wait in hand, past three ack waits, none delivered again" \
  || bad "pending $(consumer plain num_ack_pending), redelivered $(consumer plain num_redelivered)"
last_error plain | matches -E 'bad json: .*, and the dead-letter queue TOWE_DLQ refuses its letter: .*; tried again in [0-9]+ s, 10 wait' \
  && ok "last_error says it" || bad "last_error: $(last_error plain)"
[ "$(grep -c 'flow:plain.*refuses its letter' "$WORK/rt.log")" = 1 ] && ok "said once" \
  || bad "said $(grep -c 'flow:plain.*refuses its letter' "$WORK/rt.log") times"
accept
eventually 35 count plain "one " 10 && each one 10 && ok "then each is a letter" || bad "letters: $(letters plain one)"
eventually 5 is plain num_ack_pending 0 && ! last_error plain | matches -F 'refuses its letter' && ok "acked, and last_error says it no more" \
  || bad "pending $(consumer plain num_ack_pending), last_error: $(last_error plain)"

echo "O2 the bound"
refuse
for i in $(seq 1 80); do pub vxo.in "two $i"; done
eventually 20 is plain num_ack_pending 64
sleep 3
is plain num_ack_pending 64 && is plain num_pending 16 && ok "64 are kept, and the flow asks for no more" \
  || bad "pending $(consumer plain num_ack_pending), not delivered $(consumer plain num_pending)"
accept
eventually 40 count plain "two " 80 && ok "then all 80 are letters, once each" || bad "$(letters plain 'two ' | wc -l) letters"

echo "O3 a stop with 10 kept"
refuse
for i in $(seq 1 10); do pub vxo.in "three $i"; done
eventually 20 is plain num_ack_pending 10
stop_rt
accept
start_rt
eventually 20 count plain "three " 10 && sleep 3 && count plain "three " 10 && ok "each is a letter after the next start, once" \
  || bad "$(letters plain 'three ' | wc -l) letters"
eventually 5 is plain num_ack_pending 0 && ok "and acked" || bad "pending $(consumer plain num_ack_pending)"

echo "O4 an emit refused for good, and deliveries spent"
n stream edit TOWE --max-msg-size 2000 -f > /dev/null 2>&1
refuse
pub vxo.big "{\"t\":\"$(printf 'x%.0s' $(seq 1 800))\"}"
pub vxo.spent '{"id":7}'
kept() { last_error "$1" | matches -F 'refuses its letter'; }
eventually 20 kept big && ok "the refused emit's letter waits in hand" || bad "last_error: $(last_error big)"
eventually 40 kept spent && ok "the spent message's letter waits in hand" || bad "last_error: $(last_error spent)"
sleep 3
is big num_redelivered 0 && ok "neither is run again" || bad "redelivered $(consumer big num_redelivered)"
accept
eventually 40 count big x 1 && ok "a letter for the refused emit" || bad "letters of big: $(letters big x | wc -l)"
eventually 40 count spent 7 1 && ok "a letter for the spent message" || bad "letters of spent: $(letters spent 7)"

echo "O5 a queue with a limit of its own"
n stream edit TOWE_DLQ --max-msg-size 900 -f > /dev/null 2>&1
pub vxo.in "five large $(printf 'x%.0s' $(seq 1 1500))"
n pub vxo.in "five with headers" -H "X-Large:$(printf 'v%.0s' $(seq 1 1500))" > /dev/null 2>&1
for i in $(seq 1 10); do pub vxo.in "five $i"; done
eventually 15 count plain "five " 12 && ok "12 letters" || bad "$(letters plain 'five ' | wc -l) letters, last_error: $(last_error plain)"
is_cut() { curl -s "$API/dlq?limit=1000" | python3 -c "
import json,sys
ls=[l for l in json.load(sys.stdin)['dead_letters'] if str(l.get('payload')).startswith('$1')]
sys.exit(0 if len(ls)==1 and ls[0].get('cut') is True and len(ls[0]['payload']) $2 else 1)"; }
is_cut "five large xxx" "in range(100, 900)" && ok "the large message's holds its beginning, and says that it is cut" || bad "$(letters plain 'five large')"
# as it is shown, a cut letter's payload may end with the mark of a cut
is_cut "five with headers" "in (17, 18)" && ok "the one with large headers holds its payload" || bad "$(letters plain 'five with')"
n stream edit TOWE_DLQ --max-msg-size=-1 -f > /dev/null 2>&1

echo "O6 a flow that holds writes them"
stop_rt
start_rt VEJAS_TEST_PANIC_RUN=BOOM
refuse
for i in 1 2 3 4; do pub vxo.in "{\"id\":\"BOOM $i\"}"; done
held() { says plain status | matches '^held'; }
eventually 60 held && ok "the flow holds the fourth" || bad "status $(says plain status), last_error: $(last_error plain)"
count plain "BOOM " 0 && ok "with no letter written" || bad "letters: $(letters plain 'BOOM ')"
accept
eventually 35 count plain "BOOM " 3 && held && ok "then the three are letters, and it holds" \
  || bad "letters: $(letters plain 'BOOM '), status $(says plain status)"
eventually 5 is plain num_ack_pending 1 && ok "their messages acked" || bad "pending $(consumer plain num_ack_pending)"

[ "$fail" = 0 ] && echo "OK" || { echo "FAILED"; grep -v '^$' "$WORK/rt.log" | tail -30; }
exit "$fail"
