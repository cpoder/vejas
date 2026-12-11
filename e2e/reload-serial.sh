#!/bin/bash
# One reload runs at a time, and one supervisor runs a unit. The reloads asked
# while one runs wait for it, then run as one; a unit whose file changed
# starts once the run it replaces has stopped. The script counts the threads
# named after its flows: a unit's supervisor runs on a thread of its own,
# named after the unit.
#
#   R1 a burst    F new flows, then N reloads asked at once: each is answered
#                 with the F units, and F supervisors run, one a flow
#   R2 an edit    one flow edited, then N reloads at once: one supervisor runs
#                 it, and every message it takes after runs the new code
#   R3 a removal  every file removed, then one reload: no supervisor is left
#
# Throwaway nats(-js)+runtime on ports the system picks; teardown by PID.
#   e2e/reload-serial.sh             (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/reload-serial.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$NATSD" ] && [ -x "$NATS" ] || { echo "need nats-server and nats on PATH or in ~/.local/bin" >&2; exit 1; }
F="${F:-200}"; N="${N:-8}"

S=$(mktemp -d)
NP=""; RT=""; SUB=""
cleanup() {
  [ -n "$SUB" ] && { kill "$SUB" 2>/dev/null; wait "$SUB" 2>/dev/null; }
  [ -n "$RT" ] && { kill "$RT" 2>/dev/null; wait "$RT" 2>/dev/null; }
  [ -n "$NP" ] && { kill "$NP" 2>/dev/null; wait "$NP" 2>/dev/null; }
  rm -rf "$S"
}
trap cleanup EXIT
FAILED=0
ok() { echo "  ok: $*"; }
ko() { echo "  FAIL: $*"; FAILED=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

"$NATSD" -js -sd "$S/nats" -a 127.0.0.1 -p -1 > "$S/nats.out" 2>&1 & NP=$!
for _ in $(seq 100); do
  NPORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats.out" | grep -o '[0-9]*$')
  [ -n "$NPORT" ] && break
  sleep 0.1
done
[ -n "${NPORT:-}" ] || { echo "nats-server never said its port"; exit 1; }
URL="nats://127.0.0.1:$NPORT"

FLOWS="$S/root/flows"
mkdir -p "$FLOWS"
PORT=$(free_port)
API="http://127.0.0.1:$PORT"
env NATS_URL="$URL" VEJAS_ROOT="$S/root" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" \
  VEJAS_STREAM=TRELOAD VEJAS_SUBJECT_ROOT=vxr VEJAS_TRACES=off \
  "$BIN" > "$S/rt.out" 2>> "$S/rt.log" &
RT=$!
for _ in $(seq 150); do
  curl -sf --max-time 2 -o /dev/null "$API/healthz" && break
  sleep 0.1
done
curl -sf --max-time 2 -o /dev/null "$API/healthz" || { ko "the runtime never came up: $(tail -3 "$S/rt.log")"; exit 1; }

# supervisors [NAME]: the runtime's threads named after a flow of this script,
# or after flow NAME
supervisors() {
  local want="${1:-}" n=0 comm task
  for task in /proc/"$RT"/task/*; do
    comm=$(cat "$task/comm" 2>/dev/null) || continue
    if [ -n "$want" ]; then
      [ "$comm" = "flow:$want" ] && n=$((n + 1))
    elif [[ "$comm" =~ ^flow:r[0-9]+$ ]]; then
      n=$((n + 1))
    fi
  done
  echo "$n"
}
# burst: N reloads asked at once, from a barrier; each answer on a line of
# $S/answers, as "status body"
burst() {
  python3 -I - "$API" "$N" > "$S/answers" <<'PY'
import sys, threading, urllib.request
api, n = sys.argv[1], int(sys.argv[2])
gate = threading.Barrier(n)
answers = []
def ask():
    gate.wait()
    try:
        r = urllib.request.urlopen(urllib.request.Request(api + "/reload", method="POST"), timeout=120)
        answers.append(f"{r.status} {r.read().decode()}")
    except Exception as e:
        answers.append(f"error {e}")
threads = [threading.Thread(target=ask) for _ in range(n)]
[t.start() for t in threads]
[t.join() for t in threads]
print("\n".join(answers))
PY
}
# eventually SECONDS COMMAND...: true once the command is
eventually() {
  local deadline=$((SECONDS + $1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
is() { [ "$("${@:2}")" = "$1" ]; }

echo "== R1: $F new flows, then $N reloads at once"
for i in $(seq 1 "$F"); do
  printf 'source "vxr.in.%s"\nemit "vxr.out", {n: 1}\n' "$i" > "$FLOWS/r$i.vjs"
done
burst
ANSWERED=$(grep -c "^200 {\"started\":[0-9]*,\"stopped\":0,\"total\":$F}$" "$S/answers")
if [ "$ANSWERED" = "$N" ]; then
  ok "each of the $N reloads is answered, with the $F units"
else
  ko "$ANSWERED of $N reloads answered with the $F units: $(sort "$S/answers" | uniq -c | tr '\n' ' ')"
fi
sleep 2
COUNT=$(supervisors)
[ "$COUNT" = "$F" ] && ok "$F supervisors run, one a flow" || ko "$COUNT supervisors run for $F flows"
LISTED=$(curl -s "$API/topology" | python3 -I -c 'import json, sys; print(sum(1 for u in json.load(sys.stdin)["flows"] if u["name"].startswith("flow:r")))')
[ "$LISTED" = "$F" ] && ok "the topology lists the $F flows" || ko "the topology lists $LISTED flows"

echo "== R2: flow r1 edited, then $N reloads at once"
printf 'source "vxr.in.1"\nemit "vxr.out", {n: 2}\n' > "$FLOWS/r1.vjs"
burst
ANSWERED=$(grep -c "^200 " "$S/answers")
[ "$ANSWERED" = "$N" ] && ok "each of the $N reloads is answered" || ko "$ANSWERED of $N reloads answered: $(sort "$S/answers" | uniq -c | tr '\n' ' ')"
eventually 10 is 1 supervisors r1 && ok "one supervisor runs r1" || ko "$(supervisors r1) supervisors run r1"
COUNT=$(supervisors)
[ "$COUNT" = "$F" ] && ok "$F supervisors run in all" || ko "$COUNT supervisors run for $F flows"
# the run replaced may have left a pull asked ahead: it expires within a second
sleep 2
( timeout 60 "$NATS" -s "$URL" sub vxr.out --raw > "$S/out" 2>/dev/null ) & SUB=$!
sleep 0.5
for i in $(seq 1 40); do "$NATS" -s "$URL" pub vxr.in.1 "{\"i\": $i}" > /dev/null 2>&1; done
outputs() { grep -c '"n"' "$S/out"; }
eventually 30 is 40 outputs || true
NEW=$(grep -c '"n": *2' "$S/out"); OLD=$(grep -c '"n": *1' "$S/out")
if [ "$NEW" = 40 ] && [ "$OLD" = 0 ]; then
  ok "the 40 messages ran the new code"
else
  ko "of 40 messages, $NEW ran the new code and $OLD the code before the edit"
fi
kill "$SUB" 2>/dev/null; wait "$SUB" 2>/dev/null; SUB=""

echo "== R3: every file removed, then one reload"
rm -f "$FLOWS"/r*.vjs
curl -sf --max-time 120 -o /dev/null -X POST "$API/reload" || ko "POST /reload failed"
eventually 15 is 0 supervisors && ok "no supervisor is left" || ko "$(supervisors) supervisors are left"

echo
if [ "$FAILED" = 0 ]; then
  echo "PASS: one reload runs at a time, and one supervisor runs a unit"
else
  echo "--- the runtime's log"; tail -20 "$S/rt.log"
  echo "FAIL"; exit 1
fi
