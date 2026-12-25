#!/bin/bash
# The runs of a flow's message are counted, not its deliveries (ADR-0015).
#
#   R1 nothing kept  an order that passes at its first delivery makes no
#                    bucket of runs
#   R2 ends the process  the runtime is killed (kill -9) during the call of
#                    order "stuck", at each of its starts: after the first run
#                    and five marked ones it is a dead letter, not run again,
#                    with attempts 5; the orders behind it are out once each,
#                    and its mark is gone
#   R3 never ran     a service that allows two attempts, and a reload just
#                    before the message: two calls, and a letter with
#                    attempts 2
#   R4 memory        the bucket of a flow's `remember` is removed under the
#                    running flow: the next message is new to `seen`, its copy
#                    is not
#   R5 window        the stream the runtime made drops copies for two minutes,
#                    with an ack wait of 2 s
#   R6 a hold        while a message is held for a system that is down, the
#                    runtime is killed (kill -9) six times, then the bus is
#                    away for longer than the ack wait: the flow holds it
#                    again each time, writes no letter, and it is out once
#                    when the system answers
#   R7 not JSON      a message that was delivered before and is not JSON: a
#                    letter with attempts 1
#
# Throwaway nats(-js)+runtime+system on their own ports; teardown by captured
# PID.
#   VEJAS_BIN=core/target/release/vejas-runtime e2e/flow-runs.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${VEJAS_BIN:-core/target/release/vejas-runtime}"
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path core/Cargo.toml" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
NATS_P="${NATS_P:-4341}"; HTTP_P="${HTTP_P:-8741}"; SYS_P="${SYS_P:-8742}"
ports_free "$NATS_P" "$HTTP_P" "$SYS_P" || exit 1
URL="nats://127.0.0.1:$NATS_P"
API="http://127.0.0.1:$HTTP_P"
WORK="$(mktemp -d)"
ROOT="$WORK/root"; mkdir -p "$ROOT/flows" "$ROOT/services"
CALLS="$WORK/calls"; : > "$CALLS"
NATS_PID=""; RT_PID=""; SYS_PID=""
fail=0
ok()   { echo "  ✓ $1"; }
bad()  { echo "  ✗ $1"; fail=1; }
cleanup() {
  local pid
  for pid in "$RT_PID" "$SYS_PID" "$NATS_PID"; do
    [ -n "$pid" ] && { kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; }
  done
  [ "$fail" = 0 ] || tail -30 "$WORK/rt.log"
  rm -rf "$WORK"
}
trap cleanup EXIT

# the system: /pay/stuck answers after a minute, /busy/* answers 503, and so
# does /down/* while the file $DOWN is there
DOWN="$WORK/down"
python3 - "$SYS_P" "$CALLS" "$DOWN" <<'PY' &
import os, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
class H(BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("content-length") or 0))
        with open(sys.argv[2], "a") as f:
            f.write(self.path + "\n")
        if self.path == "/pay/stuck":
            time.sleep(60)
        down = self.path.startswith("/down") and os.path.exists(sys.argv[3])
        self.send_response(503 if down or self.path.startswith("/busy") else 200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", "2")
        self.end_headers()
        self.wfile.write(b"{}")
    def log_message(self, *a):
        pass
ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
PY
SYS_PID=$!

service() { # NAME PATH SETTINGS
  printf 'driver "http-rpc"\nMETHOD = "POST"\nURL = "http://127.0.0.1:%s/%s/{id}"\nTIMEOUT_MS = 90000\n%b' "$SYS_P" "$2" "$3" > "$ROOT/services/$1.vjs"
}
service pay pay ''
service busy busy 'ATTEMPTS = 2\nDELAY_MS = 100\nWHEN_DOWN = "dead-letter"\n'
service down down 'ATTEMPTS = 2\nDELAY_MS = 100\nPROBE_MAX_MS = 500\n'
printf 'source "vxr.ship"\nr = invoke down(id: id)\nemit "vxr.shipped", {id: id}\n' > "$ROOT/flows/ship.vjs"
printf 'source "vxr.orders"\nr = invoke pay(id: id)\nemit "vxr.paid", {id: id}\n' > "$ROOT/flows/pay.vjs"
printf '# 0\nsource "vxr.quotes"\nr = invoke busy(id: id)\nemit "vxr.quoted", {id: id}\n' > "$ROOT/flows/quote.vjs"
printf 'source "vxr.in"\nif seen(key):\n  emit "vxr.again", {key: key}\nelse:\n  emit "vxr.new", {key: key}\n  remember key for "1h"\nend\n' > "$ROOT/flows/once.vjs"

start_nats() {
  "$NATSD" -js -sd "$WORK/js" -a 127.0.0.1 -p "$NATS_P" > /dev/null 2>&1 & NATS_PID=$!
  sleep 0.5
}
start_rt() {
  env VEJAS_ROOT="$ROOT" NATS_URL="$URL" VEJAS_STREAM=TRUNS VEJAS_SUBJECT_ROOT=vxr \
    VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS=2 "$BIN" >> "$WORK/rt.log" 2>&1 &
  RT_PID=$!
  local deadline=$((SECONDS+30))
  until curl -sf -o /dev/null "$API/healthz"; do
    [ "$SECONDS" -ge "$deadline" ] && { echo "the runtime never answered"; exit 1; }
    sleep 0.05
  done
}
kill_rt() { kill -9 "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; RT_PID=""; }
pub() { "$NATS" -s "$URL" pub "$1" "$2" > /dev/null 2>&1; }
ask() { "$NATS" -s "$URL" req "\$JS.API.$1" "${2:-}" --raw 2>/dev/null; }
eventually() { # seconds command...
  local deadline=$((SECONDS+$1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
# stored SUBJECT: how many messages the stream holds on it
stored() {
  ask STREAM.INFO.TRUNS "{\"subjects_filter\":\"$1\"}" | python3 -c '
import json, sys
print(sum(json.load(sys.stdin)["state"].get("subjects", {}).values()))'
}
is_stored() { [ "$(stored "$1")" = "$2" ]; }
called() { grep -cx "$1" "$CALLS"; }
is_called() { [ "$(called "$1")" -ge "$2" ]; }
there() { ask "STREAM.INFO.$1" | matches -F '"created"'; }
# letter UNIT: "attempts error" of each of the unit's dead letters
letter() {
  curl -s "$API/dlq" | python3 -c '
import json, sys
for l in json.load(sys.stdin)["dead_letters"]:
    if l.get("unit") == sys.argv[1]:
        print(l["attempts"], l["last_error"])' "$1"
}
has_letter() { [ -n "$(letter "$1")" ]; }

start_nats

echo "R1 nothing kept"
start_rt
eventually 30 there TRUNS || bad "no stream"
pub vxr.orders '{"id":"first"}'
eventually 30 is_stored vxr.paid 1 && ok "an order passes" || bad "the first order is not out"
there KV_TRUNS_RUNS && bad "a bucket of runs for a message that passed" || ok "no bucket of runs"

echo "R5 window"
ask STREAM.INFO.TRUNS | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin)["config"]["duplicate_window"] == 120*10**9 else 1)' \
  && ok "the stream drops copies for two minutes" || bad "the duplicate window"

echo "R3 never ran"
printf '# 1\nsource "vxr.quotes"\nr = invoke busy(id: id)\nemit "vxr.quoted", {id: id}\n' > "$ROOT/flows/quote.vjs"
curl -s -X POST -o /dev/null "$API/reload"
pub vxr.quotes '{"id":"q"}'
eventually 40 has_letter flow:quote || bad "no letter for the quote"
[ "$(called /busy/q)" = 2 ] && ok "two calls" || bad "$(called /busy/q) calls"
letter flow:quote | matches '^2 ' && ok "attempts 2" || bad "letter: $(letter flow:quote)"

echo "R4 memory"
pub vxr.in '{"key":"a"}'
eventually 30 is_stored vxr.new 1 || bad "a is not out"
SEEN="$(ask STREAM.NAMES | python3 -c 'import json,sys; print(next(n for n in json.load(sys.stdin)["streams"] if n.startswith("KV_TRUNS_SEEN_")))')"
ask "STREAM.DELETE.$SEEN" > /dev/null
pub vxr.in '{"key":"b"}'
eventually 30 is_stored vxr.new 2 && ok "a message passes once the bucket is removed" || bad "b is not out"
pub vxr.in '{"key":"b"}'
eventually 30 is_stored vxr.again 1 && ok "its copy is seen" || bad "the copy of b is not seen"
[ -z "$(letter flow:once)" ] && ok "no letter" || bad "letter: $(letter flow:once)"

echo "R2 ends the process"
pub vxr.orders '{"id":"stuck"}'
pub vxr.orders '{"id":"second"}'
pub vxr.orders '{"id":"third"}'
for run in 1 2 3 4 5 6; do
  [ -n "$RT_PID" ] || start_rt
  eventually 60 is_called /pay/stuck "$run" || bad "no run $run"
  kill_rt
done
# the runtime is down: the queue still holds the quote's letter alone
ask STREAM.INFO.TRUNS_DLQ | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin)["state"]["messages"] == 1 else 1)' \
  || bad "a letter before the sixth run ended"
start_rt
eventually 60 has_letter flow:pay && ok "a dead letter" || bad "no letter"
letter flow:pay | matches -F '5 at least 5 runs of it began, and the last did not end' && letter flow:pay | matches -F 'look for its output before you replay it' && ok "it says what is known" || bad "letter: $(letter flow:pay)"
eventually 30 is_stored vxr.paid 3 && ok "the orders behind it are out" || bad "paid: $(stored vxr.paid)"
[ "$(called /pay/stuck)" = 6 ] && ok "not run again" || bad "$(called /pay/stuck) runs"
[ "$(called /pay/second)" = 1 ] && [ "$(called /pay/third)" = 1 ] && ok "once each" || bad "second or third ran twice"
no_mark() { "$NATS" -s "$URL" kv ls TRUNS_RUNS 2>&1 | matches -F 'No keys found'; }
eventually 10 no_mark && ok "its mark is gone" || bad "a mark stays: $("$NATS" -s "$URL" kv ls TRUNS_RUNS 2>&1)"

echo "R6 a hold"
# the status of a flow, as /topology says it
status() {
  curl -s -m 5 "$API/topology" | python3 -c '
import json, sys
print(next(f["status"] for f in json.load(sys.stdin)["flows"] if f["name"] == sys.argv[1]))' "$1"
}
is_status() { [ "$(status "$1")" = "$2" ]; }
: > "$DOWN"
pub vxr.ship '{"id":"parcel"}'
eventually 30 is_status flow:ship held && ok "held" || bad "ship: $(status flow:ship)"
held=0
for _ in 1 2 3 4 5 6; do
  kill_rt
  start_rt
  eventually 30 is_status flow:ship held && held=$((held+1))
done
[ "$held" = 6 ] && ok "held again after each of six kills" || bad "held after $held kills of 6"
[ -z "$(letter flow:ship)" ] && ok "no letter during the hold" || bad "letter: $(letter flow:ship)"
kill "$NATS_PID"; wait "$NATS_PID" 2>/dev/null
sleep 3
start_nats
eventually 30 is_status flow:ship held && ok "held again once the bus is back" || bad "ship: $(status flow:ship)"
rm "$DOWN"
eventually 30 is_stored vxr.shipped 1 && ok "out once the system answers" || bad "shipped: $(stored vxr.shipped)"
[ -z "$(letter flow:ship)" ] && ok "no letter" || bad "letter: $(letter flow:ship)"

echo "R7 not JSON"
kill_rt
pub vxr.in 'not json'
# a delivery that no run followed
"$NATS" -s "$URL" consumer next TRUNS flow_once --no-ack > /dev/null 2>&1 || bad "not delivered"
start_rt
eventually 30 has_letter flow:once || bad "no letter"
letter flow:once | matches '^1 bad json' && ok "attempts 1" || bad "letter: $(letter flow:once)"

[ "$fail" = 0 ] && echo "PASS flow-runs" || echo "FAIL flow-runs"
exit "$fail"
