#!/bin/bash
# A request of the panel and API server that fails ends that request alone.
# Two things meet here. A dead letter whose text holds more credential pairs
# than the masks read one by one, the last one empty at its very end, is shown
# by GET /dlq and read again by a time travel: its text is masked and the
# request answers 200. A TE header whose weights are not numbers is ignored:
# the answer is written as without it, and the runtime keeps serving.
# On a build with the test-faults feature (e2e/detect-poison.sh's), a request
# made to fail where the test says is answered 500, counted in
# vejas_http_requests_failed_total and given one line in the log, and the
# marks an api flow's run held are given back: the next request with the same
# key runs. A run made to fail once its emits are stored keeps its marks: the
# next request with the same key reads as seen, and nothing is emitted twice.
#   e2e/http-contained.sh            (BIN or VEJAS_BIN=path/to/vejas-runtime for another build)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-${VEJAS_BIN:-$PWD/core/target/release/vejas-runtime}}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
cleanup(){ kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"; }
trap cleanup EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

NP_PORT=4308; PORT=8775; H="http://127.0.0.1:$PORT"
ports_free "$NP_PORT" "$PORT" || exit 1

# a TE header of 26 weights, four of them not numbers
TE='x0;q=1.0, x1;q=0.5, x2;q=0.9, x3;q=0.9, x4;q=0.1, x5;q=0.1, x6;q=0.9, x7;q=0.5, x8;q=0.5, x9;q=NaN, x10;q=0.5, x11;q=1.0, x12;q=0.1, x13;q=0.1, x14;q=0.9, x15;q=1.0, x16;q=1.0, x17;q=NaN, x18;q=1.0, x19;q=1.0, x20;q=NaN, x21;q=0.1, x22;q=0.9, x23;q=NaN, x24;q=0.5, x25;q=0.9'

mkdir -p "$R/flows"
cat > "$R/flows/tr.vjs" <<'V'
# flow: tr
source "vx.hc.in"
emit "vx.hc.out", {n: 1}
V
cat > "$R/flows/once.vjs" <<'V'
# flow: once
api "POST /once"
if seen(event.key):
    respond 200, {duplicate: true}
else:
    emit "vx.hc.taken", {key: event.key}
    remember event.key for "1h"
    respond 202, {duplicate: false}
end
V

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $NP_PORT > /dev/null 2>&1 & NP=$!
sleep 0.5
start_runtime(){ # extra env assignments, then the runtime
  : > "$S/rt.log"
  env NATS_URL=nats://127.0.0.1:$NP_PORT VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$PORT "$@" "$BIN" >> "$S/rt.log" 2>&1 &
  RT=$!
  for _ in $(seq 1 150); do curl -sf -o /dev/null "$H/healthz" && break; sleep 0.1; done
  kill -0 $RT 2>/dev/null && matches -F "panel + monitoring on http://127.0.0.1:$PORT" < "$S/rt.log" \
    || { echo "the runtime did not bind $PORT"; cat "$S/rt.log"; exit 1; }
}
stop_runtime(){ kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""; }
alive(){ kill -0 $RT 2>/dev/null; }
code(){ curl -s -m 30 -o "$S/body" -w '%{http_code}' "$@"; }
counter(){ curl -s -m 5 "$H/metrics" | awk -v n="$1" '$1 == n {print $2}'; }
# stored SUBJECT: how many messages the stream VEJAS holds on SUBJECT
stored(){ python3 - "$NP_PORT" "$1" <<'PY'
import json, socket, sys
port, subject = int(sys.argv[1]), sys.argv[2]
s = socket.create_connection(("127.0.0.1", port), timeout=10)
f = s.makefile("rb")
f.readline()
ask = json.dumps({"subjects_filter": subject}).encode()
s.sendall(b'CONNECT {"verbose":false,"pedantic":false}\r\nSUB _INBOX.stored 1\r\n'
          + b"PUB $JS.API.STREAM.INFO.VEJAS _INBOX.stored %d\r\n" % len(ask) + ask + b"\r\n")
while True:
    line = f.readline()
    if line.startswith(b"MSG"):
        info = json.loads(f.read(int(line.split()[-1])))
        print(info.get("state", {}).get("subjects", {}).get(subject, 0))
        break
    if line.startswith(b"PING"):
        s.sendall(b"PONG\r\n")
PY
}
# pub SUBJECT FILE: one message, its body read from FILE, over the plain protocol
pub(){ python3 - "$NP_PORT" "$1" "$2" <<'PY'
import socket, sys
port, subject, path = int(sys.argv[1]), sys.argv[2], sys.argv[3]
data = open(path, "rb").read()
s = socket.create_connection(("127.0.0.1", port), timeout=10)
f = s.makefile("rb")
f.readline()
s.sendall(b'CONNECT {"verbose":false,"pedantic":false}\r\n')
s.sendall(b"PUB %s %d\r\n" % (subject.encode(), len(data)) + data + b"\r\nPING\r\n")
while not f.readline().startswith(b"PONG"):
    pass
PY
}

start_runtime
# a credential pair past the 64 the masks read one by one, empty, at the end;
# one escape (%41), so that the text is read again with it read
python3 -c 'import sys; sys.stdout.write("%41" + " password=1" * 64 + " password=")' > "$S/text"
python3 -c 'import json, sys; sys.stdout.write(json.dumps({"a": open(sys.argv[1]).read()}))' "$S/text" > "$S/json"

echo "── a dead letter past the credential bound is shown, masked"
pub vx.hc.in "$S/text"
for _ in $(seq 1 100); do [ "$(counter 'vejas_dead_letters_total{unit="flow:tr"}')" = 1 ] && break; sleep 0.1; done
[ "$(counter 'vejas_dead_letters_total{unit="flow:tr"}')" = 1 ] && ok "flow:tr dead-lettered the text" || ko "no dead letter: $(tail -3 "$S/rt.log")"
C=$(code "$H/dlq")
[ "$C" = 200 ] && matches -F 'password=<masked>' < "$S/body" && ! matches -F 'password=1' < "$S/body" \
  && ok "GET /dlq: $C, the values masked" || ko "GET /dlq: $C $(head -c 300 "$S/body")"

echo "── a TE header whose weights are not numbers is ignored"
C=$(code -H "TE: $TE" "$H/healthz")
[ "$C" = 200 ] && [ "$(cat "$S/body")" = ok ] && ok "GET /healthz with it: $C" || ko "GET /healthz with it: $C"
C=$(code -H "TE: $TE" "$H/dlq")
[ "$C" = 200 ] && ok "GET /dlq with it: $C" || ko "GET /dlq with it: $C"
alive && ok "the runtime is still running" || ko "the runtime is gone"

echo "── a time travel reads the message again, with that TE header"
pub vx.hc.in "$S/json"
for _ in $(seq 1 100); do [ "$(counter 'vejas_events_processed_total{unit="flow:tr",result="ok"}')" = 1 ] && break; sleep 0.1; done
python3 - "$R/flows/tr.vjs" > "$S/tt.json" <<'PY'
import json, sys
src = open(sys.argv[1]).read()
print(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                  "params": {"name": "vejas_time_travel",
                             "arguments": {"file": "flows/tr.vjs", "candidate": src, "n": 20}}}))
PY
C=$(code -X POST -H 'Content-Type: application/json' -H "TE: $TE" --data-binary @"$S/tt.json" "$H/mcp")
[ "$C" = 200 ] && matches -F '\"events\":1' < "$S/body" && matches -F 'password=<masked>' < "$S/body" \
  && ! matches -F 'password=1' < "$S/body" && ok "vejas_time_travel: $C, the message read again, masked" \
  || ko "vejas_time_travel: $C $(head -c 300 "$S/body")"
alive && ok "the runtime is still running" || ko "the runtime is gone"
[ "$(counter vejas_http_requests_failed_total)" = 0 ] && ok "no request failed" || ko "failed requests: $(counter vejas_http_requests_failed_total)"
stop_runtime

if [ "$(grep -c -a VEJAS_TEST_FAIL_REQUEST "$BIN")" = 0 ]; then
  echo "── (this build has no test faults: the requests made to fail run on e2e/detect-poison.sh's build)"
else
  start_runtime VEJAS_TEST_FAIL_REQUEST=fail-here VEJAS_TEST_FAIL_API_FLOW=fail-here \
    VEJAS_TEST_FAIL_API_FLOW_EMITTED=after-emits VEJAS_HTTP_MAX_INFLIGHT=2

  echo "── a request that fails is answered 500, counted, and said once"
  C=$(code "$H/fail-here?token=s3cr3t-value")
  [ "$C" = 500 ] && ok "GET /fail-here: $C" || ko "GET /fail-here: $C"
  sleep 0.2
  LINES=$(grep -c 'GET /fail-here' "$S/rt.log")
  [ "$LINES" = 1 ] && matches -F '[vejas] GET /fail-here: the request failed at ' < "$S/rt.log" \
    && ok "one line: $(grep 'GET /fail-here' "$S/rt.log" | cut -c1-160)" || ko "$LINES lines: $(tail -5 "$S/rt.log")"
  ! matches -F 's3cr3t-value' < "$S/rt.log" && ok "the line holds no query" || ko "the query is in the log"
  ! matches -F "panicked at" < "$S/rt.log" && ok "nothing else said for it" || ko "more said: $(grep -A2 'panicked' "$S/rt.log" | head -3)"
  [ "$(counter vejas_http_requests_failed_total)" = 1 ] && ok "vejas_http_requests_failed_total 1" \
    || ko "vejas_http_requests_failed_total: $(counter vejas_http_requests_failed_total)"

  echo "── its slots come back, and a failing request with that TE header is 500 too"
  CODES=""
  for _ in $(seq 1 10); do CODES="$CODES $(code "$H/fail-here")"; done
  CODES="$CODES $(code -H "TE: $TE" "$H/fail-here")"
  [ "${CODES# }" = "500 500 500 500 500 500 500 500 500 500 500" ] && ok "11 more, each 500" || ko "codes:$CODES"
  [ "$(code "$H/healthz")" = 200 ] && ok "/healthz answers with 2 request slots after them" || ko "/healthz after them: the slots did not come back"
  [ "$(counter vejas_http_requests_failed_total)" = 12 ] && ok "vejas_http_requests_failed_total 12" \
    || ko "vejas_http_requests_failed_total: $(counter vejas_http_requests_failed_total)"
  alive && ok "the runtime is still running" || ko "the runtime is gone"

  echo "── an api flow's run that fails once its marks are held gives them back"
  post(){ curl -s -m 10 -w ' %{http_code}' -X POST -H 'Content-Type: application/json' -d "$1" "$H/api/once"; }
  A=$(post '{"key":"k1","x":"fail-here"}')
  B=$(post '{"key":"k1"}')
  D=$(post '{"key":"k1"}')
  [[ "$A" == *' 500' ]] && [ "$B" = '{"duplicate":false} 202' ] && [ "$D" = '{"duplicate":true} 200' ] \
    && ok "the failed run's key is not seen: $A, then $B, then $D" || ko "api: $A, then $B, then $D"

  echo "── an api flow's run that fails once its emits are stored keeps its marks"
  BEFORE=$(stored vx.hc.taken)
  A=$(post '{"key":"k2","x":"after-emits"}')
  B=$(post '{"key":"k2"}')
  EMITTED=$(( $(stored vx.hc.taken) - BEFORE ))
  [[ "$A" == *' 500' ]] && [ "$B" = '{"duplicate":true} 200' ] && [ "$EMITTED" = 1 ] \
    && ok "the request sent again reads as seen: $A, then $B, and one emit" \
    || ko "after its emits: $A, then $B, and $EMITTED emits"
  stop_runtime
fi

[ $fail -eq 0 ] && echo "A FAILED REQUEST ENDS ITSELF ALONE" || echo "HTTP CONTAINMENT REGRESSION — do not ship"
exit $fail
