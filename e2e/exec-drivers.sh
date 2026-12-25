#!/bin/bash
# What the exec drivers hand over. A source with offsets whose stream is full
# is stopped with SIGTERM: once there is room again and the runtime is back,
# each record is on the bus, once and in order. Ten callers of an exec-rpc
# program that also prints lines of its own each get their own answer. A
# reload in the middle: each caller that waits is told.
#   e2e/exec-drivers.sh         (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/exec-drivers.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }

S=$(mktemp -d)
NP=""; RT=""
trap '{ [ -n "$RT" ] && kill "$RT" && wait "$RT"; [ -n "$NP" ] && kill "$NP"; wait; } 2>/dev/null; rm -rf "$S"' EXIT
FAILED=0
ok() { echo "  ok: $*"; }
ko() { echo "  FAIL: $*"; FAILED=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

NPORT=${NATS_PORT:-$(free_port)}; PORT=${HTTP_PORT:-$(free_port)}
ports_free "$NPORT" "$PORT" || exit 1
URL="nats://127.0.0.1:$NPORT"
nats-server -js -sd "$S/nats" -a 127.0.0.1 -p "$NPORT" > "$S/nats.out" 2>&1 & NP=$!
for _ in $(seq 100); do nats -s "$URL" server check connection > /dev/null 2>&1 && break; sleep 0.1; done

C=$S/root/connectors
mkdir -p "$C"
start() {
  NATS_URL="$URL" VEJAS_ROOT="$S/root" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 150); do
    curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:$PORT/healthz" && return 0
    sleep 0.1
  done
  ko "the runtime never came up: $(tail -3 "$S/rt.log")"; exit 1
}
reload() { curl -sf --max-time 10 -o /dev/null -X POST "http://127.0.0.1:$PORT/reload" || ko "POST /reload failed"; }
held() { nats -s "$URL" stream info VEJAS --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["messages"])'; }
holds() { # count: the stream holds that many messages within 8 s
  for _ in $(seq 80); do [ "$(held)" = "$1" ] && return 0; sleep 0.1; done
  return 1
}

echo "== a source with offsets, a full stream, SIGTERM, room again"
cat > "$S/count.py" <<'PY'
import json, os, time
for i in range(int(os.environ["OFFSET"]), 40):
    print(json.dumps({"offset": i, "i": i}), flush=True)
    time.sleep(0.03)
time.sleep(60)
PY
# the stream is there before the runtime, with room for 10 messages
nats -s "$URL" stream add VEJAS --subjects 'vx.>' --max-msgs=10 --discard=new --defaults > /dev/null || ko "the stream was not made"
start
printf '# connector: count\ndriver "exec-stream-source"\nCMD = "exec python3 %s"\nSUBJECT = "vx.count"\nOFFSET_KV = "count"\nOFFSET_START = "0"\n' "$S/count.py" > "$C/count.vjs"
reload
holds 10 || ko "the stream holds $(held) messages, not the 10 it has room for"
sleep 1
kill "$RT"; wait "$RT" 2>/dev/null; RT=""
nats -s "$URL" stream edit VEJAS --max-msgs=-1 --discard=old -f > /dev/null 2>&1 || ko "the stream was not unbounded"
start
holds 40 || ko "the stream holds $(held) messages, not 40"
for seq in $(seq "$(held)"); do
  nats -s "$URL" req '$JS.API.STREAM.MSG.GET.VEJAS' "{\"seq\":$seq}" --raw 2>/dev/null; echo
done > "$S/stored"
GOT=$(python3 -c '
import base64, json, sys
got = [json.loads(base64.b64decode(json.loads(line)["message"]["data"]))["i"] for line in open(sys.argv[1]) if line.strip()]
print("all" if got == list(range(40)) else got)' "$S/stored")
[ "$GOT" = all ] && ok "the 40 records are on the bus, once each and in order" || ko "on the bus: $GOT"
rm "$C/count.vjs"; reload

# one that logs on its standard output between its answers
cat > "$S/rpc.py" <<'PY'
import json, sys, time
print('{"ready": true}')
for n in range(50):
    print("loading table", n)
sys.stdout.flush()
for line in sys.stdin:
    request = json.loads(line)
    time.sleep(request.get("wait", 0))
    sys.stdout.write(json.dumps({"id": request["id"]}) + "\nserved one\nand logged it\n")
    sys.stdout.flush()
PY
rpc() { # timeout in ms
  printf '# connector: rpc\ndriver "exec-rpc"\nCMD = "exec python3 %s"\nREQUEST_SUBJECT = "vxrpc.e2e"\nTIMEOUT_MS = %s\n' "$S/rpc.py" "$1" > "$C/rpc.vjs"
  reload
}
serving() {
  for _ in $(seq 80); do grep -q 'serving vxrpc.e2e' "$S/rt.log" && return 0; sleep 0.1; done
  ko "exec-rpc never served: $(tail -3 "$S/rt.log")"
}
ask() { # count, seconds the program takes for each: all at once, in the background
  CALLERS=()
  for i in $(seq "$1"); do
    nats -s "$URL" req vxrpc.e2e "{\"id\":$i,\"wait\":$2}" --raw --timeout 8s > "$S/answer$i" 2>/dev/null & CALLERS+=($!)
  done
}

echo "== ten callers, a program that prints lines of its own"
rpc 5000
serving
ask 10 0
wait "${CALLERS[@]}" 2>/dev/null
OWN=0
for i in $(seq 10); do matches -E "\"id\": ?$i\}" < "$S/answer$i" && OWN=$((OWN + 1)); done
[ "$OWN" = 10 ] && ok "each of the 10 callers has its own answer" || ko "$OWN callers of 10 have their own answer; the first got: $(head -c 200 "$S/answer1")"

echo "== a reload while callers wait"
ask 6 0.5
sleep 0.8
rpc 6000
wait "${CALLERS[@]}" 2>/dev/null
TOLD=0; REFUSED=0
for i in $(seq 6); do
  if matches -E "\"id\": ?$i\}" < "$S/answer$i"; then TOLD=$((TOLD + 1))
  elif matches '"error"' < "$S/answer$i"; then TOLD=$((TOLD + 1)); REFUSED=$((REFUSED + 1)); fi
done
[ "$TOLD" = 6 ] && [ "$REFUSED" -gt 0 ] && ok "each of the 6 callers is told, $REFUSED of them by an error" \
  || ko "$TOLD callers of 6 were told, $REFUSED by an error"

echo
if [ "$FAILED" = 0 ]; then
  echo "PASS: the exec drivers hand over what they were given"
else
  echo "--- the runtime's log"; tail -20 "$S/rt.log"
  echo "FAIL"; exit 1
fi
