#!/bin/bash
# The panel and API server keeps accepting connections when the runtime runs
# out of file descriptors. Each connection it serves takes two of them; with
# none left, the accept loop closes the connection it could not set up, or
# finds no connection to take, says so in the log at most once every 10 s, and
# waits a little before it accepts again: once descriptors are free, it
# serves. At start, the runtime raises its soft limit on open files to the
# hard one and says both, and a command it starts gets the soft limit it
# started with. With few descriptors, it serves no more connections than they
# hold, two each, once a reserve is kept for the rest of its work: a command
# it starts meanwhile has its descriptors.
#   e2e/http-accept.sh            (BIN=path/to/vejas-runtime for another build; needs prlimit)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-${VEJAS_BIN:-$PWD/core/target/release/vejas-runtime}}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
command -v prlimit > /dev/null || { echo "needs prlimit (util-linux)" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
cleanup(){ kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"; }
trap cleanup EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

NP_PORT=4309; PORT=8776; H="http://127.0.0.1:$PORT"
ports_free "$NP_PORT" "$PORT" || exit 1

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $NP_PORT > /dev/null 2>&1 & NP=$!
sleep 0.5
start_runtime(){ # the limit on open files, soft:hard, then extra env assignments
  local nofile=$1; shift
  : > "$S/rt.log"
  prlimit --nofile="$nofile" -- env NATS_URL=nats://127.0.0.1:$NP_PORT VEJAS_ROOT="$R" \
    VEJAS_HTTP_ADDR=127.0.0.1:$PORT "$@" "$BIN" >> "$S/rt.log" 2>&1 &
  RT=$!
  for _ in $(seq 1 150); do curl -sf -o /dev/null "$H/healthz" && break; sleep 0.1; done
  kill -0 $RT 2>/dev/null && matches -F "panel + monitoring on http://127.0.0.1:$PORT" < "$S/rt.log" \
    || { echo "the runtime did not bind $PORT"; cat "$S/rt.log"; exit 1; }
}
stop_runtime(){ kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""; }
alive(){ kill -0 $RT 2>/dev/null; }
# the soft and hard limits on open files of a process
limits_of(){ awk '/^Max open files/ {print $4, $5}' "/proc/$1/limits"; }

echo "── the soft limit on open files is raised to the hard one, and both are said"
mkdir -p "$R/connectors"
cat > "$R/connectors/limits.vjs" <<V
# connector: limits
driver "exec-source"
CMD = "grep 'Max open files' /proc/self/limits > $S/child"
SUBJECT = "vx.ha.limits"
INTERVAL_SECS = 3600
V
start_runtime 512:4096
matches -F '[vejas] open files: soft limit 512 raised to the hard limit 4096' < "$S/rt.log" \
  && ok "said: $(grep -F '[vejas] open files:' "$S/rt.log")" || ko "not said: $(grep -F '[vejas] open files:' "$S/rt.log")"
[ "$(limits_of $RT)" = "4096 4096" ] && ok "the runtime's limits: 4096 4096" || ko "the runtime's limits: $(limits_of $RT)"
for _ in $(seq 1 50); do [ -s "$S/child" ] && break; sleep 0.1; done
read -r _ _ _ CSOFT CHARD _ < "$S/child" 2>/dev/null
[ "${CSOFT:-} ${CHARD:-}" = "512 4096" ] && ok "a command it starts: ${CSOFT:-} ${CHARD:-}" \
  || ko "a command it starts: $(cat "$S/child" 2>/dev/null)"
stop_runtime
rm -rf "$R/connectors"

echo "── out of descriptors, the server goes on accepting once some are free"
# no share per address: one client takes every descriptor; the connections
# held stay open past this test. The server holds as many connections as the
# 1024 descriptors it started with allow; its limit lowered to 200 as it
# runs, they are more than its descriptors serve.
T0=$(date +%s)
start_runtime 1024:1024 VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS=0 VEJAS_HTTP_TIMEOUT_SECS=30 VEJAS_HTTP_IDLE_TIMEOUT_SECS=30
matches -F '[vejas] open files: soft limit 1024, hard limit 1024' < "$S/rt.log" \
  && ok "said: $(grep -F '[vejas] open files:' "$S/rt.log")" || ko "not said: $(grep -F '[vejas] open files:' "$S/rt.log")"
prlimit --pid "$RT" --nofile=200:200
[ "$(limits_of $RT)" = "200 200" ] && ok "its limit lowered as it runs: 200 200" || ko "its limit, lowered: $(limits_of $RT)"
ANSWERED=$(python3 - "$PORT" <<'PY2'
import socket, sys, time
port = int(sys.argv[1])
# 1. 120 idle connections: more than the server's 200 descriptors serve, two
#    each; the others wait in the listener's backlog
held = [socket.create_connection(("127.0.0.1", port), timeout=5) for _ in range(120)]
time.sleep(2)
# 2. free the server's descriptors one at a time: each of the first
#    connections asks for an answer and closes, with a body that never comes
answered = 0
for s in held[:10]:
    try:
        s.sendall(b"GET /healthz HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 4096\r\n\r\n")
        s.settimeout(3)
        if s.recv(64).startswith(b"HTTP/1.1 200"):
            answered += 1
    except OSError:
        pass
    time.sleep(0.15)
# 3. let everything go
for s in held:
    s.close()
print(answered)
PY2
)
ok "120 connections held, $ANSWERED of the first 10 answered as they closed"
T1=$(date +%s)
C=000
for _ in $(seq 1 30); do C=$(curl -s -m 2 -o /dev/null -w '%{http_code}' "$H/healthz"); [ "$C" = 200 ] && break; sleep 0.5; done
[ "$C" = 200 ] && ok "/healthz answers $C, $(( $(date +%s) - T1 ))s after they were let go" || ko "/healthz after they were let go: $C"
alive && ok "the runtime is still running" || ko "the runtime is gone: $(tail -3 "$S/rt.log")"
# the server ran out of descriptors, and said so a line every 10 s at most,
# the first at once
N=$(grep -c 'http server: .*Too many open files' "$S/rt.log")
MOST_LINES=$(( 1 + ($(date +%s) - T0) / 10 ))
[ "$N" -ge 1 ] && [ "$N" -le "$MOST_LINES" ] \
  && ok "said $N times in $(( $(date +%s) - T0 ))s: $(grep -m1 'http server: .*Too many open files' "$S/rt.log" | cut -c1-140)" \
  || ko "said $N times in $(( $(date +%s) - T0 ))s: $(grep 'Too many open files' "$S/rt.log" | head -3)"
CODES=""
for _ in 1 2 3; do CODES="$CODES $(curl -s -m 2 -o /dev/null -w '%{http_code}' "$H/healthz")"; done
[ "${CODES# }" = "200 200 200" ] && ok "and keeps answering: ${CODES# }" || ko "then: ${CODES# }"
stop_runtime

echo "── with few descriptors, the connections leave the rest of the runtime its own"
mkdir -p "$R/connectors"
cat > "$R/connectors/to_exec.vjs" <<V
# connector: to_exec
driver "exec-sink"
SUBJECT = "vx.ha.sink"
CMD = "cat >> $S/sink.txt; echo >> $S/sink.txt"
V
start_runtime 1024:1024 VEJAS_HTTP_TIMEOUT_SECS=30 VEJAS_HTTP_IDLE_TIMEOUT_SECS=30
matches -F '[vejas] http server: 384 connections at most, of the 512 asked: the limit on open files is 1024' < "$S/rt.log" \
  && ok "said: $(grep -F 'connections at most' "$S/rt.log" | cut -c1-160)" || ko "not said: $(grep -F 'http server' "$S/rt.log" | head -3)"
for _ in $(seq 1 50); do matches -F '[connector:to_exec] consuming vx.ha.sink' < "$S/rt.log" && break; sleep 0.1; done
# two addresses open 256 connections each, more than the server holds, and
# keep them; three messages reach the exec sink meanwhile
SUNK=$(python3 - "$PORT" "$NP_PORT" "$S/sink.txt" <<'PY2'
import socket, sys, time
port, nport, sink = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
held = []
for source in ("127.0.0.1", "127.0.0.2"):
    for _ in range(256):
        try:
            held.append(socket.create_connection(("127.0.0.1", port), timeout=5, source_address=(source, 0)))
        except OSError:
            break
time.sleep(2)
s = socket.create_connection(("127.0.0.1", nport), timeout=5)
f = s.makefile("rb")
f.readline()
s.sendall(b'CONNECT {"verbose":false,"pedantic":false}\r\n')
for i in range(3):
    m = b'{"n":%d}' % i
    s.sendall(b"PUB vx.ha.sink %d\r\n%s\r\n" % (len(m), m))
s.sendall(b"PING\r\n")
while not f.readline().startswith(b"PONG"):
    pass
lines, t0 = 0, time.time()
while time.time() - t0 < 10:
    try:
        lines = sum(1 for line in open(sink) if line.strip())
    except OSError:
        lines = 0
    if lines >= 3:
        break
    time.sleep(0.2)
print(lines, f"{time.time() - t0:.1f}")
for c in held:
    c.close()
PY2
)
read -r N SECS <<< "$SUNK"
[ "$N" = 3 ] && ok "with the connections held, the exec sink took the 3 messages in ${SECS}s" \
  || ko "with the connections held, the exec sink took ${N:-0} of 3: $(grep -a 'to_exec' "$S/rt.log" | tail -2)"
C=000
for _ in $(seq 1 30); do C=$(curl -s -m 2 -o /dev/null -w '%{http_code}' "$H/healthz"); [ "$C" = 200 ] && break; sleep 0.5; done
[ "$C" = 200 ] && ok "/healthz answers $C once they are let go" || ko "/healthz once they are let go: $C"
alive && ok "the runtime is still running" || ko "the runtime is gone"
stop_runtime

[ $fail -eq 0 ] && echo "THE SERVER KEEPS ACCEPTING" || echo "HTTP ACCEPT REGRESSION — do not ship"
exit $fail
