#!/bin/bash
# The panel and API server keeps accepting connections when the runtime runs
# out of file descriptors. Each connection it serves takes two of them; with
# none left, the accept loop closes the connection it could not set up, or
# finds no connection to take, says so in the log at most once every 10 s, and
# waits a little before it accepts again: once descriptors are free, it
# serves. At start, the runtime raises its soft limit on open files to the
# hard one and says both, and a command it starts gets the soft limit it
# started with.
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
  && ok "said: $(grep -F 'open files' "$S/rt.log")" || ko "not said: $(grep -F 'open files' "$S/rt.log")"
[ "$(limits_of $RT)" = "4096 4096" ] && ok "the runtime's limits: 4096 4096" || ko "the runtime's limits: $(limits_of $RT)"
for _ in $(seq 1 50); do [ -s "$S/child" ] && break; sleep 0.1; done
read -r _ _ _ CSOFT CHARD _ < "$S/child" 2>/dev/null
[ "${CSOFT:-} ${CHARD:-}" = "512 4096" ] && ok "a command it starts: ${CSOFT:-} ${CHARD:-}" \
  || ko "a command it starts: $(cat "$S/child" 2>/dev/null)"
stop_runtime
rm -rf "$R/connectors"

echo "── out of descriptors, the server goes on accepting once some are free"
# no share per address: one client takes every descriptor; the connections
# held stay open past this test
T0=$(date +%s)
start_runtime 200:200 VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS=0 VEJAS_HTTP_TIMEOUT_SECS=30 VEJAS_HTTP_IDLE_TIMEOUT_SECS=30
matches -F '[vejas] open files: soft limit 200, hard limit 200' < "$S/rt.log" \
  && ok "said: $(grep -F 'open files' "$S/rt.log")" || ko "not said: $(grep -F 'open files' "$S/rt.log")"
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

[ $fail -eq 0 ] && echo "THE SERVER KEEPS ACCEPTING" || echo "HTTP ACCEPT REGRESSION — do not ship"
exit $fail
