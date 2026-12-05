#!/bin/bash
# An exec unit's command stops whole. Its shell runs in a process group of
# its own, and a stop kills the group: a pipeline without `exec` leaves no
# process once a reload stops its unit, nor once the runtime stops on
# SIGTERM or on SIGINT. A command that an exec-source waits on goes with the
# runtime's stop too. Each command carries a marker of this run, which finds
# its group; the group is then counted by its id.
#   e2e/exec-stop.sh            (needs nats-server and pgrep)
#   BIN=path/to/vejas-runtime e2e/exec-stop.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }

S=$(mktemp -d)
RUN=$$
NP=""; RT=""
trap '{ [ -n "$RT" ] && kill -9 "$RT"; [ -n "$NP" ] && kill "$NP"; pkill -f "^sleep 7$RUN[12]\$"; wait; } 2>/dev/null; rm -rf "$S"' EXIT
FAILED=0
ok() { echo "  ok: $*"; }
ko() { echo "  FAIL: $*"; FAILED=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

nats-server -js -sd "$S/nats" -a 127.0.0.1 -p -1 > "$S/nats.out" 2>&1 & NP=$!
for _ in $(seq 100); do
  NPORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats.out" | grep -o '[0-9]*$')
  [ -n "$NPORT" ] && break
  sleep 0.1
done
[ -n "${NPORT:-}" ] || { echo "nats-server never said its port"; exit 1; }

C=$S/root/connectors
mkdir -p "$C"
# the pipeline, without exec: dash keeps the shell, with sleep and cat as its children
pipe() {
  printf '# connector: pipe\ndriver "exec-stream-source"\nCMD = "sleep 7%s1 | cat"\nSUBJECT = "vx.exec.pipe"\n' "$RUN" > "$C/pipe.vjs"
}
# a command exec-source waits on, which never ends by itself
waits() {
  printf '# connector: waits\ndriver "exec-source"\nCMD = "sleep 7%s2 | cat"\nSUBJECT = "vx.exec.waits"\nINTERVAL_SECS = 1\n' "$RUN" > "$C/waits.vjs"
}
start() {
  PORT=$(free_port)
  NATS_URL="nats://127.0.0.1:$NPORT" VEJAS_ROOT="$S/root" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" \
    "$BIN" > "$S/rt.out" 2>> "$S/rt.log" &
  RT=$!
  for _ in $(seq 150); do
    curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:$PORT/healthz" && return 0
    sleep 0.1
  done
  ko "the runtime never came up: $(tail -3 "$S/rt.log")"; exit 1
}
group_of() { # marker: the process group of the sleep that carries it
  local pid
  for _ in $(seq 100); do
    pid=$(pgrep -n -f "^sleep 7$RUN$1\$")
    [ -n "$pid" ] && { ps -o pgid= -p "$pid" | tr -d ' '; return 0; }
    sleep 0.1
  done
  return 1
}
members() { pgrep -g "$1" | wc -l; } # group: its processes, a zombie among them
gone() { # group: none of its processes left within 5 s
  for _ in $(seq 50); do [ "$(members "$1")" = 0 ] && return 0; sleep 0.1; done
  return 1
}

echo "== a reload stops the unit, and its whole pipeline"
pipe
start
G=$(group_of 1) || { ko "the pipeline never started: $(tail -3 "$S/rt.log")"; exit 1; }
N=$(members "$G")
[ "$N" -ge 3 ] && ok "the pipeline runs as $N processes in group $G: the shell, sleep and cat" || ko "group $G holds $N processes"
rm "$C/pipe.vjs"
curl -sf --max-time 5 -o /dev/null -X POST "http://127.0.0.1:$PORT/reload" || ko "POST /reload failed"
gone "$G" && ok "a reload: no process of group $G left" || ko "a reload left $(members "$G") processes of group $G: $(pgrep -a -g "$G" | tr '\n' ' ')"

for signal in TERM INT; do
  echo "== the runtime stops on SIG$signal, and every command of its exec units with it"
  pipe; waits
  if [ "$signal" = TERM ]; then
    curl -sf --max-time 5 -o /dev/null -X POST "http://127.0.0.1:$PORT/reload" || ko "POST /reload failed"
  else
    start
  fi
  G1=$(group_of 1) || { ko "the pipeline never started"; continue; }
  G2=$(group_of 2) || { ko "the command exec-source waits on never started"; continue; }
  kill "-$signal" "$RT"; wait "$RT" 2>/dev/null; RT=""
  if gone "$G1" && gone "$G2"; then
    ok "SIG$signal: no process left of the pipeline (group $G1) nor of the command waited on (group $G2)"
  else
    ko "SIG$signal left $(members "$G1") processes of group $G1 and $(members "$G2") of group $G2"
  fi
done

echo
if [ "$FAILED" = 0 ]; then
  echo "PASS: an exec unit's command stops whole"
else
  echo "--- the runtime's log"; tail -20 "$S/rt.log"
  echo "FAIL"; exit 1
fi
