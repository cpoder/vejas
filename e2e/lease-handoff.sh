#!/bin/bash
# Runtimes on one bus share a singleton source, a 1 s timer (ADR-0020; the
# lease of the connector crate, ADR-0044 step 2):
#   - exactly one of them runs it, and the others stand by;
#   - after a kill -9 of the holder, another takes it once the lease aged out;
#   - after a graceful stop, the next one takes it at once, since the holder
#     released it;
#   - while the server is frozen, none runs it: the holder loses its lease,
#     cannot open the bucket again, and stands by (VEJAS_CLUSTER=1); once the
#     server is back, one of them takes it.
#   e2e/lease-handoff.sh          (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/lease-handoff.sh
#   BIN_A=path/to/an/earlier/vejas-runtime e2e/lease-handoff.sh
#       instance A runs an earlier release, the others this one: a rolling
#       upgrade
#   LEASE_TTL=10 e2e/lease-handoff.sh
#       the lease's TTL, 12 s unless given (10 s is the runtime's default)
set -uo pipefail
cd "$(dirname "$0")/.."

# the newer of release and debug, as e2e/transport/run.sh picks it
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
BIN_A="${BIN_A:-$BIN}"
[ -x "$BIN_A" ] || { echo "BIN_A: no such program: $BIN_A" >&2; exit 1; }

# The bounds on the ticks come from the code's worst case (sdk/src/lease.rs,
# the timer driver, the supervisor in core/src/units.rs).
#
# kill -9, the longest wait between two ticks around the kill:
#     1.0 s  the holder's last tick, up to an interval before the kill
#   + TTL    its key ages out a TTL after its last write, which may come just
#            before the kill
#   + 1.0 s  the server's expiry runs late: 0.01 s on 2.10, about 0.3 s on
#            2.15, up to about 1 s
#   + 1.2 s  the stand-by tries every second, on a 200 ms tick
#   + 0.2 s  its supervisor sees the lease taken, on a 200 ms poll
#   + 1.3 s  the timer's first tick, an interval after it starts
#   = TTL + 4.7 s. Measured: TTL - 1 to TTL + 2.2 s. The bound: TTL + 7 s.
#   And at least: the last renewal went out at most TTL/3 + 0.2 s before the
#   kill, so the key lives 2 TTL/3 - 0.2 s more, and the first tick comes an
#   interval after it is taken: 2 TTL/3 + 0.8 s. The bound: 2 TTL/3.
#
# graceful stop, the same wait around the stop:
#     1.0 s  the holder's last tick
#   + 0.5 s  it sees the stop (200 ms), the timer returns (250 ms), it releases
#   + 1.2 s  the stand-by's next try
#   + 0.2 s  its supervisor's poll
#   + 1.3 s  the first tick
#   = 4.2 s. Measured: 1.1 to 2.4 s. The bound: 6 s. A release that failed
#   would leave the key to age out, at least 2 TTL/3 + 0.3 s: 8.3 s.
TTL="${LEASE_TTL:-12}"
KILL_MAX=$((TTL + 7))
STOP_MAX=6
LEADER_STATUS="running (source:interval, leader)"
STANDBY_STATUS="standby (source:interval)"
S=$(mktemp -d); R=$(mktemp -d)
NP=""; CAP=""
declare -A PID PORT
# (in braces, so that bash's own word on a killed job goes nowhere too); a
# server stopped by SIGSTOP takes its SIGTERM only once it is continued
trap '{ kill -9 ${PID[*]}; kill -CONT $NP; kill $CAP $NP; wait; } 2>/dev/null; rm -rf "$S" "$R"' EXIT

fail() {
  echo "FAIL: $*" >&2
  echo "--- the test's steps, at" >&2; cat "$S/marks" >&2 2>/dev/null
  for log in "$S"/*.log; do echo "--- $log" >&2; tail -15 "$log" >&2; done
  exit 1
}
now() { date +%s.%N; }
mark() { echo "$1 $(now)" >> "$S/marks"; }
at() { awk -v name="$1" '$1 == name { print $2 }' "$S/marks"; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

mkdir -p "$R/connectors"
printf 'driver "timer"\nSUBJECT = "vx.lease.tick"\nINTERVAL_SECS = 1\nPAYLOAD = {"p":1}\n' > "$R/connectors/tick.vjs"

# a server of its own, on a port the system picks and its log names: the test
# never talks to another one
nats-server -js -sd "$S/nats" -a 127.0.0.1 -p -1 > "$S/nats-server.out" 2>&1 &
NP=$!
NATS_PORT=""
for _ in $(seq 100); do
  kill -0 "$NP" 2>/dev/null || fail "nats-server exited: $(tail -3 "$S/nats-server.out")"
  NATS_PORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats-server.out" | grep -o '[0-9]*$')
  [ -n "$NATS_PORT" ] && break
  sleep 0.1
done
[ -n "$NATS_PORT" ] || fail "nats-server never said its port"
NATS="nats://127.0.0.1:$NATS_PORT"
for _ in $(seq 50); do (echo > "/dev/tcp/127.0.0.1/$NATS_PORT") 2>/dev/null && break; sleep 0.1; done

# the arrival time of every tick, for the whole test
timeout 300 nats -s "$NATS" sub vx.lease.tick --raw 2>/dev/null \
  > >(while read -r _; do date +%s.%N; done > "$S/ticks") &
CAP=$!

# each line of an instance's log comes with the time it was written, as the marks
start() { # instance
  local bin=$BIN; [ "$1" = A ] && bin=$BIN_A
  PORT[$1]=$(free_port)
  VEJAS_CLUSTER=1 VEJAS_INSTANCE="$1" VEJAS_LEASE_TTL_SECS="$TTL" NATS_URL="$NATS" \
    VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:${PORT[$1]}" "$bin" > /dev/null \
    2> >(while IFS= read -r line; do echo "$(now) $line"; done >> "$S/$1.log") &
  PID[$1]=$!
  for _ in $(seq 100); do
    kill -0 "${PID[$1]}" 2>/dev/null || fail "$1 exited as it started"
    curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:${PORT[$1]}/healthz" && return 0
    sleep 0.1
  done
  fail "$1 never came up"
}
status() { # instance: the timer's status there
  curl -sf --max-time 2 "http://127.0.0.1:${PORT[$1]}/topology" 2>/dev/null \
    | python3 -c 'import json,sys; c=json.load(sys.stdin)["connectors"]; print(c[0]["status"] if c else "")' 2>/dev/null
}
# the instance that runs the timer, once exactly one does and the rest stand by
roles() { # instance ...
  local leaders=() standing=0 i
  for i in "$@"; do
    case "$(status "$i")" in
      "$LEADER_STATUS") leaders+=("$i") ;;
      "$STANDBY_STATUS") standing=$((standing + 1)) ;;
    esac
  done
  [ "${#leaders[@]}" -eq 1 ] && [ "$standing" -eq $(($# - 1)) ] && echo "${leaders[0]}"
}
await_roles() { # seconds instance ...
  local deadline=$((SECONDS + $1)); shift
  while [ "$SECONDS" -lt "$deadline" ]; do roles "$@" && return 0; sleep 0.2; done
  return 1
}
said() { # instance pattern: its log says it, within 2 s
  for _ in $(seq 20); do grep -q "$2" "$S/$1.log" && return 0; sleep 0.1; done
  return 1
}
gone() { # pid: wait until the process is gone
  for _ in $(seq 100); do kill -0 "$1" 2>/dev/null || return 0; sleep 0.1; done
  fail "process $1 did not stop"
}

echo "== two instances, one timer"
start A; start B
FIRST=$(await_roles 20 A B) || fail "never one leader and one standby: A=$(status A), B=$(status B)"
echo "  $FIRST holds the lease, the other stands by"
AGE=$(nats -s "$NATS" stream info KV_VEJAS_LEASES --json 2>/dev/null \
  | python3 -c 'import json,sys; age = json.load(sys.stdin)["config"]["max_age"] / 1e9; print(f"{age:g}")' 2>/dev/null)
echo "  the bucket's max_age: ${AGE:-unknown} s (VEJAS_LEASE_TTL_SECS=$TTL)"
[ "$AGE" = "$TTL" ] || fail "the bucket's max_age is ${AGE:-unknown} s, not the TTL of $TTL s"
mark steady1-from; sleep 6; mark steady1-to
[ "$(roles A B)" = "$FIRST" ] || fail "the lease moved without a reason: A=$(status A), B=$(status B)"

echo "== kill -9 of the holder"
if [ "$FIRST" = A ]; then NEXT=B; else NEXT=A; fi
mark killed; { kill -9 "${PID[$FIRST]}"; wait "${PID[$FIRST]}"; } 2>/dev/null
PID[$FIRST]=""
await_roles $((KILL_MAX + 2)) "$NEXT" > /dev/null || fail "$NEXT never took the lease: $(status "$NEXT")"
said "$NEXT" "lease acquired: .* ($NEXT)" || fail "$NEXT's log does not say it acquired the lease"
echo "  $NEXT took it"

echo "== the killed one comes back as C, and stands by"
start C
[ "$(await_roles 10 "$NEXT" C)" = "$NEXT" ] || fail "C does not stand by: $NEXT=$(status "$NEXT"), C=$(status C)"
mark steady2-from; sleep 5; mark steady2-to

echo "== graceful stop of $NEXT"
STOPPED=${PID[$NEXT]}
mark stopped; kill -TERM "$STOPPED"
await_roles $STOP_MAX C > /dev/null || fail "C never took the lease: $(status C)"
gone "$STOPPED"; wait "$STOPPED" 2>/dev/null
PID[$NEXT]=""
said "$NEXT" "lease released: " || fail "$NEXT's log does not say it released the lease"
said C "lease acquired: .* (C)" || fail "C's log does not say it acquired the lease"
echo "  C took it"
mark steady3-from; sleep 4; mark steady3-to

echo "== the server freezes: no instance runs the timer without its lease"
start D
[ "$(await_roles 10 C D)" = C ] || fail "D does not stand by: C=$(status C), D=$(status D)"
mark frozen; kill -STOP "$NP"
# C's renewal goes unanswered and its lease is lost; its supervisor opens the
# bucket again for the next attempt, and that open times out (two requests of
# 10 s each). Before this was fixed, C then ran the timer without a lease.
ran_frozen() { awk -v from="$(at frozen)" '$1 >= from && /timer every/' "$S/C.log" "$S/D.log"; }
for waited in $(seq 120); do
  grep -q "cannot be opened" "$S/C.log" && break
  RAN=$(ran_frozen)
  [ -z "$RAN" ] || fail "an instance ran the timer while the server was frozen: $RAN"
  [ "$waited" -lt 120 ] || fail "C never said that the bucket cannot be opened, 120 s into the freeze"
  sleep 1
done
echo "  C, $(awk -v from="$(at frozen)" '/cannot be opened/ { printf "%.0f s into the freeze:", $1 - from; exit }' "$S/C.log")"
grep -o "lease .*: the bucket VEJAS_LEASES cannot be opened" "$S/C.log" | head -1 | sed 's/^/    /'
sleep 3
mark thawed
RAN=$(ran_frozen)
kill -CONT "$NP"
[ -z "$RAN" ] || fail "an instance ran the timer while the server was frozen: $RAN"
# a take sent during the freeze may land once the server is back, after its
# sender gave up on it: that key ages out a TTL later
LAST=$(await_roles $((TTL + 10)) C D) || fail "never one leader after the thaw: C=$(status C), D=$(status D)"
echo "  $LAST holds it after the thaw"
# the ticks held in the clients during the freeze arrive at once on the thaw
sleep 2; mark steady4-from; sleep 6; mark steady4-to
kill -0 "$NP" 2>/dev/null || fail "the test's nats-server is gone"

kill "$CAP" 2>/dev/null; wait "$CAP" 2>/dev/null; CAP=""
python3 - "$S/ticks" "$S/marks" "$TTL" "$KILL_MAX" "$STOP_MAX" << 'PY' || fail "the ticks above"
import sys
ticks = sorted(float(line) for line in open(sys.argv[1]) if line.strip())
marks = {name: float(at) for name, at in (line.split() for line in open(sys.argv[2]))}
ttl, kill_max, stop_max = (float(a) for a in sys.argv[3:6])
failures = []

def between(a, b):
    return [t for t in ticks if a <= t < b]

for window in ("steady1", "steady2", "steady3", "steady4"):
    a, b = marks[window + "-from"], marks[window + "-to"]
    n, secs = len(between(a, b)), b - a
    print(f"  {window}: {n} ticks in {secs:.1f} s")
    # one timer at 1 s: about one tick a second; two would make twice as many
    if not secs - 2 <= n <= secs + 1:
        failures.append(f"{window}: {n} ticks in {secs:.1f} s, where one timer makes {secs:.0f}")

# never more than one timer: at most 6 ticks in any 5 s, but for the freeze,
# whose held ticks all arrive on the thaw
held = (marks["frozen"], marks["thawed"] + 2)
counted = [t for t in ticks if not held[0] <= t < held[1]]
for t in counted:
    burst = len([u for u in counted if t <= u < t + 5])
    if burst > 6:
        failures.append(f"{burst} ticks in the 5 s from {t - ticks[0]:.1f} s: two instances ran it")
        break

def silence(name, until):
    """The longest wait between two ticks from just before a step to the end
    of the steady window after it: the handoff. The holder may still tick
    just after it was told to stop, so the wait is measured between ticks,
    not from the step. The window's end counts as a tick: a next holder that
    never ticks reads as a long silence, and the step after the window (the
    freeze) never counts in it."""
    at, end = marks[name], marks[until]
    near = [t for t in ticks if at - 1.5 <= t < end]
    if not near:
        return None  # nothing ticked around the step
    near.append(end)
    return max(b - a for a, b in zip(near, near[1:]))

# the bounds and their derivation: the comment at the top of the script
crash = silence("killed", "steady2-to")
print(f"  kill -9: no tick for {crash:.1f} s (TTL {ttl:.0f} s)" if crash else "  kill -9: no tick around it")
if crash is None or not 2 * ttl / 3 <= crash <= kill_max:
    failures.append(f"kill -9: the timer should be silent between {2 * ttl / 3:.1f} and {kill_max:.0f} s, not {crash}")

handoff = silence("stopped", "steady3-to")
print(f"  graceful stop: no tick for {handoff:.1f} s" if handoff else "  graceful stop: no tick around it")
if handoff is None or handoff > stop_max:
    failures.append(f"graceful stop: the timer should be silent {stop_max:.0f} s at most, not {handoff}")

for failure in failures:
    print("  " + failure)
sys.exit(1 if failures else 0)
PY
echo "PASS: one instance runs the timer; a kill -9 hands it over once the lease aged out, a stop at once, and a frozen server to none"
