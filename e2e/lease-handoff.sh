#!/bin/bash
# Two runtimes on one bus share a singleton source, a 1 s timer (ADR-0020;
# the lease of the connector crate, ADR-0044 step 2):
#   - exactly one of them runs it, and the other stands by;
#   - after a kill -9 of the holder, the other takes it once the lease aged
#     out: not before two thirds of the TTL, within the TTL and a retry;
#   - after a graceful stop, the next one takes it at once, well inside the
#     TTL, since the holder released it.
#   e2e/lease-handoff.sh          (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/lease-handoff.sh
#   BIN_A=path/to/an/earlier/vejas-runtime e2e/lease-handoff.sh
#       instance A runs an earlier release, B and C this one: a rolling upgrade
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

TTL=8
PORT=4341
NATS="nats://127.0.0.1:$PORT"
LEADER_STATUS="running (source:interval, leader)"
STANDBY_STATUS="standby (source:interval)"
S=$(mktemp -d); R=$(mktemp -d)
NP=""; CAP=""; PA=""; PB=""; PC=""
# (in braces, so that bash's own word on a killed job goes nowhere too)
trap '{ kill -9 $PA $PB $PC; kill $CAP $NP; wait; } 2>/dev/null; rm -rf "$S" "$R"' EXIT

fail() {
  echo "FAIL: $*" >&2
  echo "--- the test's steps, at" >&2; cat "$S/marks" >&2 2>/dev/null
  for log in "$S"/*.log; do echo "--- $log" >&2; tail -15 "$log" >&2; done
  exit 1
}
now() { date +%s.%N; }
mark() { echo "$1 $(now)" >> "$S/marks"; }

mkdir -p "$R/connectors"
printf 'driver "timer"\nSUBJECT = "vx.lease.tick"\nINTERVAL_SECS = 1\nPAYLOAD = {"p":1}\n' > "$R/connectors/tick.vjs"

nats-server -js -sd "$S/nats" -a 127.0.0.1 -p "$PORT" > "$S/nats-server.out" 2>&1 &
NP=$!
for _ in $(seq 50); do (echo > "/dev/tcp/127.0.0.1/$PORT") 2>/dev/null && break; sleep 0.1; done

# the arrival time of every tick, for the whole test
timeout 180 nats -s "$NATS" sub vx.lease.tick --raw 2>/dev/null \
  > >(while read -r _; do date +%s.%N; done > "$S/ticks") &
CAP=$!

# each line of an instance's log comes with the time it was written, as the marks
start() { # instance http-port
  local bin=$BIN; [ "$1" = A ] && bin=$BIN_A
  VEJAS_CLUSTER=1 VEJAS_INSTANCE="$1" VEJAS_LEASE_TTL_SECS="$TTL" NATS_URL="$NATS" \
    VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$2" "$bin" > /dev/null \
    2> >(while IFS= read -r line; do echo "$(now) $line"; done >> "$S/$1.log") &
}
up() { # http-port
  for _ in $(seq 100); do curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:$1/healthz" && return 0; sleep 0.1; done
  fail "the instance on $1 never came up"
}
status() { # http-port: the timer's status there
  curl -sf --max-time 2 "http://127.0.0.1:$1/topology" 2>/dev/null \
    | python3 -c 'import json,sys; c=json.load(sys.stdin)["connectors"]; print(c[0]["status"] if c else "")' 2>/dev/null
}
# the instance that runs the timer, once exactly one does and the rest stand by
roles() { # instance:port ...
  local leaders=() standing=0 np
  for np in "$@"; do
    case "$(status "${np#*:}")" in
      "$LEADER_STATUS") leaders+=("${np%%:*}") ;;
      "$STANDBY_STATUS") standing=$((standing + 1)) ;;
    esac
  done
  [ "${#leaders[@]}" -eq 1 ] && [ "$standing" -eq $(($# - 1)) ] && echo "${leaders[0]}"
}
await_roles() { # seconds instance:port ...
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
start A 8781; PA=$!
start B 8782; PB=$!
up 8781; up 8782
FIRST=$(await_roles 20 A:8781 B:8782) || fail "never one leader and one standby: A=$(status 8781), B=$(status 8782)"
echo "  $FIRST holds the lease, the other stands by"
mark steady1-from; sleep 6; mark steady1-to
[ "$(roles A:8781 B:8782)" = "$FIRST" ] || fail "the lease moved without a reason: A=$(status 8781), B=$(status 8782)"

echo "== kill -9 of the holder"
if [ "$FIRST" = A ]; then HOLDER=$PA; NEXT=B; NEXT_PORT=8782; else HOLDER=$PB; NEXT=A; NEXT_PORT=8781; fi
mark killed; { kill -9 "$HOLDER"; wait "$HOLDER"; } 2>/dev/null
if [ "$FIRST" = A ]; then PA=""; else PB=""; fi
await_roles $((TTL + 6)) "$NEXT:$NEXT_PORT" > /dev/null || fail "$NEXT never took the lease: $(status $NEXT_PORT)"
said "$NEXT" "lease acquired: .* ($NEXT)" || fail "$NEXT's log does not say it acquired the lease"
echo "  $NEXT took it"

echo "== the killed one comes back as C, and stands by"
start C 8783; PC=$!
up 8783
[ "$(await_roles 10 "$NEXT:$NEXT_PORT" C:8783)" = "$NEXT" ] || fail "C does not stand by: $NEXT=$(status $NEXT_PORT), C=$(status 8783)"
mark steady2-from; sleep 5; mark steady2-to

echo "== graceful stop of $NEXT"
if [ "$NEXT" = A ]; then STOPPED=$PA; else STOPPED=$PB; fi
mark stopped; kill -TERM "$STOPPED"
await_roles 6 C:8783 > /dev/null || fail "C never took the lease: $(status 8783)"
gone "$STOPPED"; wait "$STOPPED" 2>/dev/null
if [ "$NEXT" = A ]; then PA=""; else PB=""; fi
said "$NEXT" "lease released: " || fail "$NEXT's log does not say it released the lease"
said C "lease acquired: .* (C)" || fail "C's log does not say it acquired the lease"
echo "  C took it"
mark steady3-from; sleep 4; mark steady3-to

kill "$CAP" 2>/dev/null; wait "$CAP" 2>/dev/null; CAP=""
python3 - "$S/ticks" "$S/marks" "$TTL" << 'PY' || fail "the ticks above"
import sys
ticks = sorted(float(line) for line in open(sys.argv[1]) if line.strip())
marks = {name: float(at) for name, at in (line.split() for line in open(sys.argv[2]))}
ttl = float(sys.argv[3])
failures = []

def between(a, b):
    return [t for t in ticks if a <= t < b]

for window in ("steady1", "steady2", "steady3"):
    a, b = marks[window + "-from"], marks[window + "-to"]
    n, secs = len(between(a, b)), b - a
    print(f"  {window}: {n} ticks in {secs:.1f} s")
    # one timer at 1 s: about one tick a second; two would make twice as many
    if not secs - 2 <= n <= secs + 1:
        failures.append(f"{window}: {n} ticks in {secs:.1f} s, where one timer makes {secs:.0f}")

# never more than one timer: at most 6 ticks in any 5 s
for i, t in enumerate(ticks):
    burst = len(between(t, t + 5))
    if burst > 6:
        failures.append(f"{burst} ticks in the 5 s from {t - ticks[0]:.1f} s: two instances ran it")
        break

def silence(name, within):
    """The longest wait between two ticks around a step: the handoff. The
    holder may still tick just after it was told to stop, so the wait is
    measured between ticks, not from the step."""
    at = marks[name]
    near = [t for t in ticks if at - 1.5 <= t <= at + within]
    if not near or near[-1] <= at:
        return None  # nothing ticked after the step
    return max(b - a for a, b in zip(near, near[1:]))

# the lease ages out between 2/3 TTL and the TTL after the crash (renewed every
# third of it), the server's expiry up to 1 s late; then a retry (1 s) and the
# timer's first interval (1 s)
crash = silence("killed", ttl + 6)
print(f"  kill -9: no tick for {crash:.1f} s (TTL {ttl:.0f} s)" if crash else "  kill -9: no tick after")
if crash is None or not 2 * ttl / 3 <= crash <= ttl + 4:
    failures.append(f"kill -9: the timer should be silent between {2 * ttl / 3:.1f} and {ttl + 4:.0f} s, not {crash}")

# released: the next one takes it at its next retry (1 s) and ticks a second
# later, well before the lease could have aged out (2/3 TTL)
handoff = silence("stopped", 6)
print(f"  graceful stop: no tick for {handoff:.1f} s" if handoff else "  graceful stop: no tick after")
if handoff is None or handoff > 4.5:
    failures.append(f"graceful stop: the timer should be silent 4.5 s at most, not {handoff}")

for failure in failures:
    print("  " + failure)
sys.exit(1 if failures else 0)
PY
echo "PASS: one instance runs the timer; a kill -9 hands it over once the lease aged out, a stop at once"
