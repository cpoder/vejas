#!/bin/bash
# Flow-hop throughput, isolated: publish N events straight onto the bus
# (no http-in), run ONLY the flow (no sink connector), count its emits with a
# plain NATS subscription. This is the interpreter + JetStream number — what
# the end-to-end pipeline can hope for once the I/O ceilings fall.
#   bench/flow-only.sh [count]     (needs the `nats` CLI)
# BIN=<path> runs another binary (a before/after comparison). With
# BENCH_TRACEPARENT=<traceparent> the events carry that header, so the flow
# continues a trace instead of starting one; OTEL_EXPORTER_OTLP_ENDPOINT, if
# set, reaches the runtime and turns span export on (ADR-0034, point 6).
# THREADS_OUT=<file> writes each thread's CPU time there.
set -euo pipefail
cd "$(dirname "$0")/.."

N="${1:-20000}"
PUBS="${PUBS:-4}"           # parallel publishers — one sequential publisher caps ~2.8k/s
N=$(( (N / PUBS) * PUBS ))  # keep the count exactly divisible
BIN="${BIN:-core/target/release/vejas-runtime}"
NATS_PORT=4224
STORE=$(mktemp -d)
ROOT=$(mktemp -d)
cleanup() {
  for pid in "${SUB_PID:-}" "${RUNTIME_PID:-}" "${NATS_PID:-}"; do
    # `|| true`: under set -e the status of a killed process would end the trap
    # at the first pid and leave the runtime and NATS running.
    [ -n "$pid" ] && { kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; }
  done
  rm -rf "$STORE" "$ROOT"
}
trap cleanup EXIT

# a root with only the flow — no connectors, so no curl, no webhook
mkdir -p "$ROOT/flows/fixtures"
cp bench/root/flows/bench_orders.vjs "$ROOT/flows/"
cp bench/root/flows/fixtures/bench_orders.json "$ROOT/flows/fixtures/"

nats-server -js -sd "$STORE" -a 127.0.0.1 -p $NATS_PORT > /dev/null 2>&1 &
NATS_PID=$!
sleep 0.5

NATS_URL="nats://127.0.0.1:$NATS_PORT" VEJAS_ROOT="$ROOT" \
  VEJAS_HTTP_ADDR=127.0.0.1:8688 "$BIN" > "$STORE/runtime.log" 2>&1 &
RUNTIME_PID=$!
until curl -sf -o /dev/null http://127.0.0.1:8688/healthz; do sleep 0.05; done
sleep 2   # durable consumer up

# count the flow's emits on a plain subscription (timing = our own)
nats -s nats://127.0.0.1:$NATS_PORT sub vx.bench.out --count="$N" > /dev/null 2>&1 &
SUB_PID=$!
sleep 0.5

EVENT=$(tr -d '\n' < bench/root/flows/fixtures/bench_orders.json)
HEADER=()
[ -n "${BENCH_TRACEPARENT:-}" ] && HEADER=(-H "traceparent:$BENCH_TRACEPARENT")
T0=$(date +%s%N)
PUB_PIDS=()
for _ in $(seq "$PUBS"); do
  nats -s nats://127.0.0.1:$NATS_PORT pub vx.bench.orders --count=$((N / PUBS)) \
    ${HEADER[@]+"${HEADER[@]}"} "$EVENT" > /dev/null 2>&1 &
  PUB_PIDS+=($!)
done
wait "${PUB_PIDS[@]}"
PUB_MS=$(( ($(date +%s%N) - T0) / 1000000 ))

wait $SUB_PID
TOTAL_MS=$(( ($(date +%s%N) - T0) / 1000000 ))
RSS_KB=$(ps -o rss= -p $RUNTIME_PID | tr -d ' ')
# The server's memory too: the ids of the emits it stored within its
# duplicate window (ADR-0043) are held there.
NATS_RSS_KB=$(ps -o rss= -p $NATS_PID | tr -d ' ')
# With THREADS_OUT=<file>, the CPU time of each of the runtime's threads, in
# clock ticks: name, user, system (bench/pairs.sh reads it).
if [ -n "${THREADS_OUT:-}" ]; then
  for t in /proc/$RUNTIME_PID/task/*/stat; do
    awk '{ s = $0; sub(/^[0-9]+ \(/, "", s); name = substr(s, 1, index(s, ") ") - 1)
           split(substr(s, index(s, ") ") + 2), f, " "); print name "\t" f[12] "\t" f[13] }' "$t"
  done > "$THREADS_OUT"
fi
# The runtime's own CPU time (user + system, Linux): what a change costs the
# runtime, apart from the publishers and the server it shares the machine with.
CPU_MS=$(awk -v hz="$(getconf CLK_TCK)" '{printf "%d", ($14 + $15) * 1000 / hz}' "/proc/$RUNTIME_PID/stat" 2>/dev/null || echo 0)
# The server's too: what the runtime writes to NATS (the trace record) is
# stored there, and that work is not in the runtime's own time.
NATS_CPU_MS=$(awk -v hz="$(getconf CLK_TCK)" '{printf "%d", ($14 + $15) * 1000 / hz}' "/proc/$NATS_PID/stat" 2>/dev/null || echo 0)
# Hop records kept and lost (ADR-0034), once the record's last tick is out.
sleep 0.5
RECORDS=$(curl -s http://127.0.0.1:8688/metrics | awk '/^vejas_trace_records_total /{k=$2} /^vejas_trace_records_dropped_total/{d+=$2} END{printf "%d %d", k, d}')

python3 - "$N" "$PUB_MS" "$TOTAL_MS" "$RSS_KB" "$CPU_MS" "$NATS_CPU_MS" $RECORDS "$NATS_RSS_KB" << 'PY'
import json, sys
n, pub_ms, total_ms, rss, cpu_ms, nats_cpu_ms, kept, dropped, nats_rss = (int(a) for a in sys.argv[1:10])
print(json.dumps({
  "scenario": "bus -> flow (lookup + conversions + projection loop) -> bus, no HTTP anywhere",
  "events": n,
  "publish_ms": pub_ms,
  "done_ms": total_ms,
  "flow_rate_per_s": round(n / (total_ms / 1000)),
  "runtime_rss_mb": round(rss / 1024, 1),
  "runtime_cpu_ms": cpu_ms,
  "runtime_cpu_us_per_event": round(cpu_ms * 1000 / n, 1),
  "server_cpu_us_per_event": round(nats_cpu_ms * 1000 / n, 1),
  "server_rss_mb": round(nats_rss / 1024, 1),
  "trace_records_kept": kept,
  "trace_records_dropped": dropped,
}, indent=2))
PY
