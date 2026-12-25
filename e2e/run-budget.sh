#!/bin/bash
# No call of the agent stops or starves the runtime (ADR-0045 point 7):
#   - code that nests deeper than the parser's limit is refused, and the
#     refusal names the limit;
#   - a call takes at most 1 MiB of code, and a literal that would make its
#     flow pass it is refused, set or rolled back, by the agent or the panel;
#   - each run has a budget, of steps and of memory, shown runs and live runs
#     alike: a run past it fails with an error that names the budget, and the
#     runtime keeps serving;
#   - a batch flow that reads its event's fields in its loop and builds its
#     list line by line runs on 10,000 lines, shown and live: a read copies
#     what it keeps, and a list grows where it is;
#   - the canaries keep 64 MiB of results at most between them, a stopped
#     canary's going first, and each says how many of its results went. A
#     canary whose thread held more than 16 MiB gives the memory it freed
#     back to the system when it ends, and one that held less does not;
#   - at most VEJAS_CANARIES canaries run at once, 2 by default, whoever
#     starts them: past that a start is refused with the reason, the agent's
#     trace says slots, and a stopped canary gives its place back. A value
#     outside 1 to 64 stops the start. A canary the bus refuses a reader
#     stops, and its status says why. So does one whose reader's consumer is
#     deleted, and the runtime takes no more CPU after it than before;
#   - the canaries and a time travel hold their results as JSON text: two
#     canaries whose results take 16 times their JSON as values hold less
#     than 1,200 MiB, their statuses read, and a time travel over the same
#     less than 800 MiB;
#   - the agent's requests in flight are at most VEJAS_AGENT_INFLIGHT, 2 by
#     default, and never take the last request slot: one stays for a request
#     that is not the agent's, and the agent is answered 429 with the reason.
#     A call runs to its end after its client goes away. A value outside 1 to
#     the request slots stops the start;
#   - the runs of the process hold VEJAS_RUNS_MAX_BYTES at most together: past
#     it a request, a time travel included, is answered 503 with Retry-After,
#     a canary leaves the event out, a flow's message comes back and passes
#     with no try counted, a release waits for room, and the gauge and the
#     counter say so.
# The runtime runs under a memory limit (ulimit -v), as a host may give it
# one: a Rust process aborts on an allocation that fails, so the budget has
# to refuse a value before it is allocated.
# Every port is free and chosen at run time.
#   e2e/run-budget.sh                    (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; SLOW=""
trap 'kill $RT $NP $SLOW 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

OPER="operator-tok-$$"; AGENT="agent-tok-$$"
# the address space the runtime may take, in KiB: a run that doubled a text
# without a bound reached 1.5 GiB before it aborted the process
VMEM=${VMEM:-3000000}

mkdir -p "$R/flows"
cat > "$R/flows/route.vjs" <<'VJS'
# flow: route
source "vx.route.in"
tool "route an order"
emit "vx.route.out", {id: id}
VJS
# a live flow whose run outgrows its budget on a message that asks it to
cat > "$R/flows/grow.vjs" <<'VJS'
# flow: grow
source "vx.grow.in"
s = "x"
for i in times:
  s = s + s
end
emit "vx.grow.out", {n: len(s)}
VJS
# a flow whose literal sets how long its run is
cat > "$R/flows/loop.vjs" <<'VJS'
# flow: loop
source "vx.loop.in"
ITEMS = [1]
n = 0
for a in ITEMS:
  for b in ITEMS:
    for c in ITEMS:
      n = n + 1
    end
  end
end
emit "vx.loop.out", {n: n}
VJS
# a flow with two literals, for the cap on what a literal makes of it
cat > "$R/flows/lit.vjs" <<'VJS'
# flow: lit
source "vx.lit.in"
A = 1
B = 1
emit "vx.lit.out", {a: A, b: B}
VJS
# three flows for the canaries
for n in 1 2 3; do
  printf '# flow: c%s\nsource "vx.c%s.in"\nemit "vx.c%s.out", {id: id}\n' $n $n $n > "$R/flows/c$n.vjs"
done
# a batch flow: it reads a field of its event in its loop, and builds its
# list line by line
cat > "$R/flows/batch.vjs" <<'VJS'
# flow: batch
source "vx.batch.in"
out = []
for line in event.lines:
  out = out + [{sku: line.sku, qty: line.qty, currency: event.currency}]
end
emit "vx.batch.out", {n: len(out), last: out[len(out) - 1]}
VJS
# an agent CLI that answers when it is told to, for a call that takes long
printf '#!/bin/sh\necho started >> %s/cli.started\ni=0\nwhile [ ! -e %s/cli.go ] && [ $i -lt 600 ]; do sleep 0.1; i=$((i+1)); done\necho "source \\"vx.fresh\\""\n' \
  "$S" "$S" > "$S/slow-cli"
chmod +x "$S/slow-cli"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p -1 > "$S/nats.out" 2>&1 & NP=$!
NATS_PORT=""
for _ in $(seq 100); do
  NATS_PORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats.out" | grep -o '[0-9]*$')
  [ -n "$NATS_PORT" ] && break
  sleep 0.1
done
[ -n "$NATS_PORT" ] || { echo "nats-server never said its port" >&2; exit 1; }
URL="nats://127.0.0.1:$NATS_PORT"

CLEAN=(-u VEJAS_TOKEN -u VEJAS_APPROVAL_TOKEN -u VEJAS_AGENT_TOKEN -u VEJAS_AGENT_RATE
  -u VEJAS_REQUIRE_APPROVAL -u VEJAS_CLUSTER -u VEJAS_AGENT_CMD -u VEJAS_HTTP_MAX_INFLIGHT
  -u VEJAS_AGENT_INFLIGHT -u VEJAS_CANARIES -u VEJAS_STREAM)
# start a runtime on a free port, under the memory limit, with these
# settings: sets H and RT, the log in $S/rt.log
start() {
  [ -n "$RT" ] && { kill $RT 2>/dev/null; wait $RT 2>/dev/null; }
  local port; port=$(free_port); H="http://127.0.0.1:$port"
  : > "$S/rt.log"
  (
    ulimit -v "$VMEM"
    exec env "${CLEAN[@]}" "$@" NATS_URL="$URL" VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$port" "$BIN"
  ) >> "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 300); do
    curl -sf -o /dev/null "$H/healthz" && return 0
    kill -0 $RT 2>/dev/null || { echo "the runtime exited: $(tail -3 "$S/rt.log")" >&2; exit 1; }
    sleep 0.1
  done
  echo "the runtime never answered: $(tail -5 "$S/rt.log")" >&2; exit 1
}
# a tools/call on the agent's credential: the tool, its arguments as a JSON
# file. Prints the status; the answer is in $S/rpc.out.
call() {
  python3 -c 'import json, sys
print(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
  "params": {"name": sys.argv[1], "arguments": json.load(open(sys.argv[2]))}}))' "$1" "$2" > "$S/rpc.in"
  curl -s -m 120 -o "$S/rpc.out" -w "%{http_code}" -X POST -H 'Content-Type: application/json' \
    -H "Authorization: Bearer $AGENT" --data-binary @"$S/rpc.in" "$H/mcp"
}
# what a tools/call answered, from $S/rpc.out: "ERR <text>" or "OK <text>"
said(){ python3 -c 'import json, sys
r = json.load(open(sys.argv[1])).get("result", {})
print(("ERR " if r.get("isError") else "OK ") + r.get("content", [{}])[0].get("text", ""))' "$S/rpc.out" 2>/dev/null \
  || head -c 300 "$S/rpc.out"; }
# the errors of the shown runs in a time travel or canary answer, one a line
errors(){ python3 -c 'import json, sys
r = json.load(open(sys.argv[1]))["result"]["content"][0]["text"]
for row in json.loads(r).get("results", []):
    for side in ("before", "after"):
        e = (row.get(side) or {}).get("error")
        if e: print(e)' "$S/rpc.out" 2>/dev/null; }
# arguments as a JSON file, from python: the expression after `args =`
args(){ python3 -c "import json; args = $1; json.dump(args, open('$S/args.json', 'w'))"; echo "$S/args.json"; }
serving(){ # label: the runtime is alive and answers
  if kill -0 $RT 2>/dev/null && [ "$(curl -s -m 10 -o /dev/null -w '%{http_code}' "$H/healthz")" = 200 ]; then
    ok "$1"
  else
    ko "$1: the runtime is gone ($(tail -3 "$S/rt.log"))"
  fi
}

# the reviewer's two candidates (#101): one nests 20,000 parentheses, one
# doubles a text 32 times
DEEP='"source \"vx.route.in\"\nx = " + "(" * 20000 + "1" + ")" * 20000 + "\nemit \"vx.route.out\", {}\n"'
DOUBLE='"source \"vx.route.in\"\ns = \"x\"\nfor i in [" + ",".join(["1"] * 32) + "]:\n  s = s + s\nend\nemit \"vx.route.out\", {n: len(s)}\n"'
# four loops of 100: a hundred million turns
TURNS='"source \"vx.route.in\"\nL = [" + ",".join(str(i) for i in range(100)) + "]\nn = 0\nfor a in L:\n  for b in L:\n    for c in L:\n      for d in L:\n        n = n + 1\n      end\n    end\n  end\nend\nemit \"vx.route.out\", {n: n}\n"'

start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT"
# the stream and the durable exist once the flows run: an event published
# before that is lost, and time travel then has nothing to run
for _ in $(seq 100); do
  call vejas_topology "$(args '{}')" > /dev/null
  [ "$(grep -o 'running' "$S/rpc.out" | wc -l)" -ge 8 ] && break
  sleep 0.1
done
for id in 1 2 3; do
  nats -s "$URL" pub vx.route.in "{\"id\": $id}" > /dev/null 2>&1
  nats -s "$URL" pub vx.loop.in "{\"id\": $id}" > /dev/null 2>&1
done

echo "── code that nests deeper than the parser's limit is refused"
for tool in vejas_time_travel vejas_canary_start; do
  # a time travel alone takes the count of events
  N=""; [ $tool = vejas_time_travel ] && N=", 'n': 5"
  C=$(call $tool "$(args "{'file': 'flows/route.vjs', 'candidate': $DEEP$N}")")
  [ "$C" = 200 ] && said | matches "^ERR .*nests deeper than 64 levels" \
    && ok "$tool: refused, with the limit" || ko "$tool on 20,000 parentheses: $C $(said | head -c 200)"
  serving "the runtime serves after it"
done
C=$(call vejas_propose "$(args "{'kind': 'version', 'payload': {'file': 'flows/route.vjs', 'candidate': $DEEP}}")")
[ "$C" = 200 ] && said | matches "^ERR .*nests deeper than 64 levels" \
  && ok "vejas_propose: refused, with the limit" || ko "vejas_propose on 20,000 parentheses: $C $(said | head -c 200)"
serving "the runtime serves after it"

echo "── a call takes 1 MiB of code at most"
BIG='"source \"vx.route.in\"\n# " + "x" * (1 << 20) + "\nemit \"vx.route.out\", {}\n"'
for tool in vejas_time_travel vejas_canary_start; do
  C=$(call $tool "$(args "{'file': 'flows/route.vjs', 'candidate': $BIG}")")
  [ "$C" = 200 ] && said | matches "^ERR .*the candidate holds .* bytes, and a call takes at most 1024 KiB of code" \
    && ok "$tool: refused, with the cap" || ko "$tool on 1 MiB and more: $C $(said | head -c 200)"
done
C=$(call vejas_propose "$(args "{'kind': 'version', 'payload': {'file': 'flows/route.vjs', 'candidate': $BIG}}")")
[ "$C" = 200 ] && said | matches "^ERR .*the candidate holds .* bytes" \
  && ok "vejas_propose: refused, with the cap" || ko "vejas_propose on 1 MiB and more: $C $(said | head -c 200)"
C=$(call vejas_write_flow "$(args "{'path': 'flows/big.vjs', 'content': $BIG}")")
[ "$C" = 200 ] && said | matches "^ERR .*the content holds .* bytes" && [ ! -e "$R/flows/big.vjs" ] \
  && ok "vejas_write_flow: refused, with the cap, and nothing written" || ko "vejas_write_flow on 1 MiB and more: $C $(said | head -c 200)"
# the panel's editor, on the operator's credential
C=$(curl -s -m 30 -o "$S/set.out" -w "%{http_code}" -X POST -H "Authorization: Bearer $OPER" \
  -H 'Content-Type: application/json' --data-binary @"$(args "{'path': 'flows/big.vjs', 'content': $BIG}")" "$H/file/set")
[ "$C" = 422 ] && grep -q "the content holds .* bytes" "$S/set.out" && [ ! -e "$R/flows/big.vjs" ] \
  && ok "POST /file/set: refused (422), with the cap, and nothing written" || ko "POST /file/set on 1 MiB and more: $C $(head -c 200 "$S/set.out")"
# a literal that makes its flow pass the cap: the replay runs nothing, the set
# writes nothing
cp "$R/flows/loop.vjs" "$S/loop.before"
LIT='"x" * (1 << 20)'
C=$(call vejas_replay_literal "$(args "{'file': 'flows/loop.vjs', 'name': 'ITEMS', 'value': $LIT, 'n': 5}")")
[ "$C" = 200 ] && said | matches "^ERR .*the patched flow holds .* bytes, and a call takes at most 1024 KiB of code" \
  && ok "vejas_replay_literal: refused, with the cap" || ko "vejas_replay_literal of 1 MiB and more: $C $(said | head -c 200)"
C=$(call vejas_set_literal "$(args "{'file': 'flows/loop.vjs', 'name': 'ITEMS', 'value': $LIT}")")
[ "$C" = 200 ] && said | matches "^ERR .*the patched flow holds .* bytes" && cmp -s "$R/flows/loop.vjs" "$S/loop.before" \
  && ok "vejas_set_literal: refused, with the cap, and nothing written" || ko "vejas_set_literal of 1 MiB and more: $C $(said | head -c 200)"
# a rollback restores the value the audit kept: A of 0.9 MB, set back to 1,
# then B of 0.9 MB, and A rolled back would take the flow to 1.8 MB
NINE='"x" * 900000'
for set in "'A', 'value': $NINE" "'A', 'value': 1" "'B', 'value': $NINE"; do
  C=$(call vejas_set_literal "$(args "{'file': 'flows/lit.vjs', 'name': $set}")")
  [ "$C" = 200 ] && said | matches "^OK" || ko "set ${set%%,*} of flows/lit.vjs: $C $(said | head -c 200)"
done
cp "$R/flows/lit.vjs" "$S/lit.before"
C=$(call vejas_rollback_literal "$(args "{'file': 'flows/lit.vjs', 'name': 'A'}")")
[ "$C" = 200 ] && said | matches "^ERR .*the patched flow holds .* bytes, and a call takes at most 1024 KiB of code" \
  && cmp -s "$R/flows/lit.vjs" "$S/lit.before" \
  && ok "vejas_rollback_literal: refused, with the cap, and nothing written" || ko "vejas_rollback_literal past 1 MiB: $C $(said | head -c 200)"
C=$(curl -s -m 30 -o "$S/set.out" -w "%{http_code}" -X POST -H "Authorization: Bearer $OPER" \
  -H 'Content-Type: application/json' --data-binary @"$(args "{'file': 'flows/lit.vjs', 'name': 'A'}")" "$H/surface/rollback")
[ "$C" = 422 ] && grep -q "the patched flow holds .* bytes" "$S/set.out" && cmp -s "$R/flows/lit.vjs" "$S/lit.before" \
  && ok "POST /surface/rollback: refused (422), with the cap, and nothing written" || ko "POST /surface/rollback past 1 MiB: $C $(head -c 200 "$S/set.out")"
C=$(curl -s -m 30 -o "$S/set.out" -w "%{http_code}" -X POST -H "Authorization: Bearer $OPER" \
  -H 'Content-Type: application/json' --data-binary @"$(args "{'file': 'flows/lit.vjs', 'name': 'A', 'value': 'y' * 1200000}")" \
  "$H/surface/set")
[ "$C" = 422 ] && grep -q "the patched flow holds .* bytes" "$S/set.out" && cmp -s "$R/flows/lit.vjs" "$S/lit.before" \
  && ok "POST /surface/set: refused (422), with the cap, and nothing written" || ko "POST /surface/set past 1 MiB: $C $(head -c 200 "$S/set.out")"

echo "── a run past its budget fails with an error that names it, and the runtime serves"
C=$(call vejas_time_travel "$(args "{'file': 'flows/route.vjs', 'candidate': $DOUBLE, 'n': 5}")")
[ "$C" = 200 ] && errors | matches "a value went past its size budget" \
  && ok "a text doubled 32 times: the run fails on the size budget" || ko "the doubling candidate: $C $(said | head -c 300)"
serving "the runtime serves after it"
T0=$(date +%s)
C=$(call vejas_time_travel "$(args "{'file': 'flows/route.vjs', 'candidate': $TURNS, 'n': 5}")")
[ "$C" = 200 ] && errors | matches "went past its budget of 10000000 steps" \
  && ok "a hundred million turns: the run fails on the step budget ($(( $(date +%s) - T0 )) s)" \
  || ko "the turns candidate: $C $(said | head -c 300)"
# the first event's run took the call's steps: the call runs no other
said | matches "share a budget of 10000000 steps, and those before took it: 1 of 3 events were compared" \
  && ok "the call stops there, and says how many events it compared" \
  || ko "the call's budget: $(said | grep -o '"stopped":"[^"]*"' | head -c 300)"
serving "the runtime serves after it"
# a literal that makes each run long: the replay stops as time travel does
C=$(call vejas_replay_literal "$(args "{'file': 'flows/loop.vjs', 'name': 'ITEMS', 'key': '-', 'value': list(range(300)), 'n': 5}")")
[ "$C" = 200 ] && said | matches "share a budget of 10000000 steps, and those before took it: 1 of 3 events were compared" \
  && ok "a literal's replay stops when its runs took the call's steps" \
  || ko "the replay's budget: $C $(said | head -c 300)"
serving "the runtime serves after it"
# the canary runs the candidate on the live tail, on a thread of its own
C=$(call vejas_canary_start "$(args "{'file': 'flows/route.vjs', 'candidate': $DOUBLE}")")
[ "$C" = 200 ] && said | matches "^OK" || ko "the canary did not start: $C $(said | head -c 200)"
sleep 0.5
nats -s "$URL" pub vx.route.in '{"id": 2}' > /dev/null 2>&1
seen=""
for _ in $(seq 100); do
  call vejas_canary_status "$(args "{'file': 'flows/route.vjs'}")" > /dev/null
  errors | matches "a value went past its size budget" && { seen=1; break; }
  sleep 0.1
done
[ -n "$seen" ] && ok "the canary's run fails on the size budget" || ko "the canary: $(said | head -c 300)"
serving "the runtime serves after it"
call vejas_canary_stop "$(args "{'file': 'flows/route.vjs'}")" > /dev/null
# a live run past its budget takes the path of a run that fails: its message
# comes back, and the runtime and the flow go on
nats -s "$URL" pub vx.grow.in '{"times": [1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]}' > /dev/null 2>&1
for _ in $(seq 100); do grep -q "size budget" "$S/rt.log" && break; sleep 0.1; done
grep -q "size budget" "$S/rt.log" && ok "a live run fails on the size budget, and says so" \
  || ko "the live run: $(grep -i grow "$S/rt.log" | tail -3)"
nats -s "$URL" sub vx.grow.out --count=1 --raw > "$S/grow.out" 2>/dev/null & SUB=$!
sleep 0.5
nats -s "$URL" pub vx.grow.in '{"times": [1, 1, 1]}' > /dev/null 2>&1
for _ in $(seq 100); do [ -s "$S/grow.out" ] && break; sleep 0.1; done
kill $SUB 2>/dev/null
grep -q '"n":8' "$S/grow.out" && ok "the flow runs the next message" || ko "the flow after its failure: $(cat "$S/grow.out")"
serving "the runtime serves after it"

echo "── a batch flow reads its event's fields in its loop and builds its list line by line"
# 10,000 lines, 0.7 MB: a read of a field copies the field and not the
# event, and the list grows where it is
python3 -c 'import json, sys
lines = [{"sku": "SKU-%06d" % i, "qty": i % 7 + 1, "note": "n" * 40} for i in range(10000)]
json.dump({"id": "o-1", "currency": "EUR", "lines": lines}, open(sys.argv[1], "w"))' "$S/order.json"
LAST='"last":{"currency":"EUR","qty":4,"sku":"SKU-009999"},"n":10000'
T0=$(date +%s%N)
C=$(call vejas_run_flow "$(args "{'file': 'flows/batch.vjs', 'input': json.load(open('$S/order.json'))}")")
MS=$(( ($(date +%s%N) - T0) / 1000000 ))
[ "$C" = 200 ] && said | matches "^OK" && said | matches -F "$LAST" \
  && ok "shown, on 10,000 lines: the list of 10,000 ($MS ms)" || ko "the batch flow, shown: $C $(said | head -c 300)"
nats -s "$URL" sub vx.batch.out --count=1 --raw > "$S/batch.out" 2>/dev/null & SUB=$!
sleep 0.5
T0=$(date +%s%N)
nats -s "$URL" pub vx.batch.in --force-stdin < "$S/order.json" > /dev/null 2>&1
for _ in $(seq 600); do [ -s "$S/batch.out" ] && break; sleep 0.1; done
MS=$(( ($(date +%s%N) - T0) / 1000000 ))
kill $SUB 2>/dev/null
grep -qF "$LAST" "$S/batch.out" && ok "live, on 10,000 lines: the list of 10,000 ($MS ms)" \
  || ko "the batch flow, live: $(head -c 300 "$S/batch.out") $(grep -i batch "$S/rt.log" | tail -2)"

echo "── the canaries keep 64 MiB of results at most between them, a stopped one's going first"
# each candidate emits a text of 8 MiB: each of its results takes 8 MiB of
# JSON, and seven of them fit in 64 MiB
EIGHT='"source \"vx.c@.in\"\ns = \"x\"\nfor i in [" + ",".join(["1"] * 23) + "]:\n  s = s + s\nend\nemit \"vx.c@.out\", {a: s}\n"'
# canary n: its results kept, and those it let go, from its status
kept(){ call vejas_canary_status "$(args "{'file': 'flows/c$1.vjs'}")" > /dev/null
  python3 -c 'import json, sys
r = json.loads(json.load(open(sys.argv[1]))["result"]["content"][0]["text"])
print(len(r.get("results", [])), r.get("dropped"))' "$S/rpc.out" 2>/dev/null; }
canary(){ # n: start a canary on flow cn, send it 5 events, and wait for its 5 results
  local C; C=$(call vejas_canary_start "$(args "{'file': 'flows/c$1.vjs', 'candidate': ($EIGHT).replace('@', '$1')}")")
  [ "$C" = 200 ] && said | matches "^OK" || ko "the canary on c$1 did not start: $C $(said | head -c 200)"
  sleep 0.5
  for id in 1 2 3 4 5; do nats -s "$URL" pub "vx.c$1.in" "{\"id\": $id}" > /dev/null 2>&1; done
  # each status holds up to 40 MiB: it is read twice a second
  for _ in $(seq 120); do [ "$(kept $1)" = "5 0" ] && break; sleep 0.5; done
}
# what a canary's thread held, from the line it logs when it ends
ended(){ grep "canary flow:c$1: ended" "$S/rt.log"; }
canary 1
[ "$(kept 1)" = "5 0" ] && ok "a canary keeps its 5 results of 8 MiB" || ko "the canary on c1: $(kept 1)"
call vejas_canary_stop "$(args "{'file': 'flows/c1.vjs'}")" > /dev/null
for _ in $(seq 100); do [ -n "$(ended 1)" ] && break; sleep 0.1; done
ended 1 | matches "the allocator gave the memory it freed back to the system" \
  && ok "its thread held more than 16 MiB: it gives the memory it freed back ($(ended 1 | grep -o '[0-9]* MiB'))" \
  || ko "the end of the canary on c1: $(ended 1)"
canary 2
[ "$(kept 2)" = "5 0" ] && [ "$(kept 1)" = "2 3" ] \
  && ok "a second canary's results take the room of the stopped one's: 2 of them kept, and dropped 3" \
  || ko "the two canaries: c1 $(kept 1), c2 $(kept 2) (results kept, dropped)"
call vejas_canary_stop "$(args "{'file': 'flows/c2.vjs'}")" > /dev/null
serving "the runtime serves after it"

echo "── at most VEJAS_CANARIES canaries run at once, 2 by default, whoever starts them"
# a candidate that runs fast: the places are what counts here
SAME='"source \"vx.c@.in\"\nemit \"vx.c@.out\", {id: id}\n"'
begin(){ call vejas_canary_start "$(args "{'file': 'flows/c$1.vjs', 'candidate': ($SAME).replace('@', '$1')}")"; }
slots(){ grep -c 'agent tools/call vejas_canary_start: refused (slots)' "$S/rt.log"; }
# the threads of the canaries stopped above give their places back once
# their runs end
for n in 1 2; do
  for _ in $(seq 100); do C=$(begin $n); [ "$C" = 200 ] && said | matches '^OK' && break; sleep 0.1; done
  [ "$C" = 200 ] && said | matches '^OK' || ko "the canary on c$n did not start: $C $(said | head -c 200)"
done
BEFORE=$(slots)
C=$(begin 3)
[ "$C" = 200 ] && said | matches '^ERR .*at most 2 canaries run at once (VEJAS_CANARIES)' \
  && ok "a third canary: refused, with the reason" || ko "a third canary: $C $(said | head -c 200)"
[ "$(slots)" = $((BEFORE + 1)) ] && ok "the agent's trace says slots" \
  || ko "the agent's trace: $(grep 'tools/call vejas_canary_start' "$S/rt.log" | tail -2)"
# a person's start through the panel takes the same places
C=$(curl -s -o "$S/panel.out" -w '%{http_code}' -X POST -H "Authorization: Bearer $OPER" \
  -H 'Content-Type: application/json' --data-binary @"$(args "{'file': 'flows/c3.vjs', 'candidate': ($SAME).replace('@', '3')}")" \
  "$H/surface/canary/start")
[ "$C" = 429 ] && grep -q 'at most 2 canaries run at once' "$S/panel.out" \
  && ok "the panel's start: refused ($C), with the reason" || ko "the panel's start: $C $(head -c 200 "$S/panel.out")"
call vejas_canary_stop "$(args "{'file': 'flows/c1.vjs'}")" > /dev/null
for _ in $(seq 100); do C=$(begin 3); [ "$C" = 200 ] && said | matches '^OK' && break; sleep 0.1; done
[ "$C" = 200 ] && said | matches '^OK' && ok "a canary stopped gives its place back" || ko "after a stop: $C $(said | head -c 200)"
for n in 2 3; do call vejas_canary_stop "$(args "{'file': 'flows/c$n.vjs'}")" > /dev/null; done
# these canaries ran a candidate that emits an id: they held little
for _ in $(seq 100); do [ "$(ended 3 | wc -l)" -ge 1 ] && break; sleep 0.1; done
LIGHT=$(ended 3)
[ -n "$LIGHT" ] && ! grep -q "gave" <<< "$LIGHT" \
  && ok "a canary whose thread held little gives nothing back ($(grep -o '[0-9]* MiB' <<< "$LIGHT"))" \
  || ko "the end of the canary on c3: $LIGHT"
serving "the runtime serves after it"
OUT=$(env "${CLEAN[@]}" VEJAS_CANARIES=65 NATS_URL="$URL" VEJAS_ROOT="$R" \
  VEJAS_HTTP_ADDR="127.0.0.1:$(free_port)" timeout 20 "$BIN" 2>&1); C=$?
[ "$C" = 1 ] && grep -q 'VEJAS_CANARIES is "65": .*from 1 to 64, .*Refusing to start' <<< "$OUT" \
  && ok "VEJAS_CANARIES=65: the start is refused, with why" || ko "VEJAS_CANARIES=65: exit $C, $(tail -2 <<< "$OUT")"

echo "── a canary the bus refuses a reader stops, and its status says why"
# a stream of another name, with the subjects of VEJAS: the bus makes none
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_STREAM=ELSEWHERE
state(){ call vejas_canary_status "$(args "{'file': 'flows/c$1.vjs'}")" > /dev/null
  python3 -c 'import json, sys
r = json.loads(json.load(open(sys.argv[1]))["result"]["content"][0]["text"])
print(r.get("running"), r.get("stop_reason"))' "$S/rpc.out" 2>/dev/null; }
C=$(begin 1)
[ "$C" = 200 ] && said | matches '^OK' || ko "the canary on c1 did not start: $C $(said | head -c 200)"
for _ in $(seq 100); do state 1 | matches '^False' && break; sleep 0.1; done
state 1 | matches "^False the bus refused the canary its reader" \
  && ok "its status: not running, and why ($(state 1 | cut -c 7-90))" || ko "the canary's status: $(state 1)"
C=$(begin 1)
[ "$C" = 200 ] && said | matches '^OK' && ok "a start on its flow is not refused as running" \
  || ko "a second start on c1: $C $(said | head -c 200)"

echo "── a canary whose reader's consumer is deleted stops, its status says why, and the runtime stays idle"
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT"
C=$(begin 1)
[ "$C" = 200 ] && said | matches '^OK' || ko "the canary on c1 did not start: $C $(said | head -c 200)"
# its reader: the consumer of the stream with no durable name, on c1's subject
reader(){ nats -s "$URL" req '$JS.API.CONSUMER.LIST.VEJAS' '{}' --raw 2>/dev/null | python3 -c 'import json, sys
for c in json.load(sys.stdin).get("consumers") or []:
    if not c["config"].get("durable_name") and c["config"].get("filter_subject") == "vx.c1.in":
        print(c["name"])' 2>/dev/null; }
READER=""
for _ in $(seq 100); do READER=$(reader); [ -n "$READER" ] && break; sleep 0.1; done
# the share of a core the runtime took over 3 s, in percent
busy(){ local t0 t1; t0=$(awk '{print $14 + $15}' "/proc/$RT/stat"); sleep 3
  t1=$(awk '{print $14 + $15}' "/proc/$RT/stat"); echo $(( (t1 - t0) * 100 / (3 * $(getconf CLK_TCK)) )); }
BEFORE=$(busy)
if [ -n "$READER" ] && nats -s "$URL" consumer rm VEJAS "$READER" -f > /dev/null 2>&1; then
  sleep 2
  AFTER=$(busy)
  [ $((AFTER - BEFORE)) -lt 15 ] \
    && ok "the runtime took ${AFTER}% of a core in the 3 s after its reader was deleted, ${BEFORE}% before" \
    || ko "the runtime took ${AFTER}% of a core in the 3 s after its reader was deleted, ${BEFORE}% before: the canary spins"
  state 1 | matches "^False the canary lost its reader: consumer gone" \
    && ok "its status: not running, and why ($(state 1 | cut -c 7-90))" || ko "the canary's status: $(state 1)"
  C=$(begin 1)
  AGAIN=""
  for _ in $(seq 100); do AGAIN=$(reader); [ -n "$AGAIN" ] && break; sleep 0.1; done
  [ "$C" = 200 ] && said | matches '^OK' && [ -n "$AGAIN" ] && [ "$AGAIN" != "$READER" ] \
    && ok "started again on its flow, it has a reader of its own again" \
    || ko "a start on c1 after: $C $(said | head -c 200), its reader '$AGAIN'"
else
  ko "the canary's reader on the stream was not found, or not deleted: '$READER'"
fi

echo "── two canaries and a time travel hold their results as JSON text"
# the candidate emits 28 copies of a list of 2^18 zeros on each message:
# 14 MiB of JSON that takes 224 MiB as values, within its run's 256 MiB.
# Held as values and copied after each run and on each status read, two
# canaries took 3 GiB here, and a time travel 1.4 GiB
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT"
FAT='"source \"vx.c@.in\"\na = [0]\nfor k in [" + ",".join(["1"] * 18) + "]:\n  a = a + a\nend\nfor k in [" + ",".join(["1"] * 28) + "]:\n  emit \"vx.c@.out\", {a: a}\nend\n"'
# the messages canary n ran, from its status
runs(){ call vejas_canary_status "$(args "{'file': 'flows/c$1.vjs'}")" > /dev/null
  python3 -c 'import json, sys
print(json.loads(json.load(open(sys.argv[1]))["result"]["content"][0]["text"]).get("events"))' "$S/rpc.out" 2>/dev/null; }
# the most the runtime held, in MiB
held(){ awk '/^VmHWM/ {print int($2 / 1024)}' "/proc/$RT/status" 2>/dev/null; }
for n in 1 2; do
  C=$(call vejas_canary_start "$(args "{'file': 'flows/c$n.vjs', 'candidate': ($FAT).replace('@', '$n')}")")
  [ "$C" = 200 ] && said | matches '^OK' || ko "the canary on c$n did not start: $C $(said | head -c 200)"
done
sleep 0.5
for id in 1 2 3; do for n in 1 2; do nats -s "$URL" pub "vx.c$n.in" "{\"id\": $id}" > /dev/null 2>&1; done; done
# their statuses are read twice a second until each ran its 3 messages
for _ in $(seq 240); do [ "$(runs 1)" = 3 ] && [ "$(runs 2)" = 3 ] && break; sleep 0.5; done
HELD=$(held)
[ "$(runs 1)" = 3 ] && [ "$(runs 2)" = 3 ] && [ "${HELD:-99999}" -lt 1200 ] \
  && ok "two canaries ran 3 messages each, their statuses read: the runtime held $HELD MiB at most" \
  || ko "two canaries: c1 ran $(runs 1), c2 $(runs 2), and the runtime held ${HELD:-?} MiB at most"
for n in 1 2; do call vejas_canary_stop "$(args "{'file': 'flows/c$n.vjs'}")" > /dev/null; done
# a runtime of its own, so that what it held at most is the time travel's
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT"
C=$(call vejas_time_travel "$(args "{'file': 'flows/c1.vjs', 'candidate': ($FAT).replace('@', '1'), 'n': 3}")")
HELD=$(held)
# the results it shows, from an answer of 42 MiB
TT=$(python3 -c 'import json, sys
r = json.load(open(sys.argv[1]))["result"]
print("ERR" if r.get("isError") else len(json.loads(r["content"][0]["text"]).get("results", [])))' "$S/rpc.out" 2>/dev/null)
[ "$C" = 200 ] && [ "$TT" = 3 ] && [ "${HELD:-99999}" -lt 800 ] \
  && ok "a time travel over 3 of them shows its 3 results: the runtime held $HELD MiB at most" \
  || ko "the time travel: $C, ${TT:-no} results, and the runtime held ${HELD:-?} MiB at most"
serving "the runtime serves after it"

echo "── the agent's requests in flight leave one slot to a request that is not the agent's"
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_HTTP_MAX_INFLIGHT=2 VEJAS_AGENT_CMD="$S/slow-cli"
# a call that holds its slot until the CLI it starts is told to answer
python3 -c 'import json; json.dump({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
  "params": {"name": "vejas_new_flow", "arguments": {"prompt": "a flow"}}}, open("'"$S"'/slow.in", "w"))'
curl -s -m 120 -o "$S/slow.out" -w "%{http_code}" -X POST -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $AGENT" --data-binary @"$S/slow.in" "$H/mcp" > "$S/slow.code" & SLOW=$!
for _ in $(seq 100); do [ -e "$S/cli.started" ] && break; sleep 0.1; done
[ -e "$S/cli.started" ] || ko "the slow call never started its CLI"
C=$(call vejas_topology "$(args '{}')")
[ "$C" = 429 ] && grep -q "holds at most 1 request in flight, so that one of the 2 request slots" "$S/rpc.out" \
  && ok "a second call of the agent: 429, with the reason" || ko "a second call of the agent: $C $(head -c 200 "$S/rpc.out")"
C=$(curl -s -m 10 -o /dev/null -w '%{http_code}' "$H/healthz")
[ "$C" = 200 ] && ok "/healthz is served (200)" || ko "/healthz while the agent holds its slot: $C"
C=$(curl -s -m 10 -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $OPER" "$H/topology")
[ "$C" = 200 ] && ok "the operator's read is served (200)" || ko "the operator while the agent holds its slot: $C"
# the client goes away: the call runs on, and holds its slot
kill $SLOW 2>/dev/null; wait $SLOW 2>/dev/null; SLOW=""
C=$(call vejas_topology "$(args '{}')")
[ "$C" = 429 ] && ok "its client gone, the call still holds its slot: 429" || ko "after the client went away: $C"
touch "$S/cli.go"
for _ in $(seq 100); do
  C=$(call vejas_topology "$(args '{}')")
  [ "$C" = 200 ] && break
  sleep 0.1
done
[ "$C" = 200 ] && ok "the call ended: the agent's next call is served (200)" || ko "after the slow call ended: $C"

echo "── the agent holds VEJAS_AGENT_INFLIGHT requests in flight at most, 2 by default"
OUT=$(env "${CLEAN[@]}" VEJAS_HTTP_MAX_INFLIGHT=4 VEJAS_AGENT_INFLIGHT=5 NATS_URL="$URL" VEJAS_ROOT="$R" \
  VEJAS_HTTP_ADDR="127.0.0.1:$(free_port)" timeout 20 "$BIN" 2>&1); C=$?
[ "$C" = 1 ] && grep -q 'VEJAS_AGENT_INFLIGHT is "5": .*from 1 to 4, .*Refusing to start' <<< "$OUT" \
  && ok "5 of 4 request slots: the start is refused, with why" || ko "VEJAS_AGENT_INFLIGHT=5 of 4 slots: exit $C, $(tail -2 <<< "$OUT")"
rm -f "$S/cli.started" "$S/cli.go"
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_CMD="$S/slow-cli"
# two calls that hold their slots until the CLIs they start are told to answer
for i in 1 2; do
  curl -s -m 120 -o "$S/slow$i.out" -w "%{http_code}" -X POST -H 'Content-Type: application/json' \
    -H "Authorization: Bearer $AGENT" --data-binary @"$S/slow.in" "$H/mcp" > "$S/slow$i.code" & SLOW="$SLOW $!"
done
started(){ cat "$S/cli.started" 2>/dev/null | wc -l; }
for _ in $(seq 100); do [ "$(started)" -ge 2 ] && break; sleep 0.1; done
[ "$(started)" -ge 2 ] || ko "the two slow calls never started their CLIs ($(started))"
C=$(call vejas_topology "$(args '{}')")
[ "$C" = 429 ] && grep -q "holds at most 2 requests in flight (VEJAS_AGENT_INFLIGHT)" "$S/rpc.out" \
  && ok "a third call of the agent, of 256 slots: 429, with the reason" || ko "a third call of the agent: $C $(head -c 200 "$S/rpc.out")"
C=$(curl -s -m 10 -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $OPER" "$H/topology")
[ "$C" = 200 ] && ok "the operator's read is served (200)" || ko "the operator while the agent holds its share: $C"
touch "$S/cli.go"
wait $SLOW 2>/dev/null; SLOW=""
[ "$(cat "$S/slow1.code" "$S/slow2.code")" = "200200" ] && ok "the two calls end (200, 200)" \
  || ko "the two slow calls: $(cat "$S/slow1.code" "$S/slow2.code")"
C=$(call vejas_topology "$(args '{}')")
[ "$C" = 200 ] && ok "the agent's next call is served (200)" || ko "after the two calls ended: $C"
# the share is what VEJAS_AGENT_INFLIGHT says
rm -f "$S/cli.started" "$S/cli.go"
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_CMD="$S/slow-cli" VEJAS_AGENT_INFLIGHT=1
curl -s -m 120 -o "$S/slow1.out" -w "%{http_code}" -X POST -H 'Content-Type: application/json' \
  -H "Authorization: Bearer $AGENT" --data-binary @"$S/slow.in" "$H/mcp" > "$S/slow1.code" & SLOW="$SLOW $!"
for _ in $(seq 100); do [ "$(started)" -ge 1 ] && break; sleep 0.1; done
C=$(call vejas_topology "$(args '{}')")
[ "$C" = 429 ] && grep -q "holds at most 1 request in flight (VEJAS_AGENT_INFLIGHT)" "$S/rpc.out" \
  && ok "VEJAS_AGENT_INFLIGHT=1: a second call of the agent, 429" || ko "VEJAS_AGENT_INFLIGHT=1, a second call: $C $(head -c 200 "$S/rpc.out")"
touch "$S/cli.go"
wait $SLOW 2>/dev/null; SLOW=""

echo "── what the runs hold together: what is refused comes back, and counts nothing"
R="$S/full"; mkdir -p "$R/flows" "$R/services"
# a system that answers /slow once it is told to, refuses /order, and fails
# /once a single time
cat > "$S/system.py" <<'PY'
import http.server, os, sys, time
base, failed = sys.argv[2], []
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        code = 200
        if self.path.startswith("/slow"):
            open(base + "/slow.called", "a").write("x")
            for _ in range(600):
                if os.path.exists(base + "/slow.go"):
                    break
                time.sleep(0.1)
        elif self.path.startswith("/order"):
            code = 503
        elif not failed:
            failed.append(1)
            code = 500
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")
    def log_message(self, *a):
        pass
class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
Server(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
PY
SP=$(free_port); python3 -I "$S/system.py" "$SP" "$S" 2> "$S/system.err" & SLOW="$!"
service(){ printf 'driver "http-rpc"\nURL = "http://127.0.0.1:%s/%s/{id}"\n%b' "$SP" "$1" "$2" > "$R/services/$1.vjs"; }
service slow 'TIMEOUT_MS = 60000\nWHEN_DOWN = "dead-letter"\n'
service order 'ATTEMPTS = 1\nPROBE_MAX_MS = 600000\nHEALTH_URL = "http://127.0.0.1:'"$SP"'/order/health"\n'
service once 'WHEN_DOWN = "dead-letter"\nATTEMPTS = 2\nDELAY_MS = 200\n'
# each of these runs holds 4 MiB and more, under a bound of 6: one at a time
BIG='s = "xxxxxxxxxxxxxxxx"
for i in [1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18]:
  s = s + s
end'
flow(){ printf '# flow: %s\n%s\n%s\n%s\n' "$1" "$2" "$BIG" "$3" > "$R/flows/$1.vjs"; }
flow holder 'source "vx.full.hold"' 'o = invoke slow(id: 1)
emit "vx.full.held", {n: len(s)}'
flow victim 'source "vx.full.victim"' 'try:
  o = invoke order(id: 1)
catch e:
  emit "vx.full.caught", {status: e.status}
end'
flow plain 'source "vx.full.plain"' 'o = invoke once(id: 1)
emit "vx.full.passed", {n: len(s)}'
flow shown 'source "vx.full.shown"' 'emit "vx.full.kept", {n: len(s)}'
flow page 'api "GET /full"' 'respond 200, {n: len(s)}'

start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_RUNS_MAX_BYTES=6291456
nats -s "$URL" sub 'vx.>' > "$S/heard" 2>&1 & NP="$NP $!"
heard(){ grep -c "Received on \"$1" "$S/heard"; }
until_true(){ for _ in $(seq 300); do eval "$1" && return 0; sleep 0.1; done; return 1; }
topology(){ curl -s -m 10 -H "Authorization: Bearer $OPER" "$H/topology"; }
# a unit's health and the first three words of its last error
health_of(){ topology | python3 -I -c '
import json, sys
unit = next(u for l in json.load(sys.stdin).values() if isinstance(l, list) for u in l if u.get("name") == sys.argv[1])
print(unit["health"], *(unit["last_error"] or "none").split()[:3])' "$1"; }
metric(){ curl -s -m 10 -H "Authorization: Bearer $OPER" "$H/metrics" | awk -v m="$1" '$1 == m {print $2}'; }
page(){ curl -s -m 30 -D "$S/page.head" -o "$S/page.out" -w "%{http_code}" "$H/api/full"; }
until_true '[ "$(topology | grep -o running | wc -l)" -ge 4 ] && grep -q Subscribing "$S/heard"' \
  || ko "the flows never ran: $(tail -5 "$S/rt.log")"
pub(){ nats -s "$URL" pub "vx.full.$1" '{"id": 1}' > /dev/null 2>&1; }
pub shown; until_true '[ "$(heard vx.full.kept)" = 1 ]' || ko "shown never ran"
SAME='open("'"$R"'/flows/shown.vjs").read().replace("n: len(s)", "n: len(s), m: 1")'
C=$(call vejas_canary_start "$(args "{'file': 'flows/shown.vjs', 'candidate': $SAME}")")
[ "$C" = 200 ] || ko "the canary did not start: $C $(said)"
C=$(page); [ "$C" = 200 ] && ok "with room, the api flow answers 200" || ko "the api flow with room: $C $(head -c 200 "$S/page.out")"
# the victim's message is held, then the holder takes its 4 MiB and keeps them
pub victim; until_true 'topology | matches -F "\"hold\":{"' || ko "the victim was never held"
pub hold; until_true '[ -s "$S/slow.called" ]' || ko "the holder never called"
C=$(page)
[ "$C" = 503 ] && grep -qi '^retry-after: 1' "$S/page.head" && grep -q VEJAS_RUNS_MAX_BYTES "$S/page.out" \
  && ok "the runs full, a request: 503, Retry-After: 1" || ko "a request with the runs full: $C $(head -c 200 "$S/page.out")"
C=$(call vejas_time_travel "$(args "{'file': 'flows/shown.vjs', 'candidate': $SAME}")")
[ "$C" = 503 ] && said | matches "^ERR .*VEJAS_RUNS_MAX_BYTES" \
  && ok "a time travel: 503, the tool's error, nothing compared" || ko "a time travel with the runs full: $C $(said | head -c 200)"
pub shown
until_true 'call vejas_canary_status "$(args "{\"file\": \"flows/shown.vjs\"}")" > /dev/null; said | matches "\"not_recorded\":1"'
said | matches '"changed":0.*"not_recorded":1' \
  && ok "the canary leaves the event out: not_recorded 1, changed 0" || ko "the canary with the runs full: $(said | head -c 300)"
pub plain; until_true 'grep -q "flow:plain: the runs hold" "$S/rt.log"' || ko "plain was not refused"
until_true '[ "$(health_of flow:plain)" = "failing the runs hold" ]' \
  && ok "a flow whose message finds no room is failing, and says why" || ko "flow:plain is $(health_of flow:plain)"
C=$(curl -s -m 30 -o "$S/release.out" -w "%{http_code}" -X POST -H "Authorization: Bearer $OPER" \
  -d '{"unit": "flow:victim"}' "$H/hold/release")
sleep 1.5
[ "$C" = 200 ] && [ "$(heard vx.full.caught)" = 0 ] && topology | matches -F '"hold":{' \
  && ok "a release with the runs full waits: the message is still held" \
  || ko "a release with the runs full: $C $(cat "$S/release.out"), heard $(heard vx.full.caught)"
touch "$S/slow.go"
until_true '[ "$(heard vx.full.caught)" = 1 ]' \
  && ok "there is room: the release reaches the catch" || ko "the release never reached the catch"
# its one failed call leaves it one of its two tries only if the refusals
# counted none
until_true '[ "$(heard vx.full.passed)" = 1 ]' && [ "$(heard vx.dlq)" = 0 ] \
  && ok "the message that came back passes, with no try counted" \
  || ko "plain: passed $(heard vx.full.passed), dead letters $(heard vx.dlq)"
until_true '[ "$(health_of flow:plain)" = "ok none" ]' \
  && ok "the flow is ok again, with no last error" || ko "flow:plain is $(health_of flow:plain)"
C=$(page); [ "$C" = 200 ] && ok "the same request a moment later: 200" || ko "the api flow once there is room: $C"
[ "$(metric vejas_runs_refused_total)" -ge 4 ] 2>/dev/null \
  && ok "vejas_runs_refused_total counts the refusals" || ko "vejas_runs_refused_total: $(metric vejas_runs_refused_total)"
until_true '[ "$(metric vejas_runs_held_bytes)" = 0 ]' \
  && ok "vejas_runs_held_bytes is back at 0" || ko "vejas_runs_held_bytes: $(metric vejas_runs_held_bytes)"
kill $SLOW 2>/dev/null; wait $SLOW 2>/dev/null; SLOW=""

if [ $fail -ne 0 ]; then
  echo "--- runtime log (tail)"; tail -20 "$S/rt.log"
  exit 1
fi
echo "NO CALL OF THE AGENT STOPS OR STARVES THE RUNTIME"
