#!/bin/bash
# The agent's code has a bound (ADR-0045 point 7):
#   - code that nests deeper than the parser's limit is refused, and the
#     refusal names the limit;
#   - a call takes at most 1 MiB of code.
# The runtime runs under a memory limit (ulimit -v), as a host may give it
# one.
# Every port is free and chosen at run time.
#   e2e/run-budget.sh
set -uo pipefail
cd "$(dirname "$0")/.."
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
trap 'kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

OPER="operator-tok-$$"; AGENT="agent-tok-$$"
# the address space the runtime may take, in KiB
VMEM=${VMEM:-3000000}

mkdir -p "$R/flows"
cat > "$R/flows/route.vjs" <<'VJS'
# flow: route
source "vx.route.in"
tool "route an order"
emit "vx.route.out", {id: id}
VJS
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
  -u VEJAS_REQUIRE_APPROVAL -u VEJAS_CLUSTER -u VEJAS_AGENT_CMD)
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
# arguments as a JSON file, from python: the expression after `args =`
args(){ python3 -c "import json; args = $1; json.dump(args, open('$S/args.json', 'w'))"; echo "$S/args.json"; }
serving(){ # label: the runtime is alive and answers
  if kill -0 $RT 2>/dev/null && [ "$(curl -s -m 10 -o /dev/null -w '%{http_code}' "$H/healthz")" = 200 ]; then
    ok "$1"
  else
    ko "$1: the runtime is gone ($(tail -3 "$S/rt.log"))"
  fi
}

# the reviewer's candidate (#101) that nests 20,000 parentheses
DEEP='"source \"vx.route.in\"\nx = " + "(" * 20000 + "1" + ")" * 20000 + "\nemit \"vx.route.out\", {}\n"'
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT"
# the stream exists once the flow runs, and the canary reads it
for _ in $(seq 100); do
  call vejas_topology "$(args '{}')" > /dev/null
  grep -q 'running' "$S/rpc.out" && break
  sleep 0.1
done

echo "── code that nests deeper than the parser's limit is refused"
for tool in vejas_time_travel vejas_canary_start; do
  C=$(call $tool "$(args "{'file': 'flows/route.vjs', 'candidate': $DEEP, 'n': 5}")")
  [ "$C" = 200 ] && said | grep -q "^ERR .*nests deeper than 64 levels" \
    && ok "$tool: refused, with the limit" || ko "$tool on 20,000 parentheses: $C $(said | head -c 200)"
  serving "the runtime serves after it"
done
C=$(call vejas_propose "$(args "{'kind': 'version', 'payload': {'file': 'flows/route.vjs', 'candidate': $DEEP}}")")
[ "$C" = 200 ] && said | grep -q "^ERR .*nests deeper than 64 levels" \
  && ok "vejas_propose: refused, with the limit" || ko "vejas_propose on 20,000 parentheses: $C $(said | head -c 200)"
serving "the runtime serves after it"

echo "── a call takes 1 MiB of code at most"
BIG='"source \"vx.route.in\"\n# " + "x" * (1 << 20) + "\nemit \"vx.route.out\", {}\n"'
for tool in vejas_time_travel vejas_canary_start; do
  C=$(call $tool "$(args "{'file': 'flows/route.vjs', 'candidate': $BIG}")")
  [ "$C" = 200 ] && said | grep -q "^ERR .*the candidate holds .* bytes, and a call takes at most 1024 KiB of code" \
    && ok "$tool: refused, with the cap" || ko "$tool on 1 MiB and more: $C $(said | head -c 200)"
done
C=$(call vejas_propose "$(args "{'kind': 'version', 'payload': {'file': 'flows/route.vjs', 'candidate': $BIG}}")")
[ "$C" = 200 ] && said | grep -q "^ERR .*the candidate holds .* bytes" \
  && ok "vejas_propose: refused, with the cap" || ko "vejas_propose on 1 MiB and more: $C $(said | head -c 200)"
C=$(call vejas_write_flow "$(args "{'path': 'flows/big.vjs', 'content': $BIG}")")
[ "$C" = 200 ] && said | grep -q "^ERR .*the content holds .* bytes" && [ ! -e "$R/flows/big.vjs" ] \
  && ok "vejas_write_flow: refused, with the cap, and nothing written" || ko "vejas_write_flow on 1 MiB and more: $C $(said | head -c 200)"
# the panel's editor, on the operator's credential
C=$(curl -s -m 30 -o "$S/set.out" -w "%{http_code}" -X POST -H "Authorization: Bearer $OPER" \
  -H 'Content-Type: application/json' --data-binary @"$(args "{'path': 'flows/big.vjs', 'content': $BIG}")" "$H/file/set")
[ "$C" = 422 ] && grep -q "the content holds .* bytes" "$S/set.out" && [ ! -e "$R/flows/big.vjs" ] \
  && ok "POST /file/set: refused (422), with the cap, and nothing written" || ko "POST /file/set on 1 MiB and more: $C $(head -c 200 "$S/set.out")"

if [ $fail -ne 0 ]; then
  echo "--- runtime log (tail)"; tail -20 "$S/rt.log"
  exit 1
fi
echo "THE AGENT'S CODE HAS A BOUND"
