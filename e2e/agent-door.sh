#!/bin/bash
# The agent's door (ADR-0045 point 7). The agent holds a credential of its
# own, VEJAS_AGENT_TOKEN:
#   - it opens /mcp and nothing else: every other route refuses it, a read,
#     an `api` flow and a human's route included;
#   - in governed mode /mcp takes it alone, refuses VEJAS_TOKEN, and without
#     it stays closed and says why, at start and on each request; outside
#     governed mode /mcp takes either;
#   - it differs from VEJAS_TOKEN and VEJAS_APPROVAL_TOKEN, and needs
#     VEJAS_TOKEN, or the runtime does not start; no process the runtime
#     starts inherits it, or reads it from the runtime's /proc entry;
#   - its calls have a rate (VEJAS_AGENT_RATE), and a governed batch holds 10
#     calls at most: past either, the call is refused with the reason. A
#     refused batch counts no call, and a call with no id counts;
#   - each call and request on it leaves a line in the log, never an
#     argument, and a count by outcome, a request past its slots or that
#     finds every slot held by others included; a refusal the rate does not
#     bound writes 20 lines a minute at most;
#   - in governed mode tools/list shows the door: the built-in tools it
#     serves and the tools flows declare. A tool lives in a file the runtime
#     runs, its name is what clients take, and a name two files give, or two
#     that differ only in case, serves neither;
#   - the sap_* tools reach the connector that runs the SAP bridge, and no
#     other.
# Every port is free and chosen at run time.
#   e2e/agent-door.sh
set -uo pipefail
cd "$(dirname "$0")/.."
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; SLOW=""
trap 'kill $RT $NP $SLOW 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

OPER="operator-tok-$$"; HUMAN="human-tok-$$"; AGENT="agent-tok-$$"

mkdir -p "$R/flows" "$R/services" "$R/connectors" "$R/packages/off/flows"
echo 'source "vx.x"' > "$R/flows/ok.vjs"
printf '# flow: lookup\nsource "vx.lookup.in"\ntool "look an order up"\nemit "vx.lookup.out", {id: id}\n' > "$R/flows/lookup.vjs"
printf 'source "vx.hidden"\ntool "a helper file"\nemit "vx.hidden.out", {}\n' > "$R/flows/_hidden.vjs"
printf 'ENABLED = false\n' > "$R/packages/off/package.vjs"
printf 'source "vx.off"\ntool "a disabled package"\nemit "vx.off.out", {}\n' > "$R/packages/off/flows/offtool.vjs"
printf 'source "vx.dup"\ntool "one of two"\nemit "vx.dup.out", {}\n' > "$R/flows/dup.vjs"
printf 'tool "the other of two"\nrespond 200, {}\n' > "$R/services/dup.vjs"
printf '# flow: echo\napi "POST /echo"\nrespond 200, {n: n}\n' > "$R/flows/echo.vjs"
printf '# flow: ping\napi "GET /ping"\nrespond 200, {ok: true}\n' > "$R/flows/ping.vjs"
# tool names a client may not take, and two that differ only in case
for stem in a.b Case case "$(printf 'x%.0s' $(seq 60))"; do
  printf 'tool "%s"\nrespond 200, {}\n' "$stem" > "$R/services/$stem.vjs"
done
# a child the runtime starts: it writes down the environment it was given,
# and what it reads of its parent's
printf '# connector: envdump\ndriver "exec-source"\nSUBJECT = "vx.envdump"\nINTERVAL_SECS = 3600\nCMD = "cat /proc/$PPID/environ > %s/parent.env 2> %s/parent.err; env > %s/child.env"\n' "$S" "$S" "$S" \
  > "$R/connectors/envdump.vjs"
# two request/reply programs: one is not the SAP bridge, one is named as it.
# Each writes down the requests it reads.
mkdir -p "$S/bin"
for prog in orders-rpc vejas-sap-rfc; do
  printf '#!/bin/sh\necho "{\\"ok\\": true, \\"ready\\": true}"\nwhile IFS= read -r line; do\n  printf "%%s\\n" "$line" >> %s/%s.req\n  echo "{\\"ok\\": true, \\"functions\\": []}"\ndone\n' "$S" "$prog" > "$S/bin/$prog"
  chmod +x "$S/bin/$prog"
done
printf '# connector: orders\ndriver "exec-rpc"\nREQUEST_SUBJECT = "vxrpc.orders"\nCMD = "%s/bin/orders-rpc"\n' "$S" > "$R/connectors/orders.vjs"
# an agent CLI, for vejas_new_flow: it writes down its environment, and a flow
printf '#!/bin/sh\nenv > %s/agent-cli.env\necho "source \\"vx.fresh\\""\n' "$S" > "$S/agent-cli"
chmod +x "$S/agent-cli"

# the environment a runtime starts from: none of the settings this script sets
CLEAN=(-u VEJAS_TOKEN -u VEJAS_APPROVAL_TOKEN -u VEJAS_AGENT_TOKEN -u VEJAS_AGENT_RATE
  -u VEJAS_REQUIRE_APPROVAL -u VEJAS_CLUSTER -u VEJAS_AGENT_CMD -u VEJAS_HTTP_MAX_INFLIGHT
  -u VEJAS_AGENT_INFLIGHT)

echo "── three credentials that are not all different stop the start"
# what the runtime must say as it refuses, then its environment; a runtime
# that starts instead is stopped after 10 s
refuses() {
  local want="$1"; shift
  env "${CLEAN[@]}" "$@" VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$(free_port)" \
    NATS_URL=nats://127.0.0.1:1 timeout 10 "$BIN" > "$S/start.log" 2>&1
  local code=$?
  [ "$code" = 1 ] && grep -qF "$want" "$S/start.log" && ! grep -qF -e "$AGENT" -e "$OPER" "$S/start.log" && return 0
  echo "    exit $code: $(tail -2 "$S/start.log")"
  return 1
}
GOV=(VEJAS_REQUIRE_APPROVAL=1)
refuses "VEJAS_AGENT_TOKEN and VEJAS_TOKEN are equal" "${GOV[@]}" VEJAS_TOKEN="$AGENT" \
  VEJAS_APPROVAL_TOKEN="$HUMAN" VEJAS_AGENT_TOKEN="$AGENT" \
  && ok "the agent's = VEJAS_TOKEN: refuses to start, governed" || ko "starts with the agent's = VEJAS_TOKEN"
refuses "VEJAS_AGENT_TOKEN and VEJAS_APPROVAL_TOKEN are equal" "${GOV[@]}" VEJAS_TOKEN="$OPER" \
  VEJAS_APPROVAL_TOKEN="$AGENT" VEJAS_AGENT_TOKEN="$AGENT" \
  && ok "the agent's = the approval token: refuses to start, governed" || ko "starts with the agent's = the approval token"
refuses "VEJAS_TOKEN and VEJAS_APPROVAL_TOKEN are equal" "${GOV[@]}" VEJAS_TOKEN="$OPER" \
  VEJAS_APPROVAL_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT" \
  && ok "VEJAS_TOKEN = the approval token: refuses to start, governed" || ko "starts with VEJAS_TOKEN = the approval token"
refuses "VEJAS_AGENT_TOKEN and VEJAS_TOKEN are equal" VEJAS_TOKEN="$AGENT" VEJAS_AGENT_TOKEN="$AGENT" \
  && ok "the agent's = VEJAS_TOKEN: refuses to start outside governed mode too" || ko "starts ungoverned with the agent's = VEJAS_TOKEN"
refuses "VEJAS_AGENT_TOKEN is set and VEJAS_TOKEN is not: refusing to start" VEJAS_AGENT_TOKEN="$AGENT" \
  && ok "the agent's credential without VEJAS_TOKEN: refuses to start, and says to set it" \
  || ko "starts with the agent's credential and no VEJAS_TOKEN"
for rate in abc 0 10001 "5 "; do
  refuses "VEJAS_AGENT_RATE is \"$rate\": " VEJAS_AGENT_RATE="$rate" \
    && ok "VEJAS_AGENT_RATE=\"$rate\": refuses to start, naming it" || ko "VEJAS_AGENT_RATE=\"$rate\" starts"
done

# a server of its own, on a port the system picks and its log names
nats-server -js -sd "$S/n" -a 127.0.0.1 -p -1 > "$S/nats.out" 2>&1 & NP=$!
NATS_PORT=""
for _ in $(seq 100); do
  NATS_PORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats.out" | grep -o '[0-9]*$')
  [ -n "$NATS_PORT" ] && break
  sleep 0.1
done
[ -n "$NATS_PORT" ] || { echo "nats-server never said its port" >&2; exit 1; }

# start a runtime on a free port with these settings: sets H and RT, the log
# in $S/rt.log
start() {
  [ -n "$RT" ] && { kill $RT 2>/dev/null; wait $RT 2>/dev/null; }
  local port; port=$(free_port); H="http://127.0.0.1:$port"
  : > "$S/rt.log"
  env "${CLEAN[@]}" "$@" NATS_URL="nats://127.0.0.1:$NATS_PORT" VEJAS_ROOT="$R" \
    VEJAS_HTTP_ADDR="127.0.0.1:$port" "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 200); do
    curl -sf -o /dev/null "$H/healthz" && return 0
    kill -0 $RT 2>/dev/null || { echo "the runtime exited: $(tail -3 "$S/rt.log")" >&2; exit 1; }
    sleep 0.1
  done
  echo "the runtime never answered: $(tail -5 "$S/rt.log")" >&2; exit 1
}
J=(-H 'Content-Type: application/json')
# POST a JSON-RPC body to /mcp: the bearer (or ""), the body. Prints the
# status; the answer is in $S/rpc.out.
rpc() {
  local auth=()
  [ -n "$1" ] && auth=(-H "Authorization: Bearer $1")
  curl -s -m 30 -o "$S/rpc.out" -w "%{http_code}" -X POST "${J[@]}" "${auth[@]}" -d "$2" "$H/mcp"
}
LIST='{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
call(){ # the tool, its arguments as JSON: the body of a tools/call
  python3 -c 'import json, sys; print(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
    "params": {"name": sys.argv[1], "arguments": json.loads(sys.argv[2])}}))' "$1" "${2:-{\}}"
}
# what a tools/call answered, from $S/rpc.out: "ERR <text>" or "OK <text>"
said(){ python3 -c 'import json, sys
r = json.load(open(sys.argv[1])).get("result", {})
print(("ERR " if r.get("isError") else "OK ") + r.get("content", [{}])[0].get("text", ""))' "$S/rpc.out"; }
# the tool names of a tools/list answer in $S/rpc.out, sorted, one line
names(){ python3 -c 'import json, sys
print(" ".join(sorted(t["name"] for t in json.load(open(sys.argv[1]))["result"]["tools"])))' "$S/rpc.out"; }
code(){ curl -s -o "$S/code.out" -w "%{http_code}" -m 20 "$@"; }

start VEJAS_REQUIRE_APPROVAL=1 VEJAS_TOKEN="$OPER" VEJAS_APPROVAL_TOKEN="$HUMAN" \
  VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_RATE=1000

echo "── in governed mode /mcp takes the agent's credential, and only it"
C=$(rpc "$OPER" "$LIST")
[ "$C" = 403 ] && grep -q "not VEJAS_TOKEN" "$S/rpc.out" \
  && ok "VEJAS_TOKEN refused ($C), with why" || ko "VEJAS_TOKEN on governed /mcp: $C $(head -c 160 "$S/rpc.out")"
for given in "" "$HUMAN"; do
  label="no credential"; [ -n "$given" ] && label="the approval token"
  C=$(rpc "$given" "$LIST")
  [ "$C" = 401 ] && ok "$label: refused ($C)" || ko "$label on governed /mcp: $C"
done
C=$(rpc "$AGENT" "$LIST")
[ "$C" = 200 ] && ok "the agent's credential: served ($C)" || ko "the agent's credential on /mcp: $C $(head -c 160 "$S/rpc.out")"

echo "── in governed mode tools/list shows the door"
DOOR="sap_describe sap_list vejas_canary_start vejas_canary_status vejas_canary_stop vejas_dlq
  vejas_drivers vejas_events vejas_graph vejas_language vejas_preview vejas_proposals vejas_propose
  vejas_read vejas_replay_literal vejas_run_flow vejas_secrets vejas_surface vejas_time_travel
  vejas_topology vejas_trace vejas_vpl_check flow_lookup"
WANT=$(echo $DOOR | tr ' ' '\n' | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $//')
GOT=$(names)
[ "$GOT" = "$WANT" ] && ok "the served built-in tools and flow_lookup, nothing else" \
  || ko "tools/list: $(LC_ALL=C comm -3 <(echo "$WANT" | tr ' ' '\n') <(echo "$GOT" | tr ' ' '\n') | tr '\n\t' ' +')"

echo "── a tool lives in a file the runtime runs, and its name is unique"
rpc "$AGENT" "$(call flow_lookup '{"id": 7}')" > /dev/null
case "$(said)" in "OK "*) ok "flow_lookup is served" ;; *) ko "flow_lookup: $(said | head -c 160)" ;; esac
for t in flow__hidden flow_off_offtool; do
  rpc "$AGENT" "$(call $t)" > /dev/null
  case "$(said)" in
    "ERR "*"not on the list"*) ok "$t is no tool" ;;
    *) ko "$t: $(said | head -c 160)" ;;
  esac
done
rpc "$AGENT" "$(call flow_dup)" > /dev/null
case "$(said)" in
  "ERR error: refused: the tool flow_dup is declared by flows/dup.vjs and services/dup.vjs"*) ok "flow_dup, two files: refused, naming both" ;;
  *) ko "flow_dup: $(said | head -c 200)" ;;
esac
grep -q "the tool flow_dup is declared by flows/dup.vjs and services/dup.vjs" "$S/rt.log" \
  && ok "the start says so too" || ko "the log says nothing of flow_dup"
LONG="flow_$(printf 'x%.0s' $(seq 60))"
for t in "flow_a.b:holds a character outside A-Z, a-z, 0-9, _ and -" "$LONG:takes 65 characters, and a client takes 64 at most" \
  "flow_case:the tools flow_Case and flow_case, one name to a client that ignores case, are declared by services/Case.vjs and services/case.vjs"; do
  name="${t%%:*}"; why="${t#*:}"
  rpc "$AGENT" "$(call "$name")" > /dev/null
  case "$(said)" in
    "ERR "*"$why"*) grep -qF "$why" "$S/rt.log" && ok "${name:0:12}: refused, with why, and the start says so" \
      || ko "the start says nothing of ${name:0:12}" ;;
    *) ko "${name:0:12}: $(said | head -c 200)" ;;
  esac
done

echo "── a governed batch holds 10 calls at most"
batch(){ python3 -c 'import json, sys
print(json.dumps([{"jsonrpc": "2.0", "id": i, "method": "ping"} for i in range(int(sys.argv[1]))]))' "$1"; }
C=$(rpc "$AGENT" "$(batch 11)")
[ "$C" = 400 ] && grep -q "at most 10 calls in one batch, and this one holds 11" "$S/rpc.out" \
  && ok "11 calls: refused whole ($C), with why" || ko "an 11-call batch: $C $(head -c 160 "$S/rpc.out")"
C=$(rpc "$AGENT" "$(batch 10)")
N=$(python3 -c 'import json, sys; print(len(json.load(open(sys.argv[1]))))' "$S/rpc.out" 2>/dev/null)
[ "$C" = 200 ] && [ "$N" = 10 ] && ok "10 calls: 10 answers" || ko "a 10-call batch: $C, $N answers"

echo "── the agent's credential opens nothing but /mcp"
AG=(-H "Authorization: Bearer $AGENT")
WRITES="/surface/set /surface/rollback /surface/replay /surface/timetravel /surface/canary/start
  /surface/canary/stop /flows/new /connectors/new /connectors/test /secrets/set /provision /file/set
  /fixture/set /events/golden /reload /dlq/replay /dlq/purge /hold/release /hold/probe
  /proposals/p1/approve /proposals/p1/reject /api/echo"
BAD=""
for route in $WRITES; do
  C=$(code -X POST "${J[@]}" "${AG[@]}" -d '{}' "$H$route")
  [ "$C" = 403 ] && grep -q "opens /mcp and nothing else" "$S/code.out" || BAD="$BAD $route:$C"
done
[ -z "$BAD" ] && ok "every route that writes: 403, with why ($(echo $WRITES | wc -w) routes)" || ko "the agent's credential on:$BAD"
C=$(code -X POST "${J[@]}" -H "X-Approval-Token: $AGENT" -d '{}' "$H/proposals/p1/approve")
[ "$C" = 401 ] && ok "as an approval token: refused ($C)" || ko "the agent's credential approves: $C"
for route in /topology /api/ping; do
  C=$(code "${AG[@]}" "$H$route"); OPEN=$(code "$H$route")
  [ "$C" = 403 ] && [ "$OPEN" = 200 ] && ok "GET $route: refused with it ($C), open without ($OPEN)" \
    || ko "GET $route: $C with the agent's credential, $OPEN without"
done

echo "── no process the runtime starts inherits a credential of the runtime"
for _ in $(seq 100); do [ -s "$S/child.env" ] && break; sleep 0.1; done
if [ -s "$S/child.env" ]; then
  LEAKS=$(grep -cE "^VEJAS_(TOKEN|APPROVAL_TOKEN|AGENT_TOKEN)=|$AGENT|$HUMAN|$OPER" "$S/child.env")
  [ "$LEAKS" = 0 ] && ok "an exec child: none of the three" || ko "an exec child inherited $LEAKS credential line(s)"
  # nor reads them from its parent, the runtime
  LEAKS=$(tr '\0' '\n' < "$S/parent.env" | grep -cE "^VEJAS_(TOKEN|APPROVAL_TOKEN|AGENT_TOKEN)=|$AGENT|$HUMAN|$OPER")
  [ "$LEAKS" = 0 ] && grep -q "Permission denied" "$S/parent.err" \
    && ok "nor reads them from /proc/<runtime>/environ: permission denied" \
    || ko "an exec child read $LEAKS credential line(s) from its parent: $(head -c 120 "$S/parent.err")"
else
  ko "the exec child never ran"
fi

echo "── the sap_* tools reach the connector that runs the SAP bridge, and no other"
rpc "$AGENT" "$(call sap_list '{"pattern": "Z*"}')" > /dev/null
case "$(said)" in
  "ERR error: no connector runs the SAP bridge: the sap_* tools reach only an exec-rpc connector whose CMD starts vejas-sap-rfc"*)
    [ ! -e "$S/orders-rpc.req" ] && ok "with none: refused, with why, and the other program read nothing" \
      || ko "orders-rpc read: $(head -c 120 "$S/orders-rpc.req")" ;;
  *) ko "sap_list with no bridge: $(said | head -c 200)" ;;
esac

echo "── each call and request of the agent leaves a line and a count"
MARK="arg-marker-$$"
rpc "$AGENT" "$(call vejas_read "{\"path\": \"flows/$MARK.vjs\"}")" > /dev/null
rpc "$AGENT" "$(call sap_call "{\"func\": \"$MARK\"}")" > /dev/null
DEEP=$(python3 -c 'import json; print(json.dumps({"file": "flows/lookup.vjs", "candidate": "source \"vx.lookup.in\"\nx = " + "(" * 20000 + "1" + ")" * 20000 + "\n"}))')
rpc "$AGENT" "$(call vejas_time_travel "$DEEP")" > /dev/null
curl -s -m 10 "$H/metrics" > "$S/metrics"
count(){ grep "^vejas_agent_calls_total{outcome=\"$1\"} " "$S/metrics" | awk '{print $2}'; }
lines(){ grep -c "^\[vejas\] agent $1" "$S/rt.log"; }
[ "$(lines 'tools/call vejas_read: served')" = 1 ] && ok "served: a line names the tool" || ko "no line for vejas_read: $(grep '\[vejas\] agent' "$S/rt.log" | tail -3)"
[ "$(lines 'tools/call sap_call: refused (door)')" = 1 ] && ok "refused by the door: a line" || ko "no line for sap_call"
[ "$(lines 'a batch of 11 calls: refused (batch)')" = 1 ] && [ "$(count batch)" = 1 ] \
  && ok "a batch past its bound: a line, and batch 1" || ko "the refused batch: $(lines 'a batch of 11 calls') line(s), batch $(count batch)"
[ "$(lines 'tools/call vejas_time_travel: served (budget)')" = 1 ] && [ "$(count budget)" = 1 ] \
  && ok "code past its depth: a line, and budget 1" || ko "the deep candidate: budget $(count budget)"
# 22 routes that write and 2 reads, on the agent's credential
[ "$(lines '[A-Z]* /[^:]*: refused (closed)')" = 20 ] && [ "$(count closed)" = 24 ] \
  && grep -q "more than 20 refusals (closed) in a minute: the next ones this minute are counted" "$S/rt.log" \
  && ok "24 closed routes: 20 lines, one that says the rest are counted, and closed 24" \
  || ko "closed routes: $(lines '[A-Z]* /[^:]*: refused (closed)') line(s), closed $(count closed)"
[ "$(count door)" -ge 6 ] && [ "$(count served)" -ge 10 ] && ok "door $(count door), served $(count served)" \
  || ko "door $(count door), served $(count served)"
grep -q "$MARK" "$S/rt.log" && ko "the log holds an argument: $(grep "$MARK" "$S/rt.log" | head -1)" || ok "no line holds an argument"

echo "── with one connector that runs the SAP bridge, the sap_* tools reach it"
printf '# connector: sap\ndriver "exec-rpc"\nREQUEST_SUBJECT = "vxrpc.sap"\nCMD = "%s/bin/vejas-sap-rfc"\n' "$S" > "$R/connectors/sap.vjs"
start VEJAS_REQUIRE_APPROVAL=1 VEJAS_TOKEN="$OPER" VEJAS_APPROVAL_TOKEN="$HUMAN" \
  VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_RATE=1000
for _ in $(seq 100); do grep -q "vejas-sap-rfc. serving vxrpc.sap" "$S/rt.log" && break; sleep 0.1; done
rpc "$AGENT" "$(call sap_list '{"pattern": "Z*"}')" > /dev/null
case "$(said)" in
  "OK "*) grep -q '"op":"list"' "$S/vejas-sap-rfc.req" 2>/dev/null && [ ! -e "$S/orders-rpc.req" ] \
      && ok "sap_list reaches the bridge, and the other program reads nothing" \
      || ko "the bridge read: $(head -c 120 "$S/vejas-sap-rfc.req" 2>/dev/null), the other: $(head -c 120 "$S/orders-rpc.req" 2>/dev/null)" ;;
  *) ko "sap_list with the bridge: $(said | head -c 200)" ;;
esac

echo "── past its rate, the agent's call is refused and nothing waits"
start VEJAS_REQUIRE_APPROVAL=1 VEJAS_TOKEN="$OPER" VEJAS_APPROVAL_TOKEN="$HUMAN" \
  VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_RATE=3
CODES=""
for _ in 1 2 3; do CODES="$CODES $(rpc "$AGENT" "$LIST")"; done
T0=$(date +%s.%N)
C=$(rpc "$AGENT" "$LIST")
SPENT=$(python3 -c "print(round($(date +%s.%N) - $T0, 2))")
[ "${CODES# }" = "200 200 200" ] && ok "3 calls in a minute at VEJAS_AGENT_RATE=3: served" || ko "the first 3 calls: $CODES"
[ "$C" = 429 ] && grep -q "takes at most 3 calls a minute (VEJAS_AGENT_RATE)" "$S/rpc.out" \
  && python3 -c "import sys; sys.exit(0 if $SPENT < 2 else 1)" \
  && ok "the 4th: refused ($C) in ${SPENT}s, with why" || ko "the 4th call: $C in ${SPENT}s, $(head -c 160 "$S/rpc.out")"
C=$(rpc "$AGENT" "$(batch 2)")
REFUSED=$(python3 -c 'import json, sys; print(sum("VEJAS_AGENT_RATE" in r.get("error", {}).get("message", "") for r in json.load(open(sys.argv[1]))))' "$S/rpc.out" 2>/dev/null)
[ "$REFUSED" = 2 ] && ok "a batch past it: each call refused" || ko "a batch past the rate: $C $(head -c 160 "$S/rpc.out")"
curl -s -m 10 "$H/metrics" > "$S/metrics"
[ "$(lines 'tools/list: refused (rate)')" = 1 ] && [ "$(lines 'ping: refused (rate)')" = 2 ] && [ "$(count rate)" = 3 ] \
  && ok "each call past the rate: a line, and rate 3" || ko "past the rate: rate $(count rate), $(grep -c 'refused (rate)' "$S/rt.log") line(s)"

echo "── a refused batch counts no call, and a call with no id counts"
start VEJAS_REQUIRE_APPROVAL=1 VEJAS_TOKEN="$OPER" VEJAS_APPROVAL_TOKEN="$HUMAN" \
  VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_RATE=3
C=$(rpc "$AGENT" "$(batch 11)")
CODES=""
for _ in 1 2 3; do CODES="$CODES $(rpc "$AGENT" "$LIST")"; done
[ "$C" = 400 ] && [ "${CODES# }" = "200 200 200" ] && ok "after an 11-call batch refused, 3 calls at a rate of 3: served" \
  || ko "after the refused batch: $C, then$CODES"
start VEJAS_REQUIRE_APPROVAL=1 VEJAS_TOKEN="$OPER" VEJAS_APPROVAL_TOKEN="$HUMAN" \
  VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_RATE=3
for _ in 1 2 3; do rpc "$AGENT" '{"jsonrpc": "2.0", "method": "tools/call", "params": {"name": "vejas_language"}}' > /dev/null; done
C=$(rpc "$AGENT" "$LIST")
[ "$C" = 429 ] && ok "after 3 calls with no id at a rate of 3, the 4th: refused ($C)" || ko "after 3 calls with no id: $C"

echo "── a request of the agent past its slots leaves a line and a count"
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_HTTP_MAX_INFLIGHT=1
C=$(rpc "$AGENT" "$LIST")
for _ in $(seq 50); do [ "$(lines 'POST /mcp: refused (slots)')" = 1 ] && break; sleep 0.1; done
curl -s -m 10 "$H/metrics" > "$S/metrics"
[ "$C" = 429 ] && [ "$(lines 'POST /mcp: refused (slots)')" = 1 ] && [ "$(count slots)" = 1 ] \
  && ok "at VEJAS_HTTP_MAX_INFLIGHT=1: 429, a line, and slots 1" || ko "past the slots: $C, slots $(count slots)"

echo "── a request of the agent that finds every slot held by others leaves a line and a count"
# a CLI that answers when it is told to: two calls of the operator hold both
# slots of a runtime set to two with it
printf '#!/bin/sh\necho started >> %s/cli.started\ni=0\nwhile [ ! -e %s/cli.go ] && [ $i -lt 600 ]; do sleep 0.1; i=$((i+1)); done\necho "source \\"vx.fresh\\""\n' \
  "$S" "$S" > "$S/slow-cli"
chmod +x "$S/slow-cli"
rm -f "$S/cli.started" "$S/cli.go"
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_HTTP_MAX_INFLIGHT=2 VEJAS_AGENT_CMD="$S/slow-cli"
NEW=$(call vejas_new_flow '{"prompt": "a flow"}')
for _ in 1 2; do
  curl -s -m 120 -o /dev/null -X POST "${J[@]}" -H "Authorization: Bearer $OPER" -d "$NEW" "$H/mcp" & SLOW="$SLOW $!"
done
started(){ cat "$S/cli.started" 2>/dev/null | wc -l; }
for _ in $(seq 100); do [ "$(started)" -ge 2 ] && break; sleep 0.1; done
HELD=$(started)
C=$(rpc "$AGENT" "$LIST")
for _ in $(seq 50); do [ "$(lines 'POST /mcp: refused (slots)')" = 1 ] && break; sleep 0.1; done
# /metrics takes a slot too: it is read once the operator's calls end
touch "$S/cli.go"
wait $SLOW 2>/dev/null; SLOW=""
curl -s -m 10 "$H/metrics" > "$S/metrics"
[ "$HELD" -ge 2 ] && [ "$C" = 503 ] && [ "$(lines 'POST /mcp: refused (slots)')" = 1 ] && [ "$(count slots)" = 1 ] \
  && ok "both slots held by the operator: the agent gets 503, a line, and slots 1" \
  || ko "every slot held by others: $C with $HELD calls held, $(lines 'POST /mcp: refused (slots)') line(s), slots $(count slots)"

echo "── in governed mode without the agent's credential, /mcp is closed and says why"
start VEJAS_REQUIRE_APPROVAL=1 VEJAS_TOKEN="$OPER" VEJAS_APPROVAL_TOKEN="$HUMAN"
grep -q "/mcp is closed: in governed mode it takes the agent's own credential" "$S/rt.log" \
  && ok "at start" || ko "the start says nothing: $(tail -3 "$S/rt.log")"
CLOSED=""
for given in "$OPER" "$AGENT" ""; do
  C=$(rpc "$given" "$LIST")
  [ "$C" = 403 ] && grep -q "/mcp is closed" "$S/rpc.out" || CLOSED="$CLOSED $C:$(head -c 80 "$S/rpc.out")"
done
[ -z "$CLOSED" ] && ok "on each request (403), whatever it carries" || ko "a request:$CLOSED"

echo "── outside governed mode /mcp takes VEJAS_TOKEN or the agent's credential"
start VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_CMD="$S/agent-cli"
C1=$(rpc "$OPER" "$LIST"); C2=$(rpc "$AGENT" "$LIST"); C3=$(rpc "$HUMAN" "$LIST"); C4=$(rpc "" "$LIST")
[ "$C1 $C2 $C3 $C4" = "200 200 401 401" ] && ok "VEJAS_TOKEN 200, the agent's 200, another 401, none 401" \
  || ko "VEJAS_TOKEN $C1, the agent's $C2, another $C3, none $C4"
C=$(code -X POST "${J[@]}" "${AG[@]}" -d '{}' "$H/reload")
[ "$C" = 403 ] && ok "the agent's credential on POST /reload: refused ($C)" || ko "the agent's credential reloads: $C"
rpc "$AGENT" "$(call vejas_new_flow '{"prompt": "a flow"}')" > /dev/null
for _ in $(seq 50); do [ -s "$S/agent-cli.env" ] && break; sleep 0.1; done
if [ -s "$S/agent-cli.env" ]; then
  LEAKS=$(grep -cE "^VEJAS_(TOKEN|APPROVAL_TOKEN|AGENT_TOKEN)=|$AGENT|$OPER" "$S/agent-cli.env")
  [ "$LEAKS" = 0 ] && ok "the agent CLI it starts: none of the credentials" || ko "the agent CLI inherited $LEAKS credential line(s)"
else
  ko "the agent CLI never ran: $(said | head -c 160)"
fi

[ $fail -eq 0 ] && echo "THE AGENT'S DOOR HOLDS" || echo "THE AGENT'S DOOR REGRESSED — do not ship"
exit $fail
