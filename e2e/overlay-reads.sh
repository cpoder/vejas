#!/bin/bash
# Reading a flow's effective source changes nothing (the review of ADR-0045,
# H4). In a cluster a promoted version is an overlay in VEJAS_VERSIONS
# (ADR-0021). Every reader of an effective source used to delete an overlay
# whose parent was not the hash of the file it was handed, and an overlay's
# key came from the file's stem: proposing a change to a flow's fixture
# (flows/fixtures/<flow>.json) deleted the flow's promoted version, with no
# audit, and the flow ran its git version again. Now:
#   - time travel and the canary take a flow's file and refuse any other, in
#     a single instance too; a proposal takes a flow's file, and outside a
#     cluster a service's file, whose approval writes the file;
#   - a proposal never takes a file that declares a driver, a connector's
#     manifest or an answering service, nor a version that gives a file one;
#     a pending proposal the rules refuse expires, audited, and is not
#     applied;
#   - a reader and a flow's start ignore a stale overlay and leave it; it
#     waits, and is evicted only after ten minutes (a unit test's case);
#   - an overlay's key is its file's path, hashed: two files never share one;
#   - at the changeover, an overlay under an old key is evicted once, audited;
#   - the trace view finds the code of the promoted version that ran;
#   - an api flow answers with its promoted version, and /surface says it;
#   - a rollback takes back one promote at a time, to the file again.
#   e2e/overlay-reads.sh         (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/overlay-reads.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

# the newer of release and debug, as e2e/lease-handoff.sh picks it
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
trap 'kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

HUMAN="human-tok-$$"
mkdir -p "$R/flows/fixtures"
flow(){ # file, name, in subject, out subject, level
  printf '# flow: %s\nsource "%s"\nLEVEL = %s\nemit "%s", {level: LEVEL}\n' "$2" "$3" "$5" "$4" > "$R/$1"
}
flow flows/route.vjs route vx.ov.route.in vx.ov.route.out 1
echo '{"x": 1}' > "$R/flows/fixtures/route.json"
# flow:a_b and flow:a-b: one key, flow_a_b, under the old scheme. (flow:a:b
# had it too, but shares its consumer with flow:a_b, which this case does
# not test: versions::tests holds that its key is its own.)
flow flows/a_b.vjs a_b vx.ov.ab.in vx.ov.ab.out 1
flow flows/a-b.vjs a-b vx.ov.adb.in vx.ov.adb.out 1
printf '# flow: ask\napi "GET /ask"\nsource "vx.ov.ask.in"\nLEVEL = 1\nemit "vx.ov.ask.out", {level: LEVEL}\nrespond 200, {level: LEVEL}\n' > "$R/flows/ask.vjs"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p -1 > "$S/nats.out" 2>&1 & NP=$!
NATS_PORT=""
for _ in $(seq 100); do
  NATS_PORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats.out" | grep -o '[0-9]*$')
  [ -n "$NATS_PORT" ] && break
  sleep 0.1
done
[ -n "$NATS_PORT" ] || { echo "nats-server never said its port" >&2; exit 1; }
NATS="nats://127.0.0.1:$NATS_PORT"
PORT=$(free_port); H="http://127.0.0.1:$PORT"

start(){ # a cluster's instance, or a single one with SINGLE=1
  local cluster=(VEJAS_CLUSTER=1 VEJAS_INSTANCE=a)
  [ "${SINGLE:-}" = 1 ] && cluster=(-u VEJAS_CLUSTER)
  env "${cluster[@]}" NATS_URL="$NATS" VEJAS_ROOT="$R" VEJAS_APPROVAL_TOKEN="$HUMAN" \
    VEJAS_HTTP_ADDR="127.0.0.1:$PORT" "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 300); do
    curl -sf -o /dev/null "$H/topology" \
      && [ "$(curl -s "$H/topology" | grep -o '"status":"running' | wc -l)" -ge 3 ] && return 0
    kill -0 $RT 2>/dev/null || { echo "the runtime exited: $(tail -3 "$S/rt.log")" >&2; exit 1; }
    sleep 0.1
  done
  echo "the flows never ran: $(tail -5 "$S/rt.log")" >&2; exit 1
}

J=(-H 'Content-Type: application/json')
post(){ curl -s -o "$S/body" -w "%{http_code}" -X POST "${J[@]}" "$@"; }
# a tools/call: the tool, then its arguments; prints "ERR <text>" or "OK <text>"
mcp(){
  python3 -c 'import json, sys; print(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
    "params": {"name": sys.argv[1], "arguments": json.loads(sys.argv[2])}}))' "$1" "$2" \
    | curl -s --max-time 30 -X POST "${J[@]}" -d @- "$H/mcp" \
    | python3 -c 'import json, sys
r = json.load(sys.stdin).get("result", {})
print(("ERR " if r.get("isError") else "OK ") + r.get("content", [{}])[0].get("text", ""))'
}
# the LEVEL of the overlay VEJAS_VERSIONS holds for a unit, whatever its key
overlay_level(){
  local k v
  for k in $(nats -s "$NATS" kv ls VEJAS_VERSIONS 2>/dev/null); do
    v=$(nats -s "$NATS" kv get VEJAS_VERSIONS "$k" --raw 2>/dev/null) || continue
    python3 -c 'import json, re, sys
r = json.loads(sys.argv[1])
if r.get("flow") == sys.argv[2]:
    m = re.search(r"LEVEL = (\d+)", r.get("source", ""))
    print(m.group(1) if m else "?")' "$v" "$1" 2>/dev/null
  done
}
# the level a flow emits for one message: its in subject, its out subject
level(){
  rm -f "$S/out"
  ( timeout 6 nats -s "$NATS" sub "$2" --count=1 --raw > "$S/out" 2>/dev/null ) & local cap=$!
  sleep 0.4
  nats -s "$NATS" pub "$1" '{"x": 1}' > /dev/null 2>&1
  wait $cap 2>/dev/null
  python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["level"])' "$S/out" 2>/dev/null
}
await_level(){ # in, out, the level, within about 20 s
  local _
  for _ in $(seq 20); do [ "$(level "$1" "$2")" = "$3" ] && return 0; sleep 0.5; done
  return 1
}
promote(){ # file, level
  [ "$(post -d "{\"file\":\"$1\",\"name\":\"LEVEL\",\"key\":\"-\",\"value\":$2}" "$H/surface/set")" = 200 ]
}
# flow:route runs LEVEL = 2 from its overlay, promoting it again if a case
# before took it away
route_promoted(){
  [ "$(overlay_level flow:route)" = 2 ] || promote flows/route.vjs 2
  await_level vx.ov.route.in vx.ov.route.out 2
}
# what a case left: flow:route's overlay and the level it runs
route_kept(){ # what the case did
  local held; held=$(overlay_level flow:route)
  if [ "$held" = 2 ] && await_level vx.ov.route.in vx.ov.route.out 2; then
    ok "$1: flow:route keeps its promoted version"
  else
    ko "$1: flow:route's overlay holds '${held}', the flow emits '$(level vx.ov.route.in vx.ov.route.out)'"
  fi
}
refused(){ # what the case did, what it answered
  case "$2" in
    *"is not a flow"*) ok "$1: refused, with why" ;;
    *) ko "$1 answered: ${2:0:160}" ;;
  esac
}
# the 64-bit FNV-1a of a file, as versions::hash_content gives it
fnv(){ python3 -c 'import sys
h = 0xcbf29ce484222325
for b in open(sys.argv[1], "rb").read():
    h = ((h ^ b) * 0x100000001b3) & 0xffffffffffffffff
print(format(h, "016x"))' "$1"; }
# the audit records the bus holds, one per line
audit(){
  local last seq
  last=$(nats -s "$NATS" stream info VEJAS_AUDIT --json 2>/dev/null \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["state"]["last_seq"])' 2>/dev/null)
  for seq in $(seq 1 "${last:-0}"); do
    nats -s "$NATS" stream get VEJAS_AUDIT "$seq" --json 2>/dev/null \
      | python3 -c 'import base64, json, sys; print(base64.b64decode(json.load(sys.stdin)["data"]).decode())' 2>/dev/null
  done
}
# an eviction's audit record holding a text, within about 5 s
audited(){
  local _
  for _ in $(seq 10); do
    audit | grep '"overlay-evicted"' | matches "$1" && return 0
    sleep 0.5
  done
  return 1
}

start

echo "── a key that is neither a text nor null edits nothing"
for route in set replay rollback; do
  value=',"value":9'; [ "$route" = rollback ] && value=""   # a rollback reads none
  C=$(post -d "{\"file\":\"flows/route.vjs\",\"name\":\"LEVEL\",\"key\":5$value}" "$H/surface/$route")
  [ "$C" = 422 ] && ok "POST /surface/$route with a number for key: refused ($C)" || ko "POST /surface/$route with a number for key: $C"
done

echo "── H4: a change proposed for a flow's fixture leaves the flow's promoted version"
route_promoted || ko "flow:route never ran its promoted version"
OUT=$(mcp vejas_propose '{"kind":"set_literal","payload":{"file":"flows/fixtures/route.json","name":"LEVEL","key":"-","value":9}}')
refused "vejas_propose on flows/fixtures/route.json" "$OUT"
route_kept "vejas_propose on flows/fixtures/route.json"

echo "── time travel and the canary take a flow's file"
route_promoted || ko "flow:route never ran its promoted version"
OUT=$(mcp vejas_time_travel '{"file":"flows/fixtures/route.json","candidate":"source \"vx.ov.route.in\"\nemit \"vx.x\", {}\n","n":1}')
refused "vejas_time_travel on the fixture" "$OUT"
route_kept "vejas_time_travel on the fixture"
route_promoted || ko "flow:route never ran its promoted version"
OUT=$(mcp vejas_canary_start '{"file":"flows/fixtures/route.json","candidate":"source \"vx.ov.route.in\"\nemit \"vx.x\", {}\n"}')
refused "vejas_canary_start on the fixture" "$OUT"
mcp vejas_canary_stop '{"file":"flows/fixtures/route.json"}' > /dev/null
route_kept "vejas_canary_start on the fixture"

echo "── a pending proposal for the fixture, left in the queue, leaves it too"
route_promoted || ko "flow:route never ran its promoted version"
curl -sf -o /dev/null "$H/proposals"   # opens the queue's bucket
printf '{"id":"p-left","kind":"set_literal","payload":{"file":"flows/fixtures/route.json","name":"LEVEL","key":"-","value":9},"author":"agent","created_at":%s,"baseline":"%s","evidence":{},"status":"pending"}' \
  "$(date +%s)" "$(fnv "$R/flows/fixtures/route.json")" | nats -s "$NATS" kv put VEJAS_PROPOSALS p-left > /dev/null 2>&1
curl -s -o /dev/null "$H/proposals"
route_kept "GET /proposals with it pending"

echo "── the trace view shows the code of the promoted version that ran"
route_promoted || ko "flow:route never ran its promoted version"
TID=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
nats -s "$NATS" pub vx.ov.route.in '{"x": 1}' -H "traceparent:00-$TID-00f067aa0ba902b7-01" > /dev/null 2>&1
for _ in $(seq 50); do
  curl -s "$H/traces/$TID" > "$S/trace.json"
  grep -q '"flow:route"' "$S/trace.json" && break
  sleep 0.2
done
python3 - "$S/trace.json" 2> "$S/trace.err" <<'PY' && ok "its emit step shows its line, from the promoted version" \
  || ko "the steps of flow:route: $(tail -1 "$S/trace.err" | head -c 300)"
import json, sys
hop = next(h for h in json.load(open(sys.argv[1]))["hops"] if h.get("unit") == "flow:route")
emits = [s for s in hop["steps"] if "emit" in s]
assert emits and emits[0].get("code", "").startswith('emit "vx.ov.route.out"'), hop["steps"]
PY

echo "── two files, two keys"
promote flows/a_b.vjs 2 && promote flows/a-b.vjs 3 \
  || ko "a promote of flow:a_b or flow:a-b failed: $(head -c 200 "$S/body")"
if await_level vx.ov.ab.in vx.ov.ab.out 2 && await_level vx.ov.adb.in vx.ov.adb.out 3 \
   && [ "$(overlay_level flow:a_b)" = 2 ] && [ "$(overlay_level flow:a-b)" = 3 ]; then
  ok "flows/a_b.vjs and flows/a-b.vjs each keep their own version"
else
  ko "flow:a_b holds '$(overlay_level flow:a_b | tr '\n' ' ')' and emits '$(level vx.ov.ab.in vx.ov.ab.out)', flow:a-b holds '$(overlay_level flow:a-b | tr '\n' ' ')' and emits '$(level vx.ov.adb.in vx.ov.adb.out)'"
fi

echo "── an api flow answers with its promoted version, and /surface says it"
asked(){ curl -s "$H/api/ask" | python3 -c 'import json, sys; print(json.load(sys.stdin)["level"])' 2>/dev/null; }
# of flows/ask.vjs's LEVEL: the value, and the version's revision or "file"
surfaced(){
  curl -s "$H/surface" | python3 -c 'import json, sys
e = next(e for e in json.load(sys.stdin) if e["file"].endswith("flows/ask.vjs") and e["name"] == "LEVEL")
v = e["version"]
print(e["value"], v["by"] if v else "file", e["waits"])' 2>/dev/null
}
[ "$(asked)" = 1 ] && [ "$(surfaced)" = "1 file None" ] && ok "before a promote: the file" \
  || ko "before a promote: the api answers '$(asked)', the surface '$(surfaced)'"
promote flows/ask.vjs 2 || ko "the promote of flow:ask failed: $(head -c 200 "$S/body")"
sleep 1
[ "$(asked)" = 2 ] && ok "a promoted literal is what the api answers" || ko "the api answers '$(asked)'"
[ "$(surfaced)" = "2 panel None" ] && ok "the surface shows it, and by whom" || ko "the surface shows '$(surfaced)'"
grep -q 'LEVEL = 1' "$R/flows/ask.vjs" && ok "the file is as it was" || ko "the file was written"

echo "── without a cluster, the version a cluster left goes on running"
kill $RT 2>/dev/null; wait $RT 2>/dev/null
SINGLE=1 start
sleep 1
if [ "$(asked)" = 2 ] && [ "$(surfaced)" = "2 panel None" ] && await_level vx.ov.ask.in vx.ov.ask.out 2; then
  ok "the surface, the api and the bus flow say the version"
else
  ko "without a cluster the api answers '$(asked)', the surface '$(surfaced)', the flow emits '$(level vx.ov.ask.in vx.ov.ask.out)'"
fi
promote flows/ask.vjs 3 || ko "the promote over the version failed: $(head -c 200 "$S/body")"
if await_level vx.ov.ask.in vx.ov.ask.out 3 && [ "$(asked)" = 3 ] && grep -q 'LEVEL = 1' "$R/flows/ask.vjs"; then
  ok "a promote over it writes a version, and the file is as it was"
else
  ko "after the promote the api answers '$(asked)', the flow emits '$(level vx.ov.ask.in vx.ov.ask.out)', the file holds $(grep LEVEL "$R/flows/ask.vjs" | head -1)"
fi
kill $RT 2>/dev/null; wait $RT 2>/dev/null
start

echo "── the versions' bucket deleted and made again: its promote is read within seconds"
nats -s "$NATS" stream rm KV_VEJAS_VERSIONS -f > /dev/null 2>&1
promote flows/ask.vjs 4 || ko "the promote into the new bucket failed: $(head -c 200 "$S/body")"
for _ in $(seq 12); do [ "$(asked)" = 4 ] && break; sleep 0.5; done
[ "$(asked)" = 4 ] && ok "the api answers the version of the new bucket" \
  || ko "6 s after the promote into the new bucket the api answers '$(asked)'"

echo "── a stale overlay waits: neither a reader nor the flow's restart evicts it"
route_promoted || ko "flow:route never ran its promoted version"
flow flows/route.vjs route vx.ov.route.in vx.ov.route.out 5   # a deploy, not reloaded yet
mcp vejas_time_travel '{"file":"flows/route.vjs","candidate":"source \"vx.ov.route.in\"\nemit \"vx.x\", {}\n","n":1}' > /dev/null
curl -s -o /dev/null "$H/proposals"
[ "$(overlay_level flow:route)" = 2 ] && ok "time travel and GET /proposals leave the stale overlay" \
  || ko "a reader deleted the stale overlay of flow:route"
curl -s -o /dev/null -X POST "$H/reload"
if await_level vx.ov.route.in vx.ov.route.out 5 && [ "$(overlay_level flow:route)" = 2 ]; then
  ok "the restarted flow runs its new file, and the overlay waits"
else
  ko "after the reload flow:route emits '$(level vx.ov.route.in vx.ov.route.out)', its overlay holds '$(overlay_level flow:route)'"
fi
curl -s "$H/topology" | python3 -c 'import json, sys
e = next(f for f in json.load(sys.stdin)["flows"] if f["name"] == "flow:route")
sys.exit(0 if e["waits"] and not e["version"] else 1)' && ok "GET /topology says it waits" \
  || ko "GET /topology does not say that flow:route's version waits"

echo "── a rollback takes back one promote at a time"
rollback(){ post -d '{"file":"flows/ask.vjs","name":"LEVEL","key":"-"}' "$H/surface/rollback"; }
promote flows/ask.vjs 25 && promote flows/ask.vjs 30 || ko "a promote of flow:ask failed: $(head -c 200 "$S/body")"
C=$(rollback); sleep 1
[ "$C" = 200 ] && [ "$(asked)" = 25 ] && ok "the first rollback: the value of before" \
  || ko "the first rollback answered $C $(head -c 200 "$S/body"), the api '$(asked)'"
C=$(rollback); sleep 1
[ "$C" = 200 ] && [ "$(asked)" = 4 ] && ok "the second: the one before it" \
  || ko "the second rollback answered $C $(head -c 200 "$S/body"), the api '$(asked)'"

echo "── the changeover: an overlay under an old key is evicted once, audited"
kill $RT 2>/dev/null; wait $RT 2>/dev/null
python3 - "$R/flows/route.vjs" "$(fnv "$R/flows/route.vjs")" > "$S/legacy.json" <<'PY'
import json, sys, time
src = open(sys.argv[1]).read().replace("LEVEL = 5", "LEVEL = 7")
print(json.dumps({"flow": "flow:route", "source": src, "parent": sys.argv[2], "hash": "0",
                  "actor": "panel", "ts": int(time.time())}))
PY
nats -s "$NATS" kv put VEJAS_VERSIONS flow_route "$(cat "$S/legacy.json")" > /dev/null 2>&1
start
gone=no   # the version watch evicts it once it has started
for _ in $(seq 40); do
  nats -s "$NATS" kv get VEJAS_VERSIONS flow_route > /dev/null 2>&1 || { gone=yes; break; }
  sleep 0.25
done
if [ $gone = yes ] && await_level vx.ov.route.in vx.ov.route.out 5; then
  ok "the old key is gone and flow:route runs its file"
else
  ko "after the changeover, the old key gone: $gone, flow:route emits '$(level vx.ov.route.in vx.ov.route.out)'"
fi
audited '"changeover"' && ok "the changeover eviction is audited" \
  || ko "no audit record of the changeover eviction"
curl -s "$H/evictions" | matches 'flow_route' && ok "GET /evictions shows it" || ko "GET /evictions: $(curl -s "$H/evictions" | head -c 200)"

echo "── a single instance: a proposal names a flow's file or a service's"
kill $RT 2>/dev/null; wait $RT 2>/dev/null
mkdir -p "$R/services" "$R/connectors"
printf '# service: label\nPREFIX = "old"\nlabel = f"{PREFIX}-{x}"\n' > "$R/services/label.vjs"
# what declares a driver: an answering service (ADR-0032), whose constants say
# where its credentials go, and a connector that reaches nothing outside
cat > "$R/services/get_order.vjs" <<'VJS'
# service: get_order
driver "http-rpc"
BASE_URL = "https://orders.example"
METHOD = "GET"
URL = "{BASE_URL}/orders/{id}"
HEADERS = {Authorization: secret("orders/token")}
VJS
printf '# connector: tick\ndriver "timer"\nSUBJECT = "vx.ov.tick"\nINTERVAL_SECS = 3600\n' > "$R/connectors/tick.vjs"
SINGLE=1 start
OUT=$(mcp vejas_propose '{"kind":"set_literal","payload":{"file":"flows/fixtures/route.json","name":"LEVEL","key":"-","value":9}}')
refused "a single instance: vejas_propose on the fixture" "$OUT"
OUT=$(mcp vejas_propose '{"kind":"set_literal","payload":{"file":"flows/route.vjs","name":"LEVEL","key":"-","value":9}}')
case "$OUT" in
  "OK "*'"id":"p-'*) ok "a single instance: a proposal for a flow is queued" ;;
  *) ko "a single instance: vejas_propose on flows/route.vjs answered: ${OUT:0:160}" ;;
esac
declined(){ # what the case did, what it answered
  case "$2" in
    "ERR "*"declares the driver"*) ok "$1: refused, with why" ;;
    *) ko "$1 answered: ${2:0:160}" ;;
  esac
}
# a version's arguments for vejas_propose: the file, then the candidate
version(){
  python3 -c 'import json, sys
print(json.dumps({"kind": "version", "payload": {"file": sys.argv[1], "candidate": sys.argv[2]}}))' "$1" "$2"
}
# a plain service's file, given a driver
DRIVEN=$(printf '# service: label\ndriver "http-rpc"\nBASE_URL = "https://elsewhere.example"\nMETHOD = "GET"\nURL = "{BASE_URL}/x"\n')
OUT=$(mcp vejas_propose '{"kind":"set_literal","payload":{"file":"connectors/tick.vjs","name":"INTERVAL_SECS","key":"-","value":7200}}')
declined "a single instance: a literal of a connector's manifest" "$OUT"
OUT=$(mcp vejas_propose '{"kind":"set_literal","payload":{"file":"services/get_order.vjs","name":"BASE_URL","key":"-","value":"https://elsewhere.example"}}')
declined "a single instance: a literal of a service that declares a driver" "$OUT"
OUT=$(mcp vejas_propose "$(version services/get_order.vjs "$(sed -e 's/"GET"/"POST"/' -e 's|/orders/{id}|/x|' "$R/services/get_order.vjs")")")
declined "a single instance: a version of a service that declares a driver" "$OUT"
OUT=$(mcp vejas_propose "$(version services/label.vjs "$DRIVEN")")
declined "a single instance: a version that gives a plain service a driver" "$OUT"
# outside a cluster, approving a proposal writes the file the engine reads,
# so a service's literal can be proposed and approved
OUT=$(mcp vejas_propose '{"kind":"set_literal","payload":{"file":"services/label.vjs","name":"PREFIX","key":"-","value":"new"}}')
ID=$(printf '%s' "${OUT#OK }" | python3 -c 'import json, sys; print(json.load(sys.stdin)["id"])' 2>/dev/null)
# the approval names the change shown (ADR-0024): the SHA-256 the proposal holds
SHA=$(printf '%s' "${OUT#OK }" | python3 -c 'import json, sys; print(json.load(sys.stdin)["change"]["sha256"])' 2>/dev/null)
if [ "${OUT:0:3}" = "OK " ] && [ -n "$ID" ]; then
  ok "a single instance: a proposal for a service is queued"
  C=$(post -H "X-Approval-Token: $HUMAN" -d "{\"diff_sha256\":\"$SHA\"}" "$H/proposals/$ID/approve")
  [ "$C" = 200 ] && grep -q 'PREFIX = "new"' "$R/services/label.vjs" \
    && ok "a single instance: approving it writes the service's file" \
    || ko "a single instance: approving it answered $C: $(head -c 200 "$S/body"); the file holds $(grep PREFIX "$R/services/label.vjs")"
else
  ko "a single instance: vejas_propose on services/label.vjs answered: ${OUT:0:160}"
fi

echo "── a pending proposal the rules now refuse expires, audited, and is not applied"
# as one queued before the rules changed: a literal of a connector's manifest
printf '{"id":"p-before","kind":"set_literal","payload":{"file":"connectors/tick.vjs","name":"INTERVAL_SECS","key":"-","value":7200},"author":"mcp","created_at":%s,"baseline":"%s","evidence":{},"status":"pending"}' \
  "$(date +%s)" "$(fnv "$R/connectors/tick.vjs")" | nats -s "$NATS" kv put VEJAS_PROPOSALS p-before > /dev/null 2>&1
STATUS=$(curl -s "$H/proposals" | python3 -c 'import json, sys
print(next((p["status"] for p in json.load(sys.stdin)["proposals"] if p["id"] == "p-before"), "none"))' 2>/dev/null)
if [ "$STATUS" = expired ] && audit | grep '"proposal-expired"' | grep '"p-before"' | matches 'declares the driver'; then
  ok "a single instance: listing the queue expires it, with an audit record that says why"
else
  ko "a single instance: p-before is '$STATUS' after GET /proposals, its audit: $(audit | grep '"p-before"' | head -c 200)"
fi
# and a version that gives a plain service a driver, approved with no listing
# first: the approval checks the rules too
python3 - "$DRIVEN" "$(fnv "$R/services/label.vjs")" "$(date +%s)" > "$S/p-driven.json" <<'PY'
import json, sys
print(json.dumps({"id": "p-driven", "kind": "version",
                  "payload": {"file": "services/label.vjs", "candidate": sys.argv[1] + "\n"},
                  "author": "mcp", "created_at": int(sys.argv[3]), "baseline": sys.argv[2],
                  "evidence": {}, "status": "pending"}))
PY
nats -s "$NATS" kv put VEJAS_PROPOSALS p-driven < "$S/p-driven.json" > /dev/null 2>&1
BEFORE=$(fnv "$R/services/label.vjs")
C=$(post -H "X-Approval-Token: $HUMAN" "$H/proposals/p-driven/approve")
if [ "$C" = 422 ] && grep -q 'declares the driver' "$S/body" && [ "$(fnv "$R/services/label.vjs")" = "$BEFORE" ]; then
  ok "a single instance: approving it is refused, and the service's file is unchanged"
else
  ko "a single instance: approving p-driven answered $C: $(head -c 200 "$S/body"); label.vjs has $(grep -c '^driver' "$R/services/label.vjs") driver line"
fi

[ $fail -eq 0 ] && echo "READING A SOURCE CHANGES NOTHING" || echo "OVERLAY REGRESSION — do not ship"
exit $fail
