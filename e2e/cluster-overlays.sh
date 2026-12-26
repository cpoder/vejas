#!/bin/bash
# In a cluster a promotion is a version overlay in VEJAS_VERSIONS (ADR-0021),
# and only a flow's supervisor reads one. The engine reads a service from its
# file and a connector reads its manifest, so an overlay of either changes
# nothing that runs while the audit and the queue say it did. A cluster
# refuses, with the reason:
#   - promoting a literal of a service (POST /surface/set),
#   - queuing a proposal for one (vejas_propose),
#   - approving a proposal for one left in the queue, a version or a literal;
# and a flow still promotes, and a literal that would make its flow pass the
# 1 MiB a call takes of code is refused there too. A version goes with its
# file, by an instance that had it: one with an empty workspace leaves it, one
# that runs the renamed flow evicts it.
#   e2e/cluster-overlays.sh          (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/cluster-overlays.sh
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
RT=""; RT2=""; NP=""
trap 'kill $RT $RT2 $NP 2>/dev/null; wait $RT $RT2 $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

HUMAN="human-tok-$$"
mkdir -p "$R/flows" "$R/services"
cat > "$R/flows/route.vjs" <<'VJS'
# flow: route
source "vx.cl.in"
LEVEL = 1
emit "vx.cl.out", {level: LEVEL}
VJS
cat > "$R/services/label.vjs" <<'VJS'
# service: label
PREFIX = "old"
label = f"{PREFIX}-{x}"
VJS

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
VEJAS_CLUSTER=1 VEJAS_INSTANCE=a NATS_URL="$NATS" VEJAS_ROOT="$R" VEJAS_APPROVAL_TOKEN="$HUMAN" \
  VEJAS_HTTP_ADDR="127.0.0.1:$PORT" "$BIN" > "$S/rt.log" 2>&1 & RT=$!
for _ in $(seq 200); do
  curl -sf -o /dev/null "$H/healthz" && break
  kill -0 $RT 2>/dev/null || { echo "the runtime exited: $(tail -3 "$S/rt.log")" >&2; exit 1; }
  sleep 0.1
done

J=(-H 'Content-Type: application/json')
post(){ curl -s -o "$S/body" -w "%{http_code}" -X POST "${J[@]}" "$@"; }
# the source of each overlay VEJAS_VERSIONS holds for a unit, whatever its key
overlay(){
  local k v
  for k in $(nats -s "$NATS" kv ls VEJAS_VERSIONS 2>/dev/null); do
    v=$(nats -s "$NATS" kv get VEJAS_VERSIONS "$k" --raw 2>/dev/null) || continue
    python3 -c 'import json, sys
r = json.loads(sys.argv[1])
if r.get("flow") == sys.argv[2]:
    print(r.get("source", ""))' "$v" "$1" 2>/dev/null
  done
}
# the 64-bit FNV-1a of a file, as versions::hash_content gives it
fnv(){ python3 -c 'import sys
h = 0xcbf29ce484222325
for b in open(sys.argv[1], "rb").read():
    h = ((h ^ b) * 0x100000001b3) & 0xffffffffffffffff
print(format(h, "016x"))' "$1"; }

echo "── a flow still promotes, as a version"
C=$(post -d '{"file":"flows/route.vjs","name":"LEVEL","key":"-","value":2}' "$H/surface/set")
[ "$C" = "200" ] && grep -q '"versioned":true' "$S/body" \
  && ok "flows/route.vjs promoted ($C)" || ko "a flow's promote: $C $(head -c 200 "$S/body")"
overlay flow:route | matches 'LEVEL = 2' && ok "its overlay holds the new value" || ko "no overlay for flow:route"

echo "── a literal that makes its flow pass 1 MiB is not promoted"
python3 -c 'import json, sys
args = {"file": "flows/route.vjs", "name": "LEVEL", "key": "-", "value": "x" * (1 << 20)}
json.dump({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "vejas_set_literal", "arguments": args}},
  open(sys.argv[1], "w"))
json.dump(args, open(sys.argv[2], "w"))' "$S/big-mcp.json" "$S/big-set.json"
C=$(post --data-binary @"$S/big-mcp.json" "$H/mcp")
grep -q '"isError":true' "$S/body" && grep -q 'the patched flow holds [0-9]* bytes, and a call takes at most 1024 KiB of code' "$S/body" \
  && ok "vejas_set_literal refused, with the cap" || ko "vejas_set_literal of 1 MiB and more: $C $(head -c 300 "$S/body")"
C=$(post --data-binary @"$S/big-set.json" "$H/surface/set")
[ "$C" = "422" ] && grep -q 'the patched flow holds [0-9]* bytes' "$S/body" \
  && ok "POST /surface/set refused ($C), with the cap" || ko "POST /surface/set of 1 MiB and more: $C $(head -c 300 "$S/body")"
overlay flow:route | matches 'LEVEL = 2' && ok "the overlay is still the one before" || ko "the overlay of flow:route changed"

echo "── a service's literal is not promoted"
C=$(post -d '{"file":"services/label.vjs","name":"PREFIX","key":"-","value":"new"}' "$H/surface/set")
[ "$C" = "422" ] && grep -q 'is not a flow' "$S/body" \
  && ok "refused, with why ($C)" || ko "a service's promote: $C $(head -c 200 "$S/body")"
[ -z "$(overlay flow:label)" ] && ok "no overlay written" || ko "an overlay of services/label.vjs was written"

echo "── a proposal for a service is not queued"
CAND='# service: label\nPREFIX = \"new\"\nlabel = f\"{PREFIX}-{x}\"\n'
C=$(post -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"vejas_propose\",\"arguments\":{\"kind\":\"version\",\"payload\":{\"file\":\"services/label.vjs\",\"candidate\":\"$CAND\"}}}}" "$H/mcp")
grep -q '"isError":true' "$S/body" && grep -q 'is not a flow' "$S/body" \
  && ok "vejas_propose refused, with why" || ko "vejas_propose on a service: $(head -c 300 "$S/body")"

echo "── a proposal for a service left in the queue is not approved"
curl -sf -o /dev/null "$H/proposals"   # opens the queue's bucket
BASE=$(fnv "$R/services/label.vjs")
put_proposal(){ # id kind payload
  printf '{"id":"%s","kind":"%s","payload":%s,"author":"agent","created_at":%s,"baseline":"%s","evidence":{},"status":"pending"}' \
    "$1" "$2" "$3" "$(date +%s)" "$BASE" | nats -s "$NATS" kv put VEJAS_PROPOSALS "$1" > /dev/null 2>&1
}
put_proposal p-left-version version "{\"file\":\"services/label.vjs\",\"candidate\":\"$CAND\"}"
put_proposal p-left-literal set_literal '{"file":"services/label.vjs","name":"PREFIX","key":"-","value":"new"}'
for id in p-left-version p-left-literal; do
  C=$(post -H "X-Approval-Token: $HUMAN" "$H/proposals/$id/approve")
  [ "$C" = "422" ] && grep -q 'is not a flow' "$S/body" \
    && ok "$id: approval refused, with why ($C)" || ko "$id approved: $C $(head -c 200 "$S/body")"
done
[ -z "$(overlay flow:label)" ] && ok "no overlay written" || ko "an approval wrote an overlay of services/label.vjs"

echo "── an instance that never had the file leaves its version"
mkdir "$S/empty"; PORT2=$(free_port)
NATS_URL="$NATS" VEJAS_ROOT="$S/empty" VEJAS_HTTP_ADDR="127.0.0.1:$PORT2" "$BIN" > "$S/rt2.log" 2>&1 & RT2=$!
for _ in $(seq 200); do curl -sf -o /dev/null "http://127.0.0.1:$PORT2/healthz" && break; sleep 0.1; done
sleep 4
overlay flow:route | matches 'LEVEL = 2' && ok "a runtime with an empty workspace takes no version away" \
  || ko "the version is gone: $(grep EVICTED "$S/rt2.log" | head -c 300)"
kill $RT2; wait $RT2 2>/dev/null; RT2=""

echo "── a renamed flow runs its own values"
kill $RT; wait $RT 2>/dev/null
mv "$R/flows/route.vjs" "$R/flows/way.vjs"
NATS_URL="$NATS" VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" "$BIN" > "$S/rt.log" 2>&1 & RT=$!
for _ in $(seq 150); do curl -s "$H/evictions" | matches 'file-gone' && break; sleep 0.1; done
curl -s "$H/evictions" | matches 'file-gone' && ok "the version of its former file is evicted, and /evictions says why" \
  || ko "GET /evictions: $(curl -s "$H/evictions" | head -c 300)"
[ -z "$(overlay flow:route)" ] && ok "no version of the former file is left" || ko "the version of flows/route.vjs is still there"

[ $fail -eq 0 ] && echo "A CLUSTER PROMOTES FLOWS ONLY" || echo "CLUSTER OVERLAY REGRESSION — do not ship"
exit $fail
