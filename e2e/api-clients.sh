#!/bin/bash
# Named clients of the API flows (ADR-0049). With VEJAS_API_CLIENTS_FILE set,
# /api asks every request for a credential: a client's key opens its own routes
# and nothing else, VEJAS_TOKEN every flow, the read token a GET flow that
# writes nothing. The flow and the trace say which client asked.
#   e2e/api-clients.sh          VEJAS_BIN, NPORT and PORT may be set
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${VEJAS_BIN:-${BIN:-core/target/release/vejas-runtime}}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NPORT="${NPORT:-4386}"; PORT="${PORT:-8799}"
ports_free "$NPORT" "$PORT" || exit 1
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
trap 'kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

OPER="operator-tok-$$"; READ="reader-tok-$$"
CRM="crm-key-$$-7f3a"; SHOP="shop-key-$$-91bc"
hash() { printf %s "$1" | sha256sum | cut -d' ' -f1; }
H="http://127.0.0.1:$PORT"
export NATS_URL="nats://127.0.0.1:$NPORT"
unset VEJAS_TOKEN VEJAS_READ_TOKEN VEJAS_APPROVAL_TOKEN VEJAS_AGENT_TOKEN VEJAS_REQUIRE_APPROVAL VEJAS_PUBLIC VEJAS_API_CLIENTS_FILE

mkdir -p "$R/flows" "$R/connectors"
printf 'api "GET /orders/{id}"\nrespond 200, {caller: request.caller}\n' > "$R/flows/order_get.vjs"
printf 'api "POST /orders"\nemit "vx.api.clients", {by: request.caller}\nrespond 201, {caller: request.caller}\n' > "$R/flows/order_create.vjs"
printf 'api "GET /stock"\nrespond 200, {caller: request.caller}\n' > "$R/flows/stock.vjs"

clients() { printf '%s' "$1" > "$S/clients.json"; }
CRM_ENTRY="\"crm\": {\"keys\": [\"$(hash "$CRM")\"], \"routes\": [\"GET /orders/*\", \"POST /orders\"]}"
SHOP_ENTRY="\"shop-eu\": {\"keys\": [\"$(hash "$SHOP")\"], \"routes\": [\"GET /stock\", \"GET /nowhere\"]}"
BOTH="{$CRM_ENTRY, $SHOP_ENTRY}"
clients "$BOTH"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p "$NPORT" > "$S/nats.out" 2>&1 & NP=$!
# the runtime starts once the bus listens: a flow that emits answers 503 before
for _ in $(seq 200); do
  matches -F "Listening for client connections on 127.0.0.1:$NPORT" < "$S/nats.out" && break
  sleep 0.1
done
matches -F "Listening for client connections on 127.0.0.1:$NPORT" < "$S/nats.out" || { echo "nats-server never listened: $(tail -3 "$S/nats.out")" >&2; exit 1; }

env VEJAS_TOKEN="$OPER" VEJAS_READ_TOKEN="$READ" VEJAS_API_CLIENTS_FILE="$S/clients.json" VEJAS_TENANT=t1 \
  VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" "$BIN" > "$S/rt.log" 2>&1 & RT=$!
up=""
for _ in $(seq 200); do
  curl -s -m 2 -o /dev/null "$H/healthz" && { up=1; break; }
  kill -0 $RT 2>/dev/null || break
  sleep 0.1
done
[ -n "$up" ] || { echo "the runtime never answered: $(tail -3 "$S/rt.log")" >&2; exit 1; }

bearer() { echo "Authorization: Bearer $1"; }
code() { curl -s -m 10 -o "$S/body" -D "$S/head" -w "%{http_code}" "$@"; }
# is WANT WHAT CURL-ARGUMENTS...
is() {
  local want="$1" what="$2" got; shift 2
  got=$(code "$@")
  [ "$got" = "$want" ] && ok "$what ($got)" || ko "$what: $got, not $want: $(cat "$S/body")"
}
# says TEXT WHAT: the last answer holds TEXT
says() { matches -F "$1" < "$S/body" && ok "$2" || ko "$2: $(cat "$S/body")"; }
get() { local who="$1" path="$2"; shift 2; code -H "$(bearer "$who")" "$H$path" "$@"; }

echo "── the start says who the clients are"
[ "$(grep -c -F "[vejas] api clients: crm" "$S/rt.log")" = 1 ] && ok "once" || ko "not said once"
matches -F "[vejas] api clients: crm (2 routes), shop-eu (2 routes)" < "$S/rt.log" && ok "their names" || ko "no line: $(cat "$S/rt.log")"
matches -F "api client shop-eu has a route that no flow declares, GET /nowhere" < "$S/rt.log" && ok "the route no flow declares" || ko "not said"
VEJAS_API_CLIENTS_FILE="$S/clients.json" "$BIN" check "$R" > "$S/check.log" 2>&1
[ $? = 0 ] && matches -F "no flow declares, GET /nowhere" < "$S/check.log" && ok "check says it too" || ko "check: $(cat "$S/check.log")"

echo "── each client, its routes and the other's"
TRACE="4bf92f3577b34da6a3ce929d0e0e4736"
is 200 "crm on its GET" -H "$(bearer "$CRM")" -H "traceparent: 00-$TRACE-00f067aa0ba902b7-01" "$H/api/orders/7"
says '"caller":"crm"' "the flow reads who asked"
is 201 "crm on its POST" -X POST -H "$(bearer "$CRM")" -d '{}' "$H/api/orders"
is 403 "crm on shop-eu's route" -H "$(bearer "$CRM")" "$H/api/stock"
says '"route":"GET /stock"' "the route is named as declared"
is 200 "shop-eu on its GET" -H "$(bearer "$SHOP")" "$H/api/stock"
is 403 "shop-eu on crm's GET" -H "$(bearer "$SHOP")" "$H/api/orders/7"
says '"route":"GET /orders/{id}"' "the route is named as declared"
is 403 "shop-eu on crm's POST" -X POST -H "$(bearer "$SHOP")" -d '{}' "$H/api/orders"
is 404 "a client on a path no flow declares" -H "$(bearer "$CRM")" "$H/api/nowhere/x"

echo "── without a known credential"
is 401 "none, a GET flow" "$H/api/orders/7"
matches -i -F 'WWW-Authenticate: Bearer realm="vejas-api"' < "$S/head" && ok "its realm" || ko "no realm: $(cat "$S/head")"
is 401 "none, a path that does not exist" "$H/api/nowhere/x"
is 401 "a wrong key" -H "$(bearer "not-$CRM")" "$H/api/orders/7"
is 401 "the hash in place of the key" -H "$(bearer "$(hash "$CRM")")" "$H/api/orders/7"
is 401 "none, openapi.json" "$H/api/openapi.json"

echo "── VEJAS_TOKEN and the read token as before"
is 200 "VEJAS_TOKEN, a GET flow" -H "$(bearer "$OPER")" "$H/api/stock"
says '"caller":null' "no client's name"
is 201 "VEJAS_TOKEN, a POST flow" -X POST -H "$(bearer "$OPER")" -d '{}' "$H/api/orders"
is 200 "the read token, a GET flow that writes nothing" -H "$(bearer "$READ")" "$H/api/stock"
is 401 "the read token, a POST flow" -X POST -H "$(bearer "$READ")" -d '{}' "$H/api/orders"

echo "── a client's key opens /api and nothing else"
for path in /topology /traces?search=x /file?path=flows/stock.vjs; do
  is 401 "GET $path" -H "$(bearer "$CRM")" "$H$path"
done
is 401 "POST /reload" -X POST -H "$(bearer "$CRM")" "$H/reload"
is 401 "POST /mcp" -X POST -H "$(bearer "$CRM")" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' "$H/mcp"

echo "── openapi.json"
paths() { python3 -c 'import json,sys; print(" ".join(sorted(json.load(sys.stdin)["paths"])))' < "$S/body"; }
is 200 "for crm" -H "$(bearer "$CRM")" "$H/api/openapi.json"
[ "$(paths)" = "/orders /orders/{id}" ] && ok "its routes only" || ko "crm reads $(paths)"
is 200 "for VEJAS_TOKEN" -H "$(bearer "$OPER")" "$H/api/openapi.json"
[ "$(paths)" = "/orders /orders/{id} /stock" ] && ok "every route" || ko "VEJAS_TOKEN reads $(paths)"

echo "── the trace says who asked"
found=""
for _ in $(seq 50); do
  get "$OPER" "/traces/$TRACE" > /dev/null
  matches -F '"vejas.caller":"crm"' < "$S/body" && { found=1; break; }
  sleep 0.2
done
[ -n "$found" ] && ok "vejas.caller in the trace" || ko "no caller: $(cat "$S/body")"
cp "$S/body" "$S/trace.json"
get "$OPER" "/traces?search=crm" > /dev/null
says "$TRACE" "a search of the client's name finds it"

echo "── POST /reload reads the file again"
clients "{$SHOP_ENTRY}"
is 200 "reload without crm" -X POST -H "$(bearer "$OPER")" "$H/reload"
says '"api_clients":{"clients":1}' "one client"
is 401 "crm, taken out" -H "$(bearer "$CRM")" "$H/api/orders/7"
is 200 "shop-eu stays" -H "$(bearer "$SHOP")" "$H/api/stock"
clients "{\"crm\": {\"keys\": [\"$CRM\"], \"routes\": [\"GET /stock\"]}}"
is 200 "reload with a wrong file" -X POST -H "$(bearer "$OPER")" "$H/reload"
says '"kept":true' "the former list is kept"
says 'put the SHA-256 of the key here' "and why"
is 200 "shop-eu holds" -H "$(bearer "$SHOP")" "$H/api/stock"
is 401 "crm stays out" -H "$(bearer "$CRM")" "$H/api/stock"
matches -F "The former list of clients holds." < "$S/rt.log" && ok "the log says so" || ko "not in the log"

# mcp ID: a vejas_reload as an agent asks it, its answer's text in $S/body
tool_reload() {
  code -X POST -H "$(bearer "$OPER")" -H 'Content-Type: application/json' \
    -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"vejas_reload","arguments":{}}}' "$H/mcp" > /dev/null
  python3 -c 'import json,sys; print(json.load(sys.stdin)["result"]["content"][0]["text"])' < "$S/body" > "$S/said" 2>&1
  cp "$S/said" "$S/body"
}
# the same, as the control subject asks it
control_reload() {
  timeout 20 nats -s "$NATS_URL" request vxc.t1.cmd '{"id":"1","cmd":"reload"}' > "$S/body" 2>&1
}
for way in tool_reload control_reload; do
  echo "── ${way%_reload}: its reload reads the file again"
  clients "$BOTH"
  $way
  says '"api_clients":{"clients":2}' "both are back"
  is 200 "crm is let in" -H "$(bearer "$CRM")" "$H/api/orders/7"
  clients "{$SHOP_ENTRY}"
  $way
  says '"api_clients":{"clients":1}' "one client"
  is 401 "crm, taken out" -H "$(bearer "$CRM")" "$H/api/orders/7"
  clients "{\"crm\": {\"keys\": [\"$CRM\"], \"routes\": [\"GET /stock\"]}}"
  $way
  says '"kept":true' "a wrong file: the former list is kept"
  says 'put the SHA-256 of the key here' "and why"
  is 200 "shop-eu holds" -H "$(bearer "$SHOP")" "$H/api/stock"
  is 401 "crm stays out" -H "$(bearer "$CRM")" "$H/api/orders/7"
done
[ "$(grep -c -F "has a route that no flow declares, GET /nowhere" "$S/rt.log")" -ge 5 ] && ok "the undeclared route is said after the reloads" || ko "not said again"

echo "── check counts a wrong file as refused"
VEJAS_API_CLIENTS_FILE="$S/clients.json" "$BIN" check "$R" > "$S/check.log" 2>&1
[ $? = 1 ] && matches -F "client crm is refused: a key is not 64 hex digits" < "$S/check.log" && matches -F ", 1 refused" < "$S/check.log" \
  && ok "check ends with 1" || ko "check: $(cat "$S/check.log")"

echo "── no key and no hash is written"
for held in "$CRM" "$SHOP" "$(hash "$CRM")" "$(hash "$SHOP")"; do
  cat "$S/rt.log" "$S/trace.json" "$S/body" | matches -F "$held" && ko "written: $held"
done
[ $fail = 0 ] && ok "neither in the log nor in a trace"
kill $RT; wait $RT 2>/dev/null; RT=""

echo "── starts that are refused"
# refuses WANT NAME=VALUE...: ends with 1 at once, saying WANT
refuses() {
  local want="$1"; shift
  env "$@" VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" timeout 10 "$BIN" > "$S/start.log" 2>&1
  local rc=$?
  if [ "$rc" = 1 ] && matches -F "$want" < "$S/start.log"; then
    ok "refused: $want"
  else
    ko "exit $rc without \"$want\": $(tail -2 "$S/start.log")"
  fi
}
refuses "client crm is refused: a key is not 64 hex digits" VEJAS_TOKEN="$OPER" VEJAS_API_CLIENTS_FILE="$S/clients.json"
refuses "it cannot be read" VEJAS_TOKEN="$OPER" VEJAS_API_CLIENTS_FILE="$S/no-such-file"
clients "$BOTH"
refuses "VEJAS_API_CLIENTS_FILE is set and VEJAS_TOKEN is not" VEJAS_API_CLIENTS_FILE="$S/clients.json"
refuses "VEJAS_API_CLIENTS_FILE is set and the public mode is on" VEJAS_TOKEN="$OPER" VEJAS_PUBLIC=1 VEJAS_API_CLIENTS_FILE="$S/clients.json"

[ $fail -eq 0 ] && echo "API CLIENTS HOLD" || echo "API CLIENTS REGRESSION — do not ship"
exit $fail
