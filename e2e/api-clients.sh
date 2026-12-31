#!/bin/bash
# Named clients of the API flows (ADR-0049). With VEJAS_API_CLIENTS_FILE set,
# /api asks every request for a credential: a client's key opens its own routes
# and nothing else, VEJAS_TOKEN every flow, the read token a GET flow that
# writes nothing. The flow and the trace say which client asked. With "@tokens"
# in the file, a signed token of an identity provider names a client too.
# It waits a minute once, for the reading that a new key asks for.
#   e2e/api-clients.sh          VEJAS_BIN, NPORT, PORT and JPORT may be set
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${VEJAS_BIN:-${BIN:-core/target/release/vejas-runtime}}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NPORT="${NPORT:-4386}"; PORT="${PORT:-8799}"; JPORT="${JPORT:-8798}"
ports_free "$NPORT" "$PORT" "$JPORT" || exit 1
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; JP=""
trap 'kill $RT $NP $JP 2>/dev/null; wait $RT $NP $JP 2>/dev/null; rm -rf "$S" "$R"' EXIT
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

echo "── tokens: the provider's keys in a file"
b64() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }
openssl genrsa -out "$S/rsa.pem" 2048 2>/dev/null
openssl ecparam -name prime256v1 -genkey -noout -out "$S/ec.pem"
openssl ecparam -name prime256v1 -genkey -noout -out "$S/ec2.pem"
RKID="rsa-kid-$$"; EKID="ec-kid-$$"; NKID="new-kid-$$"
ISS="https://login.test/realms/acme"
# jwk_rsa PEM KID, jwk_ec PEM KID: the public key as a JWK
jwk_rsa() {
  local n
  n=$(openssl rsa -in "$1" -noout -modulus | cut -d= -f2 | python3 -c 'import sys; sys.stdout.buffer.write(bytes.fromhex(sys.stdin.read().strip()))' | b64)
  printf '{"kty":"RSA","kid":"%s","n":"%s","e":"AQAB"}' "$2" "$n"
}
jwk_ec() {
  local x y
  x=$(openssl ec -in "$1" -pubout -outform DER 2>/dev/null | tail -c 64 | head -c 32 | b64)
  y=$(openssl ec -in "$1" -pubout -outform DER 2>/dev/null | tail -c 32 | b64)
  printf '{"kty":"EC","crv":"P-256","kid":"%s","x":"%s","y":"%s"}' "$2" "$x" "$y"
}
# openssl writes an ECDSA signature in DER, a token holds the two numbers
raw_ec() {
  python3 -c '
import sys
d = sys.stdin.buffer.read()
at = 2
for _ in range(2):
    end = at + 2 + d[at + 1]
    sys.stdout.buffer.write(d[at + 2:end].lstrip(b"\0").rjust(32, b"\0"))
    at = end'
}
# token ALG KID PEM AZP [AUDIENCE [SECONDS-LEFT]]
token() {
  local head body sig
  head=$(printf '{"alg":"%s","kid":"%s"}' "$1" "$2" | b64)
  body=$(printf '{"iss":"%s","aud":"%s","exp":%s,"azp":"%s"}' "$ISS" "${5:-vejas}" $(($(date +%s) + ${6:-600})) "$4" | b64)
  if [ "$1" = RS256 ]; then
    sig=$(printf %s "$head.$body" | openssl dgst -sha256 -sign "$3" | b64)
  else
    sig=$(printf %s "$head.$body" | openssl dgst -sha256 -sign "$3" | raw_ec | b64)
  fi
  echo "$head.$body.$sig"
}
# one byte of the signature changed
off() {
  python3 -c '
import base64, sys
head, body, sig = sys.argv[1].split(".")
raw = bytearray(base64.urlsafe_b64decode(sig + "=="))
raw[10] ^= 1
print(head, body, base64.urlsafe_b64encode(bytes(raw)).decode().rstrip("="), sep=".")' "$1"
}
challenge() { tr -d '\r' < "$S/head" | matches -i -x -F "WWW-Authenticate: Bearer realm=\"vejas-api\"$1" && ok "$2" || ko "$2: $(cat "$S/head")"; }
told() { challenge ", error=\"invalid_token\", error_description=\"$1\"" "told: $1"; }

ERP="erp-backend-$$"; BI="bi-reports-$$"
printf '{"keys":[%s,%s]}' "$(jwk_rsa "$S/rsa.pem" "$RKID")" "$(jwk_ec "$S/ec.pem" "$EKID")" > "$S/jwks.json"
# tokens_file KEYS: a client by a token of each kind, and one by keys
tokens_file() {
  clients "{\"@tokens\": {\"issuer\": \"$ISS\", \"audience\": \"vejas\", \"keys\": \"$1\"},
    \"erp\": {\"token\": {\"azp\": \"$ERP\"}, \"routes\": [\"GET /orders/*\", \"POST /orders\"]},
    \"bi\": {\"token\": {\"azp\": \"$BI\"}, \"routes\": [\"GET /stock\"]}, $SHOP_ENTRY}"
}
start() {
  env VEJAS_TOKEN="$OPER" VEJAS_READ_TOKEN="$READ" VEJAS_API_CLIENTS_FILE="$S/clients.json" VEJAS_TENANT=t1 \
    VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" "$BIN" > "$1" 2>&1 & RT=$!
  for _ in $(seq 200); do
    curl -s -m 2 -o /dev/null "$H/healthz" && return
    kill -0 $RT 2>/dev/null || break
    sleep 0.1
  done
  echo "the runtime never answered: $(tail -3 "$1")" >&2; exit 1
}
# logged TEXT LOG: the line is there within five seconds
logged() {
  for _ in $(seq 50); do
    matches -F "$1" < "$2" && return
    sleep 0.1
  done
  return 1
}
tokens_file "$S/jwks.json"
started=$SECONDS
start "$S/tokens.log"
logged "[vejas] api tokens: 2 keys of " "$S/tokens.log" && ok "the two keys are read" || ko "no keys: $(cat "$S/tokens.log")"
matches -F "tokens of $ISS for vejas" < "$S/tokens.log" && ok "the start names the provider" || ko "not named"

erp=$(token RS256 "$RKID" "$S/rsa.pem" "$ERP"); bi=$(token ES256 "$EKID" "$S/ec.pem" "$BI")
expired=$(token RS256 "$RKID" "$S/rsa.pem" "$ERP" vejas -600)
elsewhere=$(token ES256 "$EKID" "$S/ec.pem" "$BI" another-api)
nobody=$(token ES256 "$EKID" "$S/ec.pem" "someone-$$")
is 200 "an RS256 token on its GET" -H "$(bearer "$erp")" "$H/api/orders/7"
says '"caller":"erp"' "the flow reads who asked"
is 201 "and on its POST" -X POST -H "$(bearer "$erp")" -d '{}' "$H/api/orders"
is 200 "an ES256 token on its GET" -H "$(bearer "$bi")" "$H/api/stock"
says '"caller":"bi"' "the flow reads who asked"
is 403 "a token on another client's route" -H "$(bearer "$bi")" "$H/api/orders/7"
is 200 "openapi.json for a token" -H "$(bearer "$bi")" "$H/api/openapi.json"
[ "$(paths)" = "/stock" ] && ok "its routes only" || ko "bi reads $(paths)"
is 200 "a client by keys beside" -H "$(bearer "$SHOP")" "$H/api/stock"
is 401 "an expired token" -H "$(bearer "$expired")" "$H/api/orders/7"
told "the token has expired"
is 401 "a token for another audience" -H "$(bearer "$elsewhere")" "$H/api/stock"
told "its audience is not this API's"
is 401 "a token of no client" -H "$(bearer "$nobody")" "$H/api/stock"
told "no client of this API has its claims"
is 401 "a signature one byte off" -H "$(bearer "$(off "$bi")")" "$H/api/stock"
challenge ', error="invalid_token"' "not told why"
is 401 "an expired token, a path that does not exist" -H "$(bearer "$expired")" "$H/api/nowhere/x"
told "the token has expired"
is 401 "an expired token, openapi.json" -H "$(bearer "$expired")" "$H/api/openapi.json"
told "the token has expired"
is 401 "no token" "$H/api/stock"
challenge '' "the realm alone"
is 401 "the read token beside an expired token, a POST flow" -X POST -H "$(bearer "$READ")" -H "$(bearer "$expired")" -d '{}' "$H/api/orders"
told "the token has expired"
is 401 "the read token beside an expired token, a path that does not exist" -X POST -H "$(bearer "$READ")" -H "$(bearer "$expired")" "$H/api/nowhere/x"
told "the token has expired"
is 200 "a key beside an expired token" -H "$(bearer "$expired")" -H "$(bearer "$SHOP")" "$H/api/stock"
is 200 "VEJAS_TOKEN beside an expired token" -H "$(bearer "$expired")" -H "$(bearer "$OPER")" "$H/api/stock"
is 401 "two tokens, the first is judged" -H "$(bearer "$expired")" -H "$(bearer "$bi")" "$H/api/stock"
told "the token has expired"
logged "[vejas] api tokens: 1 refused: the token has expired" "$S/tokens.log" && ok "the log says the reason" || ko "no line: $(cat "$S/tokens.log")"
[ "$(grep -c -F "refused: the token has expired" "$S/tokens.log")" = 1 ] && ok "once in the minute" || ko "said again"

is 401 "the read token beside an expired token, openapi.json asked with POST" -X POST -H "$(bearer "$READ")" -H "$(bearer "$expired")" "$H/api/openapi.json"
told "the token has expired"

echo "── the provider's key replaced"
fresh=$(token ES256 "$NKID" "$S/ec2.pem" "$BI")
printf '{"keys":[%s]}' "$(jwk_ec "$S/ec2.pem" "$NKID")" > "$S/jwks.json"
is 401 "the new key, within a minute of the last reading" -H "$(bearer "$fresh")" "$H/api/stock"
challenge ', error="invalid_token"' "not told why"
while [ $((SECONDS - started)) -lt 62 ]; do sleep 1; done
is 200 "a minute later, a token of the new key is taken at once" -H "$(bearer "$fresh")" "$H/api/stock"
is 401 "and one of a key taken out is not" -H "$(bearer "$bi")" "$H/api/stock"
for held in "$erp" "$bi" "$fresh" "${expired##*.}" "$ERP" "$BI" "someone-$$" "$RKID" "$EKID" "$NKID"; do
  matches -F "$held" < "$S/tokens.log" && ko "in the log: $held"
done
[ $fail = 0 ] && ok "no token, claim or kid in the log"
kill $RT; wait $RT 2>/dev/null; RT=""

echo "── tokens: the keys at an address, which is down at the start"
mkdir "$S/www"; cp "$S/jwks.json" "$S/www/jwks.json"
tokens_file "http://127.0.0.1:$JPORT/jwks.json"
start "$S/address.log"
is 503 "no key yet" -H "$(bearer "$fresh")" "$H/api/stock"
matches -i '^Retry-After: 10' < "$S/head" && ok "asked again in ten seconds" || ko "no Retry-After: $(cat "$S/head")"
says "the keys of the identity provider are not here yet" "and why"
is 200 "a client by keys is served meanwhile" -H "$(bearer "$SHOP")" "$H/api/stock"
python3 -m http.server "$JPORT" --bind 127.0.0.1 -d "$S/www" > "$S/provider.log" 2>&1 & JP=$!
got=""
for _ in $(seq 100); do
  got=$(get "$fresh" /api/stock)
  [ "$got" = 200 ] && break
  sleep 0.3
done
[ "$got" = 200 ] && ok "the provider up: taken with no reload" || ko "still $got: $(cat "$S/address.log" "$S/provider.log")"
kill $JP; wait $JP 2>/dev/null; JP=""
is 200 "reload, the provider down again" -X POST -H "$(bearer "$OPER")" "$H/reload"
is 200 "the keys read before hold" -H "$(bearer "$fresh")" "$H/api/stock"
clients "{\"crm\": {\"keys\": [\"$CRM\"], \"routes\": [\"GET /stock\"]}}"
is 200 "reload with a wrong file" -X POST -H "$(bearer "$OPER")" "$H/reload"
says '"kept":true' "the former list is kept"
is 200 "its tokens with it" -H "$(bearer "$fresh")" "$H/api/stock"
kill $RT; wait $RT 2>/dev/null; RT=""

[ $fail -eq 0 ] && echo "API CLIENTS HOLD" || echo "API CLIENTS REGRESSION — do not ship"
exit $fail
