#!/bin/bash
# The reads take a credential of their own (ADR-0048). With VEJAS_READ_TOKEN
# set, every GET and HEAD asks for one, but /healthz, /readyz and the panel's page:
# VEJAS_READ_TOKEN or VEJAS_TOKEN as a bearer token, or the approval token. It
# opens no write, not /mcp, and not the queue of a governed runtime. Each route
# that the page of the HTTP API lists under GET is asked, read from the page, so
# that a route documented later is asked too.
#   e2e/read-gate.sh          BIN, NPORT and PORT may be set
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NPORT="${NPORT:-4370}"; PORT="${PORT:-8790}"
ports_free "$NPORT" "$PORT" || exit 1
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
trap 'kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

OPER="operator-tok-$$"; READ="reader-tok-$$"; AGENT="agent-tok-$$"; HUMAN="human-tok-$$"
H="http://127.0.0.1:$PORT"
export NATS_URL="nats://127.0.0.1:$NPORT"
unset VEJAS_TOKEN VEJAS_READ_TOKEN VEJAS_APPROVAL_TOKEN VEJAS_AGENT_TOKEN VEJAS_REQUIRE_APPROVAL VEJAS_PUBLIC

mkdir -p "$R/flows" "$R/connectors"
echo 'source "vx.x"' > "$R/flows/ok.vjs"
printf 'api "GET /pure"\nrespond 200, {ok: true}\n' > "$R/flows/pure.vjs"
printf 'api "GET /emits"\nemit "vx.read.gate", {at: "x"}\nrespond 200, {ok: true}\n' > "$R/flows/emits.vjs"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p "$NPORT" > "$S/nats.out" 2>&1 & NP=$!

# start ADDR [NAME=VALUE...]: a runtime on the workspace, up when it is ready
start() {
  local addr="$1"; shift
  env "$@" VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="$addr" "$BIN" > "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 200); do
    curl -sf -m 2 -o /dev/null "$H/readyz" && return 0
    kill -0 $RT 2>/dev/null || break
    sleep 0.1
  done
  echo "the runtime was never ready: $(tail -3 "$S/rt.log")" >&2
  exit 1
}
stop() { kill $RT; wait $RT 2>/dev/null; RT=""; }
code() { curl -s -m 10 -o /dev/null -w "%{http_code}" "$@"; }
bearer() { echo "Authorization: Bearer $1"; }
# is WANT WHAT CURL-ARGUMENTS...
is() {
  local want="$1" what="$2" got; shift 2
  got=$(code "$@")
  [ "$got" = "$want" ] && ok "$what ($got)" || ko "$what: $got, not $want"
}

# The GET routes of the tables headed "Route", each on a line, their parameters
# filled.
routes=$(awk -F'|' '/^\| *Route *\|/ {t=1; next} !/^\|/ {t=0} t {print $2}' docs/book/src/reference/http-api.md \
  | grep -o '`GET [^`]*`' | sed -e 's/^`GET //' -e 's/`$//' -e 's/{[^}]*}/x/g' \
      -e 's/<path>/flows%2Fok.vjs/g' -e 's/<text>/x/g')
count=$(wc -l <<< "$routes")
[ "$count" -ge 21 ] || { echo "only $count GET routes read from the page of the HTTP API" >&2; exit 1; }

start "127.0.0.1:$PORT" VEJAS_TOKEN="$OPER" VEJAS_READ_TOKEN="$READ" VEJAS_AGENT_TOKEN="$AGENT"

echo "── the $count GET routes of the page of the HTTP API"
for route in $routes; do
  none=$(code "$H$route"); wrong=$(code -H "$(bearer "not-$READ")" "$H$route")
  read=$(code -H "$(bearer "$READ")" "$H$route"); oper=$(code -H "$(bearer "$OPER")" "$H$route")
  agent=$(code -H "$(bearer "$AGENT")" "$H$route")
  got="none $none, wrong $wrong, read $read, VEJAS_TOKEN $oper, agent $agent"
  case "$route" in
    /healthz|/readyz|/|/panel) [ "$none $wrong $read $oper $agent" = "200 200 200 200 403" ] && ok "$route open" || ko "$route: $got" ;;
    *)
      if [ "$none $wrong $agent" = "401 401 403" ] && [[ ! "$read $oper" =~ (000|401|403) ]]; then
        ok "$route closed ($read with the read token)"
      else
        ko "$route: $got"
      fi ;;
  esac
done

echo "── the refusal says what to send"
curl -s -m 10 -D "$S/head" -o "$S/body" "$H/topology"
want="unauthorized: this runtime's reads take a credential: send VEJAS_READ_TOKEN as a bearer token in the Authorization header (ADR-0048)"
[ "$(cat "$S/body")" = "$want" ] && ok "its text" || ko "its text: $(cat "$S/body")"
matches -i -F 'WWW-Authenticate: Bearer realm="vejas-reads"' < "$S/head" && ok "its realm" || ko "no realm: $(cat "$S/head")"
is 401 "HEAD without a credential" -I "$H/topology"

echo "── /api, a path that does not exist"
is 401 "/api/openapi.json without a credential" "$H/api/openapi.json"
is 200 "/api/openapi.json with the read token" -H "$(bearer "$READ")" "$H/api/openapi.json"
is 401 "a pure api flow without a credential" "$H/api/pure"
is 200 "a pure api flow with the read token" -H "$(bearer "$READ")" "$H/api/pure"
is 401 "a flow that emits, without a credential" "$H/api/emits"
is 401 "a flow that emits, with the read token" -H "$(bearer "$READ")" "$H/api/emits"
is 200 "a flow that emits, with VEJAS_TOKEN" -H "$(bearer "$OPER")" "$H/api/emits"
is 401 "a path that does not exist, without a credential" "$H/nowhere"
is 404 "a path that does not exist, with the read token" -H "$(bearer "$READ")" "$H/nowhere"

echo "── the read token writes nothing"
is 401 "POST /reload with the read token" -X POST -H "$(bearer "$READ")" "$H/reload"
is 401 "/mcp with the read token" -X POST -H "$(bearer "$READ")" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' "$H/mcp"
is 200 "outside governed mode the read token reads the queue" -H "$(bearer "$READ")" "$H/proposals"
is 401 "one entry of the queue, without a credential" "$H/proposals/p-1-a"
is 404 "one that it does not hold, with the read token" -H "$(bearer "$READ")" "$H/proposals/p-1-a"
stop

echo "── a governed queue stays stricter"
start "127.0.0.1:$PORT" VEJAS_TOKEN="$OPER" VEJAS_READ_TOKEN="$READ" VEJAS_APPROVAL_TOKEN="$HUMAN" VEJAS_REQUIRE_APPROVAL=1
is 401 "/proposals with the read token" -H "$(bearer "$READ")" "$H/proposals"
is 200 "/proposals with the approval token" -H "X-Approval-Token: $HUMAN" "$H/proposals"
is 401 "one entry of it with the read token" -H "$(bearer "$READ")" "$H/proposals/p-1-a"
is 404 "one that it does not hold, with the approval token" -H "X-Approval-Token: $HUMAN" "$H/proposals/p-1-a"
is 200 "another read with the approval token" -H "X-Approval-Token: $HUMAN" "$H/topology"
is 401 "another read with a wrong approval token" -H "X-Approval-Token: not-$HUMAN" "$H/topology"
stop

echo "── without the setting the reads answer as they did"
start "127.0.0.1:$PORT" VEJAS_TOKEN="$OPER"
for route in /topology /events /api/openapi.json /api/pure; do
  is 200 "$route without a credential" "$H$route"
done
stop

echo "── a start past loopback says that the reads are open, when they are"
line="Set VEJAS_READ_TOKEN to close them."
start "0.0.0.0:$PORT" VEJAS_TOKEN="$OPER"
matches -F "$line" < "$S/rt.log" && ok "no read token: said" || ko "no read token: not said"
matches -F "with no VEJAS_TOKEN" < "$S/rt.log" && ko "with VEJAS_TOKEN set, both lines" || ok "one line only"
stop
start "0.0.0.0:$PORT" VEJAS_TOKEN="$OPER" VEJAS_READ_TOKEN="$READ"
matches -F "$line" < "$S/rt.log" && ko "a read token is set, and it is said" || ok "a read token: not said"
stop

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
refuses "VEJAS_READ_TOKEN is set and VEJAS_TOKEN is not" VEJAS_READ_TOKEN="$READ"
refuses "VEJAS_READ_TOKEN and VEJAS_TOKEN are equal" VEJAS_READ_TOKEN="$OPER" VEJAS_TOKEN="$OPER"
refuses "VEJAS_READ_TOKEN and VEJAS_APPROVAL_TOKEN are equal" VEJAS_READ_TOKEN="$HUMAN" VEJAS_TOKEN="$OPER" VEJAS_APPROVAL_TOKEN="$HUMAN"
refuses "VEJAS_READ_TOKEN and VEJAS_AGENT_TOKEN are equal" VEJAS_READ_TOKEN="$AGENT" VEJAS_TOKEN="$OPER" VEJAS_AGENT_TOKEN="$AGENT"
for empty in '' '  ' $'cl\xe9'; do
  refuses "VEJAS_READ_TOKEN is set and holds nothing" VEJAS_READ_TOKEN="$empty" VEJAS_TOKEN="$OPER"
done
refuses "VEJAS_READ_TOKEN is set and the public mode is on" VEJAS_READ_TOKEN="$READ" VEJAS_TOKEN="$OPER" VEJAS_PUBLIC=1

[ $fail -eq 0 ] && echo "READ GATE HOLDS" || echo "READ GATE REGRESSION — do not ship"
exit $fail
