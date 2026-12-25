#!/bin/bash
# The panel, API and /mcp server answers to its own names (VEJAS_HOSTS), and
# takes a browser's writes from its own pages: a runtime on the loopback and one
# beyond it, with and without VEJAS_HOSTS, asked directly and through a proxy
# that passes Host on or replaces it. curl sends the headers a browser would.
#   e2e/server-names.sh            (BIN=path/to/vejas-runtime to test another build)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; PASS_PID=""; SWAP_PID=""
cleanup(){ kill $RT $NP $PASS_PID $SWAP_PID 2>/dev/null; wait $RT $NP $PASS_PID $SWAP_PID 2>/dev/null; rm -rf "$S" "$R"; }
trap cleanup EXIT

NP_PORT=32900; PORT=32901; PASS_PORT=32902; SWAP_PORT=32903
ports_free "$NP_PORT" "$PORT" "$PASS_PORT" "$SWAP_PORT" || exit 1
H="http://127.0.0.1:$PORT"; PASS="http://127.0.0.1:$PASS_PORT"; SWAP="http://127.0.0.1:$SWAP_PORT"

mkdir -p "$R/flows"
printf '# flow: route\nsource "vx.orders"\nLIMIT = 500\nemit "vx.out", {l: LIMIT}\n' > "$R/flows/route.vjs"
printf '# flow: note\napi "POST /note"\nemit "vx.note", {n: 1}\nrespond 201, {ok: true}\n' > "$R/flows/note.vjs"
printf '# flow: ping\napi "GET /ping"\nemit "vx.ping", {n: 1}\nrespond 200, {ok: true}\n' > "$R/flows/ping.vjs"
printf '# flow: read\napi "GET /read"\nrespond 200, {ok: true}\n' > "$R/flows/read.vjs"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $NP_PORT > /dev/null 2>&1 & NP=$!

# a proxy that passes Host on, and one that puts the runtime's address there
cat > "$S/proxy.py" <<'PY'
import http.client, http.server, sys
listen, port, swap = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3] == "swap"
class Proxy(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        headers = {k: v for k, v in self.headers.items() if k.lower() != "connection"}
        if swap:
            headers["Host"] = f"127.0.0.1:{port}"
        up = http.client.HTTPConnection("127.0.0.1", port, timeout=20)
        up.request(self.command, self.path, body, headers)
        answer = up.getresponse()
        got = answer.read()
        self.send_response(answer.status)
        self.send_header("Content-Length", str(len(got)))
        self.end_headers()
        self.wfile.write(got)
    do_POST = do_GET
    def log_message(self, *args):
        pass
http.server.ThreadingHTTPServer(("127.0.0.1", listen), Proxy).serve_forever()
PY
python3 -I "$S/proxy.py" $PASS_PORT $PORT pass & PASS_PID=$!
python3 -I "$S/proxy.py" $SWAP_PORT $PORT swap & SWAP_PID=$!

FAILED=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; FAILED=1; }

# start LISTEN-ADDRESS [VAR=VALUE...]
start(){
  local addr=$1; shift
  env NATS_URL=nats://127.0.0.1:$NP_PORT VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="$addr:$PORT" "$@" \
    "$BIN" > "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 1 100); do curl -sf -o /dev/null "$H/healthz" && break; sleep 0.1; done
  # the port answers, and it is this runtime that answers it
  kill -0 $RT 2>/dev/null && matches -F "panel + monitoring on http://$addr:$PORT" < "$S/rt.log" \
    || { echo "the runtime did not bind $PORT"; cat "$S/rt.log"; exit 1; }
}
stop(){ kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""; }

# says STATUS WHAT curl-arguments...
says(){
  local want=$1 what=$2 got; shift 2
  got=$(curl -s -m 20 -o "$S/body" -w '%{http_code}' "$@")
  if [ "$got" = "$want" ]; then ok "$what: $got"; else ko "$what: $got, not $want: $(head -c 300 "$S/body")"; fi
}
body_has(){ matches -F -- "$1" < "$S/body" && ok "and says: $1" || ko "does not say: $1 ($(head -c 300 "$S/body"))"; }
limit_is(){ matches -x "LIMIT = $1" < "$R/flows/route.vjs" && ok "and LIMIT is $1" || ko "LIMIT is not $1"; }
# save BASE VALUE: what the panel sends to save a value, its words split by the
# shell, so with no blank in one
save(){ echo "$1/surface/set" -H Content-Type:application/json -d "{\"file\":\"flows/route.vjs\",\"name\":\"LIMIT\",\"value\":$2}"; }
MCP=(-H 'Content-Type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}')
as_public=(-H 'Host: vejas.example')
from_other=(-H 'Origin: https://other.example')
from_public=(-H 'Origin: https://vejas.example')
same=(-H 'Sec-Fetch-Site: same-origin')
cross=(-H 'Sec-Fetch-Site: cross-site')

echo "on the loopback, no VEJAS_HOSTS"
start 127.0.0.1
says 200 "a read by address" "$H/topology"
says 200 "a read as localhost" "$H/topology" -H "Host: localhost:$PORT"
says 403 "a read by another name" "$H/topology" "${as_public[@]}"
body_has "add vejas.example to VEJAS_HOSTS"
says 200 "the health route by another name" "$H/healthz" "${as_public[@]}"
says 200 "a write with no header of a browser" $(save $H 1)
limit_is 1
says 200 "the panel saves a value" $(save $H 2) -H "Origin: $H" "${same[@]}"
says 200 "and by its Origin alone" $(save $H 3) -H "Origin: $H"
says 403 "a write from another site's page" $(save $H 4) "${from_other[@]}"
body_has "a page of https://other.example sent this"
says 403 "a write the browser calls cross-site" $(save $H 4) "${cross[@]}"
says 403 "a write from an opaque origin" $(save $H 4) -H 'Origin: null'
limit_is 3
says 200 "an MCP call" "$H/mcp" "${MCP[@]}"
says 403 "an MCP call from another site's page" "$H/mcp" "${MCP[@]}" "${from_other[@]}"
says 201 "an api write with no header of a browser" -X POST "$H/api/note"
says 201 "an api write from a page of this machine" -X POST "$H/api/note" -H 'Origin: http://localhost:3000' -H 'Sec-Fetch-Site: same-site'
says 403 "an api write from another site's page" -X POST "$H/api/note" "${from_other[@]}"
says 403 "an api GET that writes, from another site's page" "$H/api/ping" "${cross[@]}"
says 200 "an api GET that writes, with no header of a browser" "$H/api/ping"
says 200 "an api read from another site's page" "$H/api/read" "${from_other[@]}" "${cross[@]}"
says 403 "an api write through a proxy that replaces Host" -X POST "$SWAP/api/note" "${as_public[@]}" "${from_other[@]}" "${cross[@]}"
body_has "sent this to a flow asked for as 127.0.0.1"
says 403 "through a proxy that passes Host on" "$PASS/topology" "${as_public[@]}"
says 200 "through a proxy that replaces Host" $(save $SWAP 5) "${as_public[@]}" "${from_public[@]}" "${same[@]}"
says 403 "the same from a browser that sends Origin alone" $(save $SWAP 6) "${as_public[@]}" "${from_public[@]}"
body_has "add the name it serves to VEJAS_HOSTS"
limit_is 5
stop

echo "on the loopback, VEJAS_HOSTS=vejas.example"
start 127.0.0.1 VEJAS_HOSTS=vejas.example
says 200 "a read by the listed name" "$H/topology" "${as_public[@]}"
says 200 "a read by address" "$H/topology"
says 403 "a read by another name" "$H/topology" -H 'Host: other.example'
says 200 "the panel saves through a proxy that passes Host on" $(save $PASS 7) "${as_public[@]}" "${from_public[@]}" "${same[@]}"
says 200 "and through one that replaces it" $(save $SWAP 8) "${as_public[@]}" "${from_public[@]}"
says 201 "an api write from another site's page, through the proxy that passes Host on" -X POST "$PASS/api/note" "${as_public[@]}" "${from_other[@]}" "${cross[@]}"
says 403 "another site's page through it" $(save $SWAP 9) "${as_public[@]}" "${from_other[@]}"
limit_is 8
stop

echo "beyond the loopback, no VEJAS_HOSTS"
start 0.0.0.0 VEJAS_TOKEN=op-token
token=(-H 'Authorization: Bearer op-token')
says 200 "a read by any name" "$H/topology" "${as_public[@]}"
says 200 "the panel saves under that name" $(save $H 10) "${token[@]}" "${as_public[@]}" "${from_public[@]}"
says 403 "a token does not let another site's page write" $(save $H 11) "${token[@]}" "${as_public[@]}" "${from_other[@]}"
limit_is 10
says 201 "an api write under a public name, from another site's page" -X POST "$H/api/note" "${token[@]}" "${as_public[@]}" "${from_other[@]}" "${cross[@]}"
says 200 "and a GET that writes" "$H/api/ping" "${token[@]}" "${as_public[@]}" "${cross[@]}"
says 403 "the same asked by a loopback name" -X POST "$H/api/note" "${token[@]}" "${from_other[@]}"
stop

echo "beyond the loopback, VEJAS_HOSTS=vejas.example"
start 0.0.0.0 VEJAS_HOSTS=vejas.example
says 200 "a read by the listed name" "$H/topology" "${as_public[@]}"
says 403 "a read by another name" "$H/topology" -H 'Host: other.example'
says 200 "the health route by another name" "$H/healthz" -H 'Host: other.example'
stop

echo "the public mode asks neither"
start 127.0.0.1 VEJAS_PUBLIC=1
says 200 "a read by any name" "$H/topology" "${as_public[@]}"
says 404 "a write from another site's page is no route, as any write" $(save $H 12) "${from_other[@]}"
stop

echo "what refuses the start"
refuses(){
  local says=$1; shift
  env NATS_URL=nats://127.0.0.1:$NP_PORT VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$PORT "$@" \
    timeout 10 "$BIN" > "$S/refused.log" 2>&1
  local code=$?
  if [ $code = 1 ] && matches -F -- "$says" < "$S/refused.log"; then ok "$*"; else ko "$*: exit $code, $(tail -2 "$S/refused.log")"; fi
}
refuses 'VEJAS_HOSTS takes names alone, vejas.example,other.example: "https://vejas.example" is none' VEJAS_HOSTS=https://vejas.example
refuses 'VEJAS_TOKEN is set and holds nothing' VEJAS_TOKEN=
refuses 'VEJAS_TOKEN is set and holds nothing' 'VEJAS_TOKEN=  '

[ $FAILED = 0 ] && echo "server names: all held" || echo "server names: FAILED"
exit $FAILED
