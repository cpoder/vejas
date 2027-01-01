#!/bin/bash
# `GET /readyz` says whether an instance takes a request (ADR-0046): 503 while
# its bus is frozen or lost, and from the moment a stop is asked, during which
# VEJAS_DRAIN_SECS keeps it serving. Behind a balancer that asks it, two
# instances are stopped and started in turn under a client: no request refused,
# no message lost, none twice. The same without the drain counts what fails.
#   e2e/readyz.sh     (needs nats-server; Caddy by docker, else a small balancer
#                      of the script's own; BALANCER=python to take that one)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NATS_PORT="${NATS_PORT:-32360}"
API1="${API1:-32361}"; IN1="${IN1:-32362}"; API2="${API2:-32363}"; IN2="${IN2:-32364}"
LB="${LB:-32365}"
ports_free "$NATS_PORT" "$API1" "$IN1" "$API2" "$IN2" "$LB" || exit 1
CADDY=caddy:2.11.9-alpine
S=$(mktemp -d)
NS=""; RT=("" "" ""); CLIENT=""; BALANCER_PID=""; CONTAINER=""
cleanup(){
  [ -n "$CONTAINER" ] && docker rm -f "$CONTAINER" >/dev/null 2>&1
  [ -n "$NS" ] && kill -CONT "$NS" 2>/dev/null
  # shellcheck disable=SC2086
  kill -9 $CLIENT $BALANCER_PID ${RT[*]} $NS 2>/dev/null
  wait 2>/dev/null
  rm -rf "$S"
}
trap cleanup EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

bus(){ nats-server -js -a 127.0.0.1 -p "$NATS_PORT" -sd "$S/js" >> "$S/nats.log" 2>&1 & NS=$!; }

# one workspace for each instance: they differ by http-in's port alone
workspace(){ # directory http-in-port
  mkdir -p "$1/flows" "$1/connectors"
  printf '# connector: http_in\ndriver "http-in"\nPORT = %s\n' "$2" > "$1/connectors/http_in.vjs"
  printf '# connector: file\ndriver "exec-sink"\nCMD = "echo \\"$(cat)\\" >> %s"\nSUBJECT = "vx.out.>"\n' "$S/sink" > "$1/connectors/file.vjs"
  printf '# flow: relay\nsource "vx.orders.raw"\nemit "vx.out.order", {order: event.id}\n' > "$1/flows/relay.vjs"
  printf '# flow: ping\napi "POST /ping"\nrespond 200, {ok: true}\n' > "$1/flows/ping.vjs"
}
workspace "$S/w1" "$IN1"; workspace "$S/w2" "$IN2"

# runtime N [VARIABLE=VALUE...]: instance 1 or 2, started
runtime(){
  local n="$1" api in; shift
  if [ "$n" = 1 ]; then api=$API1; else api=$API2; fi
  env NATS_URL="nats://127.0.0.1:$NATS_PORT" VEJAS_ROOT="$S/w$n" VEJAS_HTTP_ADDR="127.0.0.1:$api" "$@" \
    "$BIN" >> "$S/r$n.log" 2>&1 & RT[$n]=$!
}
# ready PORT: what /readyz says there, as "200 ready"
ready(){ curl -s -m 3 -o "$S/body" -w '%{http_code}' "http://127.0.0.1:$1/readyz" 2>/dev/null; echo " $(cat "$S/body" 2>/dev/null)"; : > "$S/body"; }
says(){ ready "$1" | matches -F -- "$2"; }
until_ok(){ # seconds command...
  local end=$(($(now_ms) + $1 * 1000)); shift
  until "$@"; do [ "$(now_ms)" -lt $end ] || return 1; sleep 0.1; done
}
# within SECONDS PORT TEXT WHAT: /readyz says TEXT there in that time
within(){
  local from; from=$(now_ms)
  if until_ok "$1" says "$2" "$3"; then ok "$4: \"$3\" after $(($(now_ms) - from)) ms"
  else ko "$4: it says \"$(ready "$2")\", not \"$3\", after $1 s"; fi
}
post(){ curl -s -m 5 -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d "$2" "$1"; }
# http-in answers 202 to an event it has published
posted(){ [ "$(post "$1" "$2")" = 202 ]; }

echo "an instance of a cluster reads the published versions first"
bus
# one server cannot keep the three copies that it asks for
runtime 2 VEJAS_CLUSTER=1 VEJAS_REPLICAS=3
within 30 "$API2" "503 not ready: the published versions are not read yet" "a bus of too few servers"
within 1 "$IN2" '503 {"error":"not ready: the published versions are not read yet"}' "the same on http-in"
is=$(post "http://127.0.0.1:$API2/api/ping" '{}')
[ "$is" = 503 ] && ok "its routes take no request" || ko "a route answers $is"
kill -9 "${RT[2]}"; wait "${RT[2]}" 2>/dev/null
runtime 2 VEJAS_CLUSTER=1
within 30 "$API2" "200 ready" "once it has read them"
is=$(post "http://127.0.0.1:$API2/api/ping" '{}')
[ "$is" = 200 ] && ok "its routes answer at once" || ko "a route answers $is"
kill -9 "${RT[2]}"; wait "${RT[2]}" 2>/dev/null; RT[2]=""

echo "one instance on a bus"
runtime 1 VEJAS_DRAIN_SECS=3
until_ok 30 says "$API1" "200 ready" && until_ok 10 says "$IN1" '200 {"ok":true}' \
  && ok "both ports say ready" || { ko "never ready: $(ready "$API1")"; tail -20 "$S/r1.log"; exit 1; }
curl -s -m 3 -I "http://127.0.0.1:$API1/readyz" | tr -d '\r' > "$S/head"
matches -F "200 OK" < "$S/head" && matches -i -x "Cache-Control: no-store" < "$S/head" \
  && ok "HEAD is answered, and no cache keeps it" || ko "HEAD: $(cat "$S/head")"
exec 3<>"/dev/tcp/127.0.0.1/$IN1"
printf 'HEAD /readyz HTTP/1.1\r\nConnection: close\r\n\r\n' >&3
timeout 5 cat <&3 | tr -d '\r' > "$S/head"
exec 3<&-
matches -F "200 OK" < "$S/head" && matches -x "Cache-Control: no-store" < "$S/head" && ! matches -F '{' < "$S/head" \
  && ok "http-in answers a HEAD with its head alone" || ko "HEAD on http-in: $(cat "$S/head")"
[ "$(curl -s -m 3 -o /dev/null -w '%{http_code}' -H 'Host: balancer.example' "http://127.0.0.1:$API1/readyz")" = 200 ] \
  && ok "asked by any name" || ko "refused for the name asked"

kill -STOP "$NS"
within 3 "$API1" "503 not ready: the bus does not answer" "the bus frozen"
within 3 "$IN1" '503 {"error":"not ready: the bus does not answer"}' "the same on http-in"
kill -CONT "$NS"
within 3 "$API1" "200 ready" "the bus let go"
kill -9 "$NS"; wait "$NS" 2>/dev/null
within 3 "$API1" "503 not ready: the bus is not reached" "the bus killed"
[ "$(curl -s -m 3 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$API1/healthz")" = 200 ] \
  && ok "/healthz goes on saying that the process is alive" || ko "/healthz"
bus
within 15 "$API1" "200 ready" "a new server at the same place"
until_ok 15 posted "http://127.0.0.1:$IN1/ingest/orders.raw" '{"id":0}' || ko "http-in takes no event"

asked=$(now_ms)
kill "${RT[1]}"
within 1 "$API1" "503 not ready: stopping" "a stop asked"
within 1 "$IN1" '503 {"error":"not ready: stopping"}' "the same on http-in"
[ "$(post "http://127.0.0.1:$API1/api/ping" '{}')" = 200 ] && ok "an api flow answers during the drain" || ko "the api flow during the drain"
posted "http://127.0.0.1:$IN1/ingest/orders.raw" '{"id":1}' && ok "http-in takes an event during the drain" || ko "http-in during the drain"
wait "${RT[1]}" 2>/dev/null; RT[1]=""
took=$(($(now_ms) - asked))
[ $took -ge 3000 ] && [ $took -lt 9000 ] && ok "the process ended after $took ms, its drain of 3 s first" || ko "the process ended after $took ms"
matches -F "shutdown requested: not ready, stops in 3 s" < "$S/r1.log" && ok "the log says so" || ko "no line of the wait"

echo "a public runtime"
runtime 1 VEJAS_PUBLIC=1
until_ok 30 says "$API1" "200 ready" && [ "$(curl -s -m 3 -o /dev/null -w '%{http_code}' -I "http://127.0.0.1:$API1/readyz")" = 200 ] \
  && ok "it says it is ready, to a GET and a HEAD" || { ko "public: $(ready "$API1")"; tail -5 "$S/r1.log"; }
kill "${RT[1]}"; wait "${RT[1]}" 2>/dev/null; RT[1]=""

echo "two instances behind a balancer"
start_balancer(){
  if [ "${BALANCER:-}" != python ] && command -v docker >/dev/null \
     && { docker image inspect $CADDY >/dev/null 2>&1 || timeout 30 docker pull -q $CADDY >/dev/null 2>&1; }; then
    printf '{\n  admin off\n}\nhttp://127.0.0.1:%s {\n  reverse_proxy 127.0.0.1:%s 127.0.0.1:%s {\n    lb_policy round_robin\n    health_uri /readyz\n    health_interval 300ms\n  }\n}\n' \
      "$LB" "$IN1" "$IN2" > "$S/Caddyfile"
    chmod 755 "$S"
    CONTAINER="readyz-e2e-$$"
    docker run -d --rm --name "$CONTAINER" --network host -v "$S/Caddyfile:/etc/caddy/Caddyfile:ro" $CADDY >/dev/null \
      && until_ok 15 curl -s -m 1 -o /dev/null "http://127.0.0.1:$LB/" && { echo "  (Caddy)"; return 0; }
    docker rm -f "$CONTAINER" >/dev/null 2>&1; CONTAINER=""
  fi
  cat > "$S/balancer.py" <<'PY'
import http.client, itertools, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
port, *backends = map(int, sys.argv[1:])
ready, turn = [], itertools.count()
def ask(to, method, path, body=None):
    c = http.client.HTTPConnection("127.0.0.1", to, timeout=3)
    c.request(method, path, body)
    return c.getresponse().status
def look():
    while True:
        up = []
        for b in backends:
            try:
                if ask(b, "GET", "/readyz") == 200: up.append(b)
            except OSError: pass
        ready[:] = up
        time.sleep(0.3)
class Forward(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        up = list(ready)
        try: code = ask(up[next(turn) % len(up)], "POST", self.path, body) if up else 503
        except OSError: code = 502
        self.send_response(code); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *_): pass
threading.Thread(target=look, daemon=True).start()
ThreadingHTTPServer(("127.0.0.1", port), Forward).serve_forever()
PY
  python3 -I "$S/balancer.py" "$LB" "$IN1" "$IN2" & BALANCER_PID=$!
  echo "  (the script's balancer)"
}

# posts an event each 20 ms until $3 is there, on one connection as long as it
# lasts, and never again: what was accepted, and what was not
cat > "$S/client.py" <<'PY'
import http.client, os, sys, time
port, first, stop, out = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4]
c, n, at = None, first, time.monotonic()
with open(out, "w") as log:
    while not os.path.exists(stop):
        try:
            c = c or http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            c.request("POST", "/ingest/orders.raw", '{"id":%d}' % n, {"Content-Type": "application/json"})
            r = c.getresponse(); r.read()
            log.write("%d %d\n" % (n, r.status))
        except (OSError, http.client.HTTPException):
            c = None
            log.write("%d 0\n" % n)
        n, at = n + 1, at + 0.02
        time.sleep(max(0, at - time.monotonic()))
PY

# turns NAME FIRST-ID DRAIN: each instance stopped and started again in turn
# under the client, then what came of it in $sent, $refused, $lost and $twice
turns(){
  local n port name="$1"
  for n in 1 2; do
    kill "${RT[$n]}"; wait "${RT[$n]}" 2>/dev/null
    runtime "$n" VEJAS_CLUSTER=1 VEJAS_DRAIN_SECS="$3"
    port=$IN1; [ "$n" = 2 ] && port=$IN2
    until_ok 30 says "$port" '200 ' || { ko "instance $n never ready again"; tail -20 "$S/r$n.log"; }
  done
  rm -f "$S/stop"
  python3 -I "$S/client.py" "$LB" "$2" "$S/stop" "$S/$name" & CLIENT=$!
  sleep 1
  for n in 1 2; do
    kill "${RT[$n]}"; wait "${RT[$n]}" 2>/dev/null
    runtime "$n" VEJAS_CLUSTER=1 VEJAS_DRAIN_SECS="$3"
    port=$IN1; [ "$n" = 2 ] && port=$IN2
    until_ok 30 says "$port" '200 ' || { ko "instance $n never ready again"; tail -20 "$S/r$n.log"; }
    sleep 1
  done
  : > "$S/stop"; wait "$CLIENT" 2>/dev/null; CLIENT=""
  awk '$2 == 202 {print $1}' "$S/$name" | sort > "$S/$name.accepted"
  sent=$(wc -l < "$S/$name"); refused=$(awk '$2 != 202' "$S/$name" | wc -l)
  handled(){ grep -o '"order": *[0-9]*' "$S/sink" | grep -o '[0-9]*$' | awk -v a="$2" -v n="$sent" '$1 >= a && $1 < a + n' | sort; }
  all_handled(){ [ -z "$(comm -23 "$S/$name.accepted" <(handled x "$1" | uniq))" ]; }
  until_ok 20 all_handled "$2" || true
  sleep 1
  lost=$(comm -23 "$S/$name.accepted" <(handled x "$2" | uniq) | wc -l)
  twice=$(handled x "$2" | uniq -d | wc -l)
}

# both instances up, and the balancer before them
for n in 1 2; do runtime "$n" VEJAS_CLUSTER=1; done
until_ok 30 says "$IN1" '200 ' && until_ok 30 says "$IN2" '200 ' || { ko "the two never ready"; tail -20 "$S/r2.log"; exit 1; }
start_balancer
until_ok 15 posted "http://127.0.0.1:$LB/ingest/orders.raw" '{"id":2}' || ko "the balancer takes no event"

turns drained 1000 2
if [ "$sent" -gt 100 ] && [ "$refused" = 0 ] && [ "$lost" = 0 ] && [ "$twice" = 0 ]; then
  ok "with a drain of 2 s: $sent requests, none refused, none lost, none twice"
else ko "with a drain: $sent requests, $refused refused, $lost lost, $twice twice"; fi

turns at_once 100000 0
if [ "$refused" -gt 0 ]; then ok "without it, the check finds: $sent requests, $refused refused, $lost lost, $twice twice"
else ko "without the drain nothing failed in $sent requests: the check finds nothing"; fi

kill "${RT[1]}" "${RT[2]}"; wait "${RT[1]}" "${RT[2]}" 2>/dev/null; RT=("" "" "")

[ $fail = 0 ] && echo "PASS" || echo "FAIL"
exit $fail
