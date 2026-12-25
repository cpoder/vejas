#!/bin/bash
# A poll and a timer keep their schedule over a restart: a poll that is
# restarted waits for its turn, one whose manifest was edited goes at once,
# and a timer's ticks keep their beat. What a poll leaves out is shown.
#   e2e/polls-keep-schedule.sh            (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; API=""; SUB=""
trap 'kill $RT $NP $API $SUB 2>/dev/null; wait $RT $NP $API $SUB 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

URL=nats://127.0.0.1:4288; H="127.0.0.1:8788"; API_PORT=18811
ports_free 4288 8788 "$API_PORT" || exit 1
mkdir -p "$R/connectors"
cat > "$R/connectors/poll.vjs" <<V
# connector: poll
driver "http-poll"
URL = "http://127.0.0.1:$API_PORT/poll"
SUBJECT = "vx.e2e.polled"
INTERVAL_SECS = 600
V
cat > "$R/connectors/tick.vjs" <<V
# connector: tick
driver "timer"
SUBJECT = "vx.e2e.tick"
INTERVAL_SECS = 3
V
cat > "$R/connectors/api.vjs" <<V
# connector: api
driver "oauth-poll"
TOKEN_URL = "http://127.0.0.1:$API_PORT/token"
CLIENT_ID = "c"
CLIENT_SECRET = "e2e-client-secret"
BASE_URL = "http://127.0.0.1:$API_PORT"
ENDPOINTS = ["/big", "/pages"]
EXPAND = [{"name": "hosts", "list": "/hosts", "detail": "/host/{id}", "key": "id", "as": "detail"}]
MAX_PAGES = 1
SUBJECT = "vx.e2e.api"
INTERVAL_SECS = 600
V
python3 -c '
import http.server, json, sys
base = "http://127.0.0.1:" + sys.argv[1]
class H(http.server.BaseHTTPRequestHandler):
    def answer(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        p, code = self.path, 200
        print(p, flush=True)
        if p == "/token": body = json.dumps({"access_token": "tok-e2e-schedule-01", "expires_in": 3600})
        elif p == "/big": body = json.dumps({"value": ["x" * 1000] * 1100})
        elif p == "/pages": body = json.dumps({"value": [1], "@odata.nextLink": base + "/pages?p=2"})
        elif p == "/hosts": body = json.dumps({"value": [{"id": 41}, {"id": 42}, {}]})
        elif p == "/host/41": body = json.dumps({"lines": 3})
        elif p == "/host/42": body, code = "gone", 404
        else: body = chr(0xfeff) + json.dumps({"n": 1})
        b = body.encode()
        self.send_response(code)
        self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)
    do_GET = answer
    do_POST = answer
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
' $API_PORT > "$S/asked" & API=$!
nats-server -js -sd "$S/n" -a 127.0.0.1 -p 4288 > /dev/null 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
# a first poll that finds nobody waits for its next turn, ten minutes later
for _ in $(seq 1 100); do (exec 3<>"/dev/tcp/127.0.0.1/$API_PORT") 2>/dev/null && break; sleep 0.1; done
nats -s $URL sub 'vx.e2e.>' > "$S/bus" 2>&1 & SUB=$!

start(){
  NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=$H "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 1 100); do curl -sf -m 1 -o /dev/null "http://$H/healthz" && return; sleep 0.1; done
}
stop(){ kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""; }
asked(){ grep -cx "$1" "$S/asked"; }
until_asked(){ for _ in $(seq 1 100); do [ "$(asked "$1")" -ge "$2" ] && return; sleep 0.1; done; return 1; }

start
until_asked /poll 1 && until_asked /host/42 1 || ko "the polls did not go at their first start: $(grep -aE 'connector:(poll|api)' "$S/rt.log" | tail -3 | cut -c1-200)"
sleep 4   # a tick
stop; start; sleep 4; stop
[ "$(asked /poll)" = 1 ] && [ "$(asked /big)" = 1 ] \
  && ok "a poll that is restarted waits for its turn" || ko "asked again after a restart: $(sort "$S/asked" | uniq -c | tr '\n' ' ')"
echo '# edited' >> "$R/connectors/poll.vjs"
start
until_asked /poll 2 && ok "a poll whose manifest was edited goes at once" || ko "the edited poll did not go"
stop

echo "── the timer's beat"
# the dues of the ticks, from their ids
T=$(grep -ao 'timer:connector:tick:[0-9]*' "$S/bus" | cut -d: -f4 | tr '\n' ' ')
python3 -c 'import sys
due = [int(x) for x in sys.argv[1].split()]
sys.exit(not (len(due) >= 2 and all(b - a == 3000 for a, b in zip(due, due[1:]))))' "$T" \
  && ok "its ticks are 3 s apart over the restarts, none twice" || ko "ticks due at: $T"

echo "── what a poll leaves out"
grep -q '/big: a page of [0-9,]* bytes, more than the bus takes ([0-9,]* at most)' "$S/rt.log" \
  && ok "a page over the bus's size" || ko "big: $(grep -m2 'connector:api' "$S/rt.log" | cut -c1-200)"
grep -qF '/pages: MAX_PAGES (1) reached, a next page is not read' "$S/rt.log" \
  && ok "a next page past MAX_PAGES" || ko "no MAX_PAGES line"
grep -q 'hosts: 2 of 3 details are missing, the last one: an item with no id under "id"' "$S/rt.log" \
  && ok "the details that are missing, once a page" || ko "details: $(grep -m1 'missing' "$S/rt.log" | cut -c1-200)"
grep -qF '"detail":{"lines":3}' "$S/bus" && ok "an id that is a number has its detail" || ko "no detail for a number"
grep -qx '{"n": 1}' "$S/bus" && ok "a byte order mark is passed over" || ko "the polled body: $(grep -a -A1 'vx.e2e.polled' "$S/bus" | head -3 | tr '\n' ' ')"

[ $fail -eq 0 ] && echo "POLLS AND TIMERS KEEP THEIR SCHEDULE" || echo "SCHEDULE CHECKS FAILED"
exit $fail
