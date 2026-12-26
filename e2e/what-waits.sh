#!/bin/bash
# What waits near the stream's age limit is said, and what the stream lets go
# of before a unit was given it (VEJAS_STREAM_MAX_AGE_SECS): a sink that holds
# for a system that is away, and a flow that is removed. A line in the log, an
# event on vx.dlq.events, /metrics and /topology. With no limit, none of it,
# and every message arrives. A limit in messages: a sink slower than what
# comes loses, and it is said; one that is behind and loses nothing is not,
# until a burst takes the place of all that waited. A message that failed, and
# would come again only after the stream let go of it, is a dead letter at once.
#   e2e/what-waits.sh                            (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d)
RT=""; NP=""; SUB=""; SYS=""
stop(){ kill $RT $NP $SUB $SYS 2>/dev/null; wait $RT $NP $SUB $SYS 2>/dev/null; RT=""; NP=""; SUB=""; SYS=""; }
trap 'stop; rm -rf "$S"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

PORT=${PORT:-4391}; HP=${HP:-8891}; SP=${SP:-8892}; URL=nats://127.0.0.1:$PORT; H="http://127.0.0.1:$HP"
ports_free "$PORT" "$HP" "$SP" || exit 1

# the system the sink delivers to: it writes down the id of each request
cat > "$S/system.py" <<'PY'
import http.server, json, sys, time
class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        time.sleep(float(sys.argv[3]))
        with open(sys.argv[2], "a") as f:
            f.write(body["id"] + "\n")
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()
    def log_message(self, *args):
        pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
PY

# until_true SECONDS COMMAND...
until_true(){ local n=$(($1 * 10)); shift; for _ in $(seq 1 $n); do "$@" && return 0; sleep 0.1; done; return 1; }
log(){ matches -F -- "$1" < "$S/rt.log"; }
metric(){ curl -s -m 5 "$H/metrics" | awk -v l="$1{unit=\"$2\"}" '$1 == l { print $2 }'; }
# field UNIT NAME: what /topology says of it
field(){ curl -s -m 5 "$H/topology" | python3 -c 'import json,sys
t = json.load(sys.stdin)
u = next(u for u in t["flows"] + t["connectors"] if u["name"] == sys.argv[1])
print(json.dumps(u.get(sys.argv[2], "absent")))' "$1" "$2"; }
event(){ matches -E "\"transition\":\"$1\".*\"unit\":\"$2\"|\"unit\":\"$2\".*\"transition\":\"$1\"" < "$S/events"; }
taken(){ sort -u "$S/taken" | wc -l; }
send(){ for i in $(seq "$2" "$3"); do nats -s $URL pub "vx.$1" "{\"id\":\"$i\"}" > /dev/null 2>&1; done; }

# begin DIR [AGE]: a bus, a runtime with a sink and a flow, the system away
begin(){
  local d="$S/$1"; mkdir -p "$d/connectors" "$d/flows"
  printf 'driver "http-out"\nSUBJECT = "sk.pay"\nURL = "http://127.0.0.1:%s/pay"\nATTEMPTS = 1\nDELAY_MS = 300\nPROBE_MAX_MS = 1000\n' $SP > "$d/connectors/pay.vjs"
  printf 'source "vx.orders"\nemit "vx.done", {id: id}\n' > "$d/flows/orders.vjs"
  : > "$S/taken"
  nats-server -js -sd "$d/n" -a 127.0.0.1 -p $PORT > /dev/null 2>&1 & NP=$!
  until_true 5 nats -s $URL server check connection > /dev/null 2>&1
  nats -s $URL sub 'vx.dlq.events' --raw > "$S/events" 2>/dev/null & SUB=$!
  runtime "$@"
}
# runtime DIR [AGE]: the runtime of that workspace
runtime(){
  env ${2:+VEJAS_STREAM_MAX_AGE_SECS=$2} NATS_URL=$URL VEJAS_ROOT="$S/$1" VEJAS_HTTP_ADDR=127.0.0.1:$HP "$BIN" > "$S/rt.log" 2>&1 & RT=$!
  until_true 10 log "consuming vx.sk.pay"
  until_true 10 log "consuming vx.orders"
}
system_up(){ python3 "$S/system.py" $SP "$S/taken" "${1:-0}" & SYS=$!; }
# bounded DIR MESSAGES: the stream keeps that many. The runtime starts again,
# on a stream that holds a message: it looks at once, then every second or so
bounded(){
  nats -s $URL stream edit VEJAS --max-msgs="$2" -f > /dev/null 2>&1 || return 1
  send orders 1 1
  kill $RT; wait $RT 2>/dev/null
  runtime "$1"
}
# flood COUNT: that many for the sink, 200 a second at most
flood(){ nats -s $URL pub vx.sk.pay '{"id":"{{Count}}"}' --count="$1" --sleep=5ms > /dev/null 2>&1; }

echo "== an age limit of 6 s"
begin limit 6
send sk.pay 1 1
sleep 1
send sk.pay 2 10
# the flow's file is removed: its consumer stays, and messages come for it
rm "$S/limit/flows/orders.vjs"
curl -s -m 5 -o /dev/null -X POST "$H/reload"
sleep 1
send orders 1 3
until_true 8 log "connector:pay: its oldest message waits since" && ok "the sink: said before the stream lets go" || ko "the sink: nothing said before"
until_true 8 log "flow_orders: its oldest message waits since" && ok "the removed flow: said too, by the name of its consumer" || ko "the removed flow: nothing said before"
case "$(metric vejas_unit_oldest_waiting_seconds connector:pay)" in [1-9]*) ok "the age of the oldest is in /metrics" ;; *) ko "no age in /metrics" ;; esac
field connector:pay waits_since | matches -E '^"20' && ok "and since when in /topology" || ko "no waits_since in /topology"
sleep 8
log "connector:pay: the stream let go of messages that waited for it" && ok "the sink: what went unread is said" || ko "the sink: nothing said of what went"
log "flow_orders: the stream let go of messages that waited for it" && ok "the removed flow: what went is said too" || ko "the removed flow: nothing said of what went"
for unit in connector:pay flow_orders; do
  case "$(metric vejas_unit_unread_let_go_total $unit)" in [1-9]*) ok "$unit: counted" ;; *) ko "$unit: not counted" ;; esac
  until_true 3 event waiting $unit && until_true 3 event let_go $unit && ok "$unit: both events on vx.dlq.events" || ko "$unit: events missing"
done
field connector:pay let_go | matches -F '"from": "20' && ok "/topology gives what went, from and to" || ko "no let_go in /topology"
system_up
until_true 10 grep -qx 1 "$S/taken" && ok "the message in hand reaches the system" || ko "the message in hand is lost: $(tr '\n' ' ' < "$S/taken")"
[ "$(taken)" -lt 10 ] && ok "the sink took $(taken) of 10" || ko "nothing went: the check above proves nothing"
stop

echo "== no limit"
begin none
send sk.pay 1 10
sleep 12
system_up
until_true 20 bash -c "[ \$(sort -u '$S/taken' | wc -l) -eq 10 ]" && ok "all ten arrive" || ko "$(taken) of 10 arrive"
log "waits since" || log "let go of messages" && ko "something is said" || ok "nothing is said"
curl -s -m 5 "$H/metrics" | matches -E '^vejas_unit_(oldest_waiting|unread_let_go)' && ko "lines in /metrics" || ok "no line in /metrics"
[ "$(field connector:pay waits_since)" = '"absent"' ] && ok "no field in /topology" || ko "a field in /topology"
[ -s "$S/events" ] && ko "an event: $(head -1 "$S/events")" || ok "no event"

stop

echo "== 300 messages, a sink that takes 50 a second"
begin slow
bounded slow 300 || ko "the stream has no limit: the checks below prove nothing"
system_up 0.02
flood 2000
log "connector:pay: the stream let go of messages that waited for it" && ok "what the sink was not given is said" || ko "nothing said of what went"
case "$(metric vejas_unit_unread_let_go_total connector:pay)" in [1-9]*) ok "counted" ;; *) ko "not counted" ;; esac
field connector:pay let_go | matches -F '"from": "20' && ok "/topology gives what went" || ko "no let_go in /topology"
[ "$(taken)" -lt 2000 ] && ok "the sink took $(taken) of 2000" || ko "nothing went: the checks above prove nothing"
stop

echo "== 10000 messages, the same sink, behind"
begin behind
bounded behind 10000 || ko "the stream has no limit"
system_up 0.02
flood 600
[ "$(taken)" -lt 600 ] && ok "the sink is behind" || ko "not behind: the checks below prove nothing"
until_true 8 bash -c "curl -s -m 5 $H/metrics | grep -E '^vejas_unit_oldest_waiting_seconds\{unit=\"connector:pay\"\} [1-9]' > /dev/null" && ok "a look saw what waits" || ko "no look while behind: the checks below prove nothing"
until_true 30 bash -c "[ \$(sort -u '$S/taken' | wc -l) -eq 600 ]" && ok "all 600 arrive" || ko "$(taken) of 600 arrive"
sleep 2
log "let go of messages" && ko "a loss is said" || ok "no loss is said"
[ "$(metric vejas_unit_unread_let_go_total connector:pay)" = 0 ] && ok "none counted" || ko "a loss counted"
[ "$(field connector:pay let_go)" = null ] && ok "no let_go in /topology" || ko "a let_go in /topology"

stop

echo "== 1000 messages, the sink behind, then 5000 at once"
begin burst
bounded burst 1000 || ko "the stream has no limit"
system_up 0.005
nats -s $URL pub vx.sk.pay '{"id":"{{Count}}"}' --count=900 > /dev/null 2>&1
until_true 8 bash -c "curl -s -m 5 $H/metrics | grep -E '^vejas_unit_oldest_waiting_seconds\{unit=\"connector:pay\"\} [1-9]' > /dev/null" && ok "a look saw what waits" || ko "no look while behind: the checks below prove nothing"
# the sink is given what waited first, before the next look
sleep 0.6
log "let go of messages" && ko "a loss before the burst: the checks below prove nothing" || ok "nothing lost yet"
nats -s $URL pub vx.sk.pay '{"id":"burst{{Count}}"}' --count=5000 > /dev/null 2>&1
until_true 8 log "connector:pay: the stream let go of messages that waited for it" && ok "what the burst took is said" || ko "nothing said of what the burst took"
field connector:pay let_go | matches -F '"from": "20' && ok "/topology gives what went" || ko "no let_go in /topology"
stop

echo "== a message that failed, and the stream lets go of it before it comes again"
# refuse the sink's requests
cat > "$S/refuses.py" <<'PY'
import http.server, sys
class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.send_response(500)
        self.send_header("Content-Length", "0")
        self.end_headers()
    def log_message(self, *args):
        pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
PY
# fails_one DIR [AGE]: beside what begin starts, a flow whose run fails on n = 0
fails_one(){
  begin "$@"
  printf 'source "vx.div"\nemit "vx.out.div", {id: id, r: 10 / n}\n' > "$S/$1/flows/div.vjs"
  curl -s -m 5 -o /dev/null -X POST "$H/reload"
  until_true 10 log "consuming vx.div"
}
# letter UNIT: "attempts error" of each dead letter whose unit names UNIT
letter(){ curl -s -m 5 "$H/dlq" | python3 -c 'import json,sys
for l in json.load(sys.stdin)["dead_letters"]:
    if sys.argv[1] in l["unit"]: print(l["attempts"], l["last_error"])' "$1"; }
has_letter(){ [ -n "$(letter "$1")" ]; }
div(){ nats -s $URL pub vx.div "{\"id\":\"$1\",\"n\":0}" > /dev/null 2>&1; }

fails_one last 6
# DELAY_MS puts the next delivery past the age limit
printf 'driver "http-out"\nSUBJECT = "sk.no"\nURL = "http://127.0.0.1:%s/no"\nWHEN_DOWN = "dead-letter"\nATTEMPTS = 1\nDELAY_MS = 6000\n' $SP > "$S/last/connectors/no.vjs"
curl -s -m 5 -o /dev/null -X POST "$H/reload"
until_true 10 log "consuming vx.sk.no"
python3 "$S/refuses.py" $SP & SYS=$!
div 1
send sk.no 1 1
for unit in div no; do
  until_true 4 has_letter $unit
  got=$(letter $unit)
  [ "$(printf '%s\n' "$got" | grep -c .)" = 1 ] && ok "$unit: one dead letter" || ko "$unit: not one letter: $got"
  case "$got" in "1 "*"the stream lets go of it before its next "*) ok "$unit: at its first attempt, and it says why" ;; *) ko "$unit: $got" ;; esac
done
stop

echo "== the same without a limit: five runs first"
VEJAS_ACK_WAIT_SECS=1 fails_one five
div 1
until_true 20 has_letter div
got=$(letter div)
case "$got" in "5 "*) ok "the letter comes after five runs" ;; *) ko "without a limit: $got" ;; esac
printf '%s' "$got" | matches -F "lets go" && ko "it speaks of a limit that is not there" || ok "and speaks of no limit"
stop

[ $fail -eq 0 ] && echo "PASS" || { echo "FAIL"; grep -E 'waits|let go|held|error' "$S/rt.log" | head -20; }
exit $fail
