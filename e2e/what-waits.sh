#!/bin/bash
# What waits near the stream's age limit is said, and what the stream lets go
# of before a unit was given it (VEJAS_STREAM_MAX_AGE_SECS): a sink that holds
# for a system that is away, and a flow that is removed. A line in the log, an
# event on vx.dlq.events, /metrics and /topology. With no limit, nothing goes. A limit in messages: a sink slower than what
# comes loses, and it is said; one that is behind and loses nothing is not,
# until a burst takes the place of all that waited. How many at least went is
# said, on a stream that others fill. A message that a unit was
# given and did not ack is a dead letter if the stream lets go of it before the
# bus gives it again: after a failure, a refused emit, a burst, a stop, or a
# bus that was frozen. With no limit, a unit that is behind is said too.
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

# letter UNIT: "attempts error" of each dead letter whose unit names UNIT
letter(){ curl -s -m 5 "$H/dlq" | python3 -c 'import json,sys
for l in json.load(sys.stdin)["dead_letters"]:
    if sys.argv[1] in l["unit"]: print(l["attempts"], l["last_error"])' "$1"; }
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
# the flow's file is removed: its consumer stays, and messages come for it.
# Another flow reads another subject from now on: the same for its former one
rm "$S/limit/flows/orders.vjs"
printf 'source "vx.moved.a"\nemit "vx.done", {id: id}\n' > "$S/limit/flows/moved.vjs"
curl -s -m 5 -o /dev/null -X POST "$H/reload"
until_true 5 log "consuming vx.moved.a"
sed -i 's/moved.a/moved.b/' "$S/limit/flows/moved.vjs"
curl -s -m 5 -o /dev/null -X POST "$H/reload"
until_true 5 log "consuming vx.moved.b"
send orders 1 3
send moved.a 1 3
until_true 8 log "connector:pay: its oldest message waits since" && ok "the sink: said before the stream lets go" || ko "the sink: nothing said before"
until_true 8 log "flow_orders: its oldest message waits since" && ok "the removed flow: said too, by the name of its consumer" || ko "the removed flow: nothing said before"
until_true 8 log "flow_moved: its oldest message waits since" && ok "what the edited flow reads no more: said too, by the name of its consumer" || ko "the edited flow: nothing said before"
log "flow:moved: its oldest message waits since" && ko "said as a wait of the edited flow" || ok "not as a wait of the edited flow"
[ "$(field flow:moved waits_since) $(field flow:moved waiting_messages)" = "null 0" ] && ok "nothing waits for it in /topology" || ko "/topology: $(field flow:moved waits_since) $(field flow:moved waiting_messages)"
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

echo "== no limit, a sink that takes one message a second: it is behind"
system_up 1
# behind after 20 s here, ten minutes unless set
VEJAS_BEHIND_SECS=20 begin none
send sk.pay 1 100
behind="connector:pay: its oldest message waits since"
# looks come every 30 s
until_true 75 log "$behind" && ok "said behind" || ko "nothing said of the sink"
matches -E "waits since .*, [1-9][0-9]* wait\$" < "$S/rt.log" && ok "with how many wait" || ko "no number: $(grep 'waits since' "$S/rt.log")"
field connector:pay waits_since | matches -E '^"20' && ok "since when, in /topology" || ko "no waits_since in /topology"
field connector:pay waiting_messages | matches -E '^[1-9]' && ok "how many, in /topology" || ko "no waiting_messages in /topology"
field connector:pay let_go | matches -F '"absent"' && ok "no let_go without a limit" || ko "a let_go without a limit"
case "$(metric vejas_unit_waiting_messages connector:pay)" in [1-9]*) ok "how many, in /metrics" ;; *) ko "no count in /metrics" ;; esac
case "$(metric vejas_unit_oldest_waiting_seconds connector:pay)" in [1-9]*) ok "their age too" ;; *) ko "no age in /metrics" ;; esac
until_true 3 event behind connector:pay && ok "the event on vx.dlq.events" || ko "no behind event"
until_true 90 bash -c "[ \$(sort -u '$S/taken' | wc -l) -eq 100 ]" && ok "all 100 arrive" || ko "$(taken) of 100 arrive"
caught_up(){ [ "$(field connector:pay waiting_messages)" = 0 ] && [ "$(field connector:pay waits_since)" = null ]; }
until_true 45 caught_up && ok "caught up: nothing waits, and since no time" || ko "still $(field connector:pay waiting_messages) since $(field connector:pay waits_since)"
[ "$(metric vejas_unit_oldest_waiting_seconds connector:pay)" = 0 ] && ok "the age is 0" || ko "an age with nothing waiting"
[ "$(grep -cF "$behind" "$S/rt.log")" = 1 ] && ok "said once" || ko "said $(grep -cF "$behind" "$S/rt.log") times"
log "let go of messages" && ko "a loss is said" || ok "no loss is said"
curl -s -m 5 "$H/metrics" | matches -E '^vejas_(unit_unread_let_go|stream_unseen)' && ko "lines of a limit in /metrics" || ok "no line of a limit in /metrics"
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

echo "== a loss that ends, then a stop within ten minutes of its first line"
begin stopped
bounded stopped 300 || ko "the stream has no limit: the checks below prove nothing"
system_up 0.02
flood 1500
kill $RT; wait $RT 2>/dev/null; RT=""
sleep 0.5
# what the lines say, and the events: each line counts what none said before
# it. What came and went between two looks is in none: a loaded machine looks
# late, and half is asked for
lines=$(grep -c 'connector:pay: the stream let go' "$S/rt.log")
said=$(sed -n 's/.*connector:pay: the stream let go.* \([0-9]*\) of them at least.*/\1/p' "$S/rt.log" | awk '{n += $1} END {print n + 0}')
told=$(grep -F '"unit":"connector:pay"' "$S/events" | grep -o '{[^{}]*"transition":"let_go"[^{}]*}' | grep -o '"messages":[0-9]*' | awk -F: '{n += $2} END {print n + 0}')
waits=$(nats -s $URL consumer info VEJAS connector_pay --json | python3 -c 'import json,sys
c = json.load(sys.stdin)
print(c["num_pending"] + c["num_ack_pending"])')
lost=$((1500 - $(taken) - ${waits:-0}))
[ "$lost" -gt 200 ] && ok "$lost went that the sink was not given" || ko "$lost went: the checks below prove nothing"
[ "$lines" -ge 2 ] && ok "$lines lines, one as the runtime stopped among them" || ko "$lines line: nothing said at the stop"
[ "$said" -le "$lost" ] && [ "$said" -ge $((lost / 2)) ] && ok "the lines add up to $said of $lost" || ko "the lines add up to $said, $lost went"
[ "$told" = "$said" ] && ok "and the events to the same" || ko "the events add up to $told, the lines to $said"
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

echo "== a sink behind on a stream that others fill, the bus frozen for longer than some of what waits has left"
begin counted 8
system_up 0.02
# many COUNT SUBJECT NAME
many(){ nats -s $URL pub "vx.$2" "{\"id\":\"$3{{Count}}\"}" --count="$1" > /dev/null 2>&1; }
many 400 sk.pay old
many 400 other x
sleep 3
many 50 sk.pay young
many 100 other x
sleep 1
# the runtime too, so that what comes next is there before it looks again
kill -STOP $RT $NP
sleep 5
kill -CONT $NP
many 200 sk.pay new
kill -CONT $RT
until_true 10 log "of them at least" && ok "said, with a number" || ko "no number said"
until_true 20 bash -c "[ \$(grep -c '^new' '$S/taken') -ge 200 ]" || ko "the sink did not catch up"
sleep 1
went=$((650 - $(taken) - $(letter pay | grep -c .)))
n=$(sed -n 's/.*connector:pay: .*, \([0-9]*\) of them at least$/\1/p' "$S/rt.log" | head -1)
[ "${n:-0}" -le "$went" ] && [ "$((${n:-0} * 2))" -ge "$went" ] && [ "$went" -gt 0 ] && ok "$n of the $went that went" || ko "said ${n:-none}, $went went"
# the last loss seen: a second look can find some more of it
field connector:pay let_go | matches -E '"messages": [1-9]' && ok "/topology gives a number" || ko "no number in /topology: $(field connector:pay let_go)"
until_true 3 grep -q "\"messages\":$n" "$S/events" && ok "the event too" || ko "no number in the event"
stop

echo "== the runtime frozen for longer than the stream keeps, while another client publishes"
begin frozen 3
sleep 2
log "the bus was not reached" && ko "said before the freeze: the checks below prove nothing" || ok "nothing said yet"
kill -STOP $RT
nats -s $URL pub vx.orders '{"id":"{{Count}}"}' --count=10 > /dev/null 2>&1
sleep 7
kill -CONT $RT
until_true 15 log "messages came to the stream VEJAS and were let go of meanwhile" && ok "what went by is said" || ko "nothing said of what went by"
until_true 3 grep -q '"transition":"unseen"' "$S/events" && ok "the event on vx.dlq.events" || ko "no unseen event"
curl -s -m 5 "$H/metrics" | matches -E '^vejas_stream_unseen_total [1-9]' && ok "counted in /metrics" || ko "not counted"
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
has_letter(){ [ -n "$(letter "$1")" ]; }
div(){ nats -s $URL pub vx.div "{\"id\":\"$1\",\"n\":0}" > /dev/null 2>&1; }

fails_one last 6
# DELAY_MS puts the next delivery past the age limit
printf 'driver "http-out"\nSUBJECT = "sk.no"\nURL = "http://127.0.0.1:%s/no"\nWHEN_DOWN = "dead-letter"\nATTEMPTS = 1\nDELAY_MS = 9000\n' $SP > "$S/last/connectors/no.vjs"
curl -s -m 5 -o /dev/null -X POST "$H/reload"
until_true 10 log "consuming vx.sk.no"
python3 "$S/refuses.py" $SP & SYS=$!
div 1
send sk.no 1 1
sleep 2
has_letter div || has_letter no && ko "a letter while the stream holds the message" || ok "no letter while the stream holds the message"
for unit in div no; do
  until_true 20 has_letter $unit
  got=$(letter $unit)
  [ "$(printf '%s\n' "$got" | grep -c .)" = 1 ] && ok "$unit: one dead letter" || ko "$unit: not one letter: $got"
  case "$got" in "1 "*"the stream let go of it before its next "*) ok "$unit: after its one attempt, and it says why" ;; *) ko "$unit: $got" ;; esac
done
stop

echo "== the same without a limit: five runs first"
VEJAS_ACK_WAIT_SECS=1 fails_one five
div 1
until_true 20 has_letter div
got=$(letter div)
case "$got" in "5 "*) ok "the letter comes after five runs" ;; *) ko "without a limit: $got" ;; esac
printf '%s' "$got" | matches -F "let go" && ko "it speaks of a limit that is not there" || ok "and speaks of no limit"
stop

echo "== a message that failed, behind a sink's hand that takes longer than the limit"
# the system takes a second for each request, and refuses id 1 once
cat > "$S/slow.py" <<'PY'
import http.server, json, sys, time
refused = []
class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        time.sleep(float(sys.argv[3]))
        ok = body["id"] != "1" or bool(refused)
        if ok:
            with open(sys.argv[2], "a") as f:
                f.write(body["id"] + "\n")
        else:
            refused.append(1)
        self.send_response(200 if ok else 500)
        self.send_header("Content-Length", "0")
        self.end_headers()
    def log_message(self, *args):
        pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
PY
# it listens before a runtime sends to it
slow_system(){ python3 "$S/slow.py" $SP "$S/taken" "$1" & SYS=$!; until_true 5 bash -c "exec 3<>/dev/tcp/127.0.0.1/$SP" 2>/dev/null; }
# beside what begin starts, a sink that does not hold
slow_sink(){
  printf 'driver "http-out"\nSUBJECT = "sk.slow"\nURL = "http://127.0.0.1:%s/slow"\nWHEN_DOWN = "dead-letter"\nATTEMPTS = 1\nDELAY_MS = 300\n' $SP > "$S/$1/connectors/slow.vjs"
  curl -s -m 5 -o /dev/null -X POST "$H/reload"
  until_true 10 log "consuming vx.sk.slow"
}
# halt / restart DIR [AGE]: the runtime stops, or starts again
halt(){ kill $RT; wait $RT 2>/dev/null; }
letters(){ letter "$1" | grep -c .; }

begin hand 8
slow_sink hand
halt
send sk.slow 1 12
slow_system 1
runtime hand 8
until_true 20 has_letter slow
got=$(letter slow)
case "$got" in "1 "*"the stream let go of it before its next delivery"*) ok "the message is a dead letter once the stream let go of it" ;; *) ko "behind a hand: $got" ;; esac
until_true 20 bash -c "[ \$(sort -u '$S/taken' | wc -l) -eq 11 ]" && ok "the eleven others are sent" || ko "$(taken) of 11 sent"
stop

echo "== the same, the first message alone in its request: the others come while it is sent"
begin after 8
slow_sink after
slow_system 1
send sk.slow 1 1
sleep 0.3
send sk.slow 2 12
until_true 20 has_letter slow
got=$(letter slow)
case "$got" in "1 "*"the stream let go of it before its next delivery"*) ok "the message is a dead letter once the stream let go of it" ;; *) ko "alone in its request: $got" ;; esac
until_true 20 bash -c "[ \$(sort -u '$S/taken' | wc -l) -eq 11 ]" && ok "the eleven others are sent" || ko "$(taken) of 11 sent"
stop

echo "== the same limit, a unit that is up to date: it keeps its tries"
begin upto 60
slow_sink upto
slow_system 0
send sk.slow 1 1
until_true 10 grep -qx 1 "$S/taken" && ok "sent at its second try" || ko "not sent"
sleep 6
has_letter slow && ko "a letter: $(letter slow)" || ok "and no letter"
stop

echo "== an emit the stream refuses, under an age limit shorter than the ack wait"
begin refused 20
printf 'source "vx.div"\nemit "vx.out.div", {id: id}\n' > "$S/refused/flows/div.vjs"
curl -s -m 5 -o /dev/null -X POST "$H/reload"
until_true 10 log "consuming vx.div"
halt
nats -s $URL pub vx.div '{"id":"1"}' > /dev/null 2>&1
# refused for its own subject: a stream with no room at all is waited for
# (e2e/no-room.sh)
nats -s $URL pub vx.out.div '{}' > /dev/null 2>&1
nats -s $URL stream edit VEJAS --max-msgs-per-subject=1 --discard=new --discard-per-subject -f > /dev/null 2>&1 || ko "the stream takes more: the check below proves nothing"
runtime refused 20
until_true 35 has_letter div
got=$(letter div)
case "$got" in "1 publish vx.out.div"*"the stream let go of it before its next run"*) ok "a dead letter once the stream let go of it" ;; *) ko "refused: $got" ;; esac
stop

echo "== a stop with a long hand: a sink"
# the letters of what had not failed
stopped_letters(){ letter "$1" | grep -c "the stream let go of it before it was"; }
begin stopsink 6
slow_sink stopsink
halt
send sk.slow 2 13
slow_system 1
runtime stopsink 6
sleep 7
halt
sent=$(taken)
runtime stopsink 6
[ "$(stopped_letters slow)" -gt 0 ] && ok "what is past the limit is a dead letter at the stop: $(stopped_letters slow)" || ko "no letter at the stop"
sleep 8
[ $(($(taken) + $(letters slow))) -eq 12 ] && ok "12 messages: $(taken) sent, $(letters slow) letters" || ko "12 messages: $(taken) sent ($sent before the stop), $(letters slow) letters"
stop

echo "== a stop with a long hand: a flow"
# a run that takes a while, with no call (a text of 512 KiB put in capitals
# 8000 times): the flow takes a round at once
begin stopflow 6
printf 'source "vx.heavy"\nt = "a"\nfor x in event.double:\n    t = t + t\nend\nfor x in event.items:\n    u = upper(t)\nend\nemit "vx.out.heavy", {id: id}\n' > "$S/stopflow/flows/heavy.vjs"
curl -s -m 5 -o /dev/null -X POST "$H/reload"
until_true 10 log "consuming vx.heavy"
halt
# heavy N: a run doubles its text N times
heavy(){ python3 -c 'import json,sys; print(json.dumps({"id": "{{Count}}", "double": [0] * int(sys.argv[1]), "items": [0] * 8000}))' "$1"; }
# 2 MiB of text: no machine does the 40 in the 7 s
nats -s $URL pub vx.heavy "$(heavy 21)" --count=40 > /dev/null 2>&1
nats -s $URL sub 'vx.out.heavy' --raw > "$S/heavy.out" 2>/dev/null & SYS=$!
runtime stopflow 6
sleep 7
halt
runtime stopflow 6
[ "$(stopped_letters heavy)" -gt 0 ] && ok "what is past the limit is a dead letter at the stop: $(stopped_letters heavy)" || ko "no letter at the stop"
sleep 8
run=$(sort -u "$S/heavy.out" | grep -c .)
[ $((run + $(letters heavy))) -eq 40 ] && ok "40 messages: $run run, $(letters heavy) letters" || ko "40 messages: $run run, $(letters heavy) letters"
stop

# ids UNIT: the ids of the payloads of its letters
ids(){ curl -s -m 5 "$H/dlq?limit=500" | python3 -c 'import json,re,sys
for l in json.load(sys.stdin)["dead_letters"]:
    if sys.argv[1] in l["unit"]: print(re.search(r"\"id\":\s*\"?(\d+)", l["payload"])[1])' "$1"; }
# all_told COUNT UNIT FILE: each of 1..COUNT is in FILE or has its letter
all_told(){ [ "$( (ids "$2"; grep -o '[0-9]\+' "$3") | sort -u | grep -c .)" -eq "$1" ]; }

# As it thaws, nats-server can give the messages again before it lets go of
# them, and then no letter comes and the row proves nothing: it is played again,
# three times at most. That each is sent or has its letter holds every time.
echo "== the bus frozen for longer than two thirds of the ack wait: a sink's hand"
for try in 1 2 3; do
  VEJAS_ACK_WAIT_SECS=3 begin "frozen$try" 8
  slow_sink "frozen$try"
  halt
  send sk.slow 2 13
  slow_system 1
  VEJAS_ACK_WAIT_SECS=3 runtime "frozen$try" 8
  sleep 3
  kill -STOP $NP
  sleep 9
  kill -CONT $NP
  until_true 25 all_told 12 slow "$S/taken" && ok "12 messages: $(taken) sent, $(letters slow) letters" || ko "12 messages: $(taken) sent, $(letters slow) letters"
  got=$(letters slow)
  stop
  [ "$got" -gt 0 ] && break
done
if [ "$got" -gt 0 ]; then ok "what the hand dropped and the stream let go of has its letter"; else echo "  · no letter in three tries: the bus gave them again each time"; fi

echo "== the same: a flow's round"
for try in 1 2 3; do
  VEJAS_ACK_WAIT_SECS=3 begin "frozenflow$try" 8
  printf 'source "vx.heavy"\nt = "a"\nfor x in event.double:\n    t = t + t\nend\nfor x in event.items:\n    u = upper(t)\nend\nemit "vx.out.heavy", {id: id}\n' > "$S/frozenflow$try/flows/heavy.vjs"
  curl -s -m 5 -o /dev/null -X POST "$H/reload"
  until_true 10 log "consuming vx.heavy"
  halt
  # the bus freezes in the middle of the runs, and stays frozen until the round
  # under way has waited for its answers in vain, however fast the machine is.
  # A round is ten runs, each of which goes over 4 GiB of text
  nats -s $URL pub vx.heavy "$(heavy 19)" --count=10 > /dev/null 2>&1
  nats -s $URL sub 'vx.out.heavy' --raw > "$S/heavy.out" 2>/dev/null & SYS=$!
  VEJAS_ACK_WAIT_SECS=3 runtime "frozenflow$try" 8
  until_true 10 log "consuming vx.heavy"
  sleep 1
  kill -STOP $NP
  until_true 90 log "flush before ack failed"
  sleep 10
  kill -CONT $NP
  until_true 30 all_told 10 heavy "$S/heavy.out" && ok "10 messages: each run or with its letter" || ko "10 messages: $(sort -u "$S/heavy.out" | grep -c .) run, $(letters heavy) letters"
  got=$(letters heavy)
  stop
  [ "$got" -gt 0 ] && break
done
if [ "$got" -gt 0 ]; then ok "letters: $got"; else echo "  · no letter in three tries: the bus gave them again each time"; fi

# A sink's file is renamed, or its subject edited, while it has a hand that the
# stream has let go of: what it did not send has its letter.
# changed DIR WHAT COMMAND...
changed(){
  local d="$1" what="$2"; shift 2
  begin "$d" 6
  slow_sink "$d"
  halt
  send sk.slow 2 13
  slow_system 1
  runtime "$d" 6
  sleep 7
  "$@" "$S/$d/connectors"
  curl -s -m 5 -o /dev/null -X POST "$H/reload"
  until_true 12 all_told 12 slow "$S/taken"
  # no more comes: none is both sent and a letter
  sleep 2
  [ $(($(taken) + $(letters slow))) -eq 12 ] && [ "$(letters slow)" -gt 0 ] && ok "$what: 12 messages, $(taken) sent, $(letters slow) letters" || ko "$what: 12 messages, $(taken) sent, $(letters slow) letters"
  stop
}
renames(){ mv "$1/slow.vjs" "$1/slow2.vjs"; }
edits_subject(){ sed -i 's/"sk.slow"/"sk.slow9"/' "$1/slow.vjs"; }
echo "== a sink's file renamed with a long hand"
changed renamed "renamed" renames
echo "== the same, its subject edited"
changed resubject "another subject" edits_subject

echo "== a burst takes a failed message before its next run, on a stream of 100 messages"
fails_one burst
bounded burst 100 || ko "no bound"
until_true 10 log "consuming vx.div"
div 7
until_true 5 log "cannot divide"
nats -s $URL pub vx.filler '{"id":"{{Count}}"}' --count=300 > /dev/null 2>&1
until_true 20 has_letter div
got=$(letter div)
case "$got" in "1 "*"the stream let go of it before its next run"*) ok "a dead letter" ;; *) ko "after a burst: $got" ;; esac
[ "$(ids div)" = 7 ] && ok "with its payload" || ko "payload: $(ids div)"
stop

echo "== a stop with a message that the stream still holds: it is said"
fails_one holds 60
div 1
until_true 5 log "cannot divide"
halt
log "the units did not finish messages" && log "(messages: 1)" && ok "said, with the count" || ko "nothing said of what is left"
stop

echo "== a stop with the bus away: what is left is said"
fails_one gone
div 1
until_true 5 log "cannot divide"
kill $NP; wait $NP 2>/dev/null; NP=""
halt
log "the units did not finish messages" && log "(messages: 1)" && ok "said, with the count" || ko "nothing said of what is left"
stop

[ $fail -eq 0 ] && echo "PASS" || { echo "FAIL"; grep -E 'waits|let go|held|error' "$S/rt.log" | head -20; }
exit $fail
