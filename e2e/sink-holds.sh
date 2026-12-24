#!/bin/bash
# A sink holds while its system is down, as a flow does (ADR-0040, amendment
# of 2026-12-24). It holds by default: the message stays in hand, it is tried
# `ATTEMPTS` times, `DELAY_MS` apart, then the sink is held and probes until
# the system answers. The messages behind it wait on the bus, none is a dead
# letter, and they all go out in order, one request each. The hold is seen as
# a flow's is: the state in /topology, `held`/`resumed`/`released`/`stopped`
# on vx.flow.events, a gauge in /metrics; a person releases the message or
# has the sink probe now, through the same routes.
# A 401 speaks of the sink's credential, not of the message: the sink holds,
# and sends what it has once the secrets file has the new one.
# A system that answers an error may be well: the message after the one it
# refuses says so. When that one passes, the first is a dead letter, and it
# is never sent after one behind it; when they all fail, the sink holds.
# What a sink has in hand is no other instance's, however long the system
# takes, and a stop gives it back at once, first to last.
#   e2e/sink-holds.sh                            (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; RT2=""; RT3=""; NP=""; SUB=""; SYS=""; LATE=""
trap 'kill $RT $RT2 $RT3 $NP $SUB $SYS $LATE 2>/dev/null; wait $RT $RT2 $RT3 $NP $SUB $SYS $LATE 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

PORT=4345; URL=nats://127.0.0.1:$PORT; HP=8845; H="http://127.0.0.1:$HP"; HP2=8846; SP=8847; LP=8848; HP3=8849
ports_free "$PORT" "$HP" "$HP2" "$SP" "$LP" "$HP3" || exit 1
TOK="e2e-sinks-$$"

# The systems the sinks deliver to, one a path: /pay, /fault... What a system
# answers is in the file `<name>` of the folder given, one word: up (200),
# a status, a status and the seconds of its Retry-After (`429/3`), or
# `slow/<seconds>` (200 after that long), `key/<token>` (200 to that bearer
# token, 401 to another). An id with BAD in it is answered 500
# whatever the file says, one with GONE 404. It writes each request down,
# `<time> <name> <id> <status>`, as it comes, in the file `calls`; the id of
# a GET, which a HEALTH_URL is asked with, is GET.
cat > "$S/system.py" <<'PY'
import http.server, json, sys, time
where = sys.argv[2]
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.answer("GET")
    def do_POST(self):
        self.answer(json.loads(self.rfile.read(int(self.headers["Content-Length"])))["id"])
    def answer(self, id):
        name = self.path.strip("/")
        try:
            told = open(where + "/" + name).read().split("/")
        except FileNotFoundError:
            told = ["up"]
        status = 500 if "BAD" in id else 404 if "GONE" in id else 200 if told[0] in ("up", "slow") else int(told[0]) if told[0] != "key" else 200 if self.headers.get("Authorization") == "Bearer " + told[1] else 401
        with open(where + "/calls", "a") as f:
            f.write("%.3f %s %s %d\n" % (time.time(), name, id, status))
        if told[0] == "slow":
            time.sleep(float(told[1]))
        body = b'{"ok": true}' if status == 200 else b"not now"
        self.send_response(status)
        if status != 200 and len(told) > 1:
            self.send_header("Retry-After", told[1])
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass
class Server(http.server.ThreadingHTTPServer):
    request_queue_size = 128
    daemon_threads = True
    def handle_error(self, *args):
        pass  # a client gone before its answer
Server(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
PY
mkdir -p "$S/sys"; touch "$S/sys/calls"
python3 "$S/system.py" $SP "$S/sys" & SYS=$!
# told NAME WORD: what the system NAME answers from now on. The file is
# written whole under another name, then takes its place.
told(){ printf '%s' "$2" > "$S/sys/.$1"; mv "$S/sys/.$1" "$S/sys/$1"; }
# calls NAME: the ids of its requests, in order; took NAME: of those it answered 200
calls(){ awk -v n="$1" '$2 == n { print $3 }' "$S/sys/calls" | tr '\n' ' ' | sed 's/ $//'; }
took(){ awk -v n="$1" '$2 == n && $4 == 200 { print $3 }' "$S/sys/calls" | tr '\n' ' ' | sed 's/ $//'; }
ncalls(){ awk -v n="$1" -v id="$2" '$2 == n && $3 == id' "$S/sys/calls" | wc -l; }

mkdir -p "$R/connectors" "$R/flows"
# sink NAME [SETTING...]: an http-out of vx.sk.NAME to the system NAME
sink(){
  local name=$1; shift
  { echo 'driver "http-out"'
    echo "SUBJECT = \"sk.$name\""
    echo "URL = \"http://127.0.0.1:$SP/$name\""
    printf '%s\n' "$@"; } > "$R/connectors/$name.vjs"
}
# no WHEN_DOWN: the default holds
sink pay 'ATTEMPTS = 2' 'DELAY_MS = 300' 'PROBE_MAX_MS = 1000'
sink fault 'ATTEMPTS = 2' 'DELAY_MS = 300' 'PROBE_MAX_MS = 1000'
# the next probe of these two is ten minutes away
sink alone 'ATTEMPTS = 1' 'DELAY_MS = 600000' 'PROBE_MAX_MS = 600000'
sink person 'ATTEMPTS = 1' 'DELAY_MS = 600000' 'PROBE_MAX_MS = 600000'
sink polite 'ATTEMPTS = 2' 'DELAY_MS = 100' 'PROBE_MAX_MS = 5000'
sink loose 'WHEN_DOWN = "dead-letter"' 'DELAY_MS = 100'
sink doctor 'ATTEMPTS = 1' 'DELAY_MS = 200' 'PROBE_MAX_MS = 400' "HEALTH_URL = \"http://127.0.0.1:$SP/health\""
sink slow 'TIMEOUT_MS = 60000'
# its message has five deliveries, and a stop takes one: this sink runs in a
# runtime of its own, which nothing below stops
sink letters 'WHEN_DOWN = "dead-letter"' 'DELAY_MS = 300'
mkdir -p "$S/own/connectors"; mv "$R/connectors/letters.vjs" "$S/own/connectors/"
sink keyed 'ATTEMPTS = 2' 'DELAY_MS = 300' 'PROBE_MAX_MS = 1000' 'HEADERS = {"Authorization": f"Bearer {secret("keyed/token")}"}'
printf '{"keyed/token":"first-token"}' > "$S/secrets.json"
# a flow whose service takes the same kind of token, its HEALTH_URL too
mkdir -p "$R/flows" "$R/services"
cat > "$R/services/ask.vjs" <<V
driver "http-rpc"
METHOD = "POST"
URL = "http://127.0.0.1:$SP/asked"
HEALTH_URL = "http://127.0.0.1:$SP/asked"
HEADERS = {"Authorization": f"Bearer {secret("keyed/token")}"}
ATTEMPTS = 2
DELAY_MS = 300
PROBE_MAX_MS = 1000
V
printf 'source "vx.fk.ask"\no = invoke ask(body: {id: event.id})\n' > "$R/flows/ask.vjs"
# a system nothing listens for, until the script starts it
sink late 'ATTEMPTS = 2' 'DELAY_MS = 200' 'PROBE_MAX_MS = 1000'
sed -i "s/:$SP/:$LP/" "$R/connectors/late.vjs"
# a command that fails until the file cmd.up is there, and writes down what it took
cat > "$S/take.sh" <<'V'
#!/bin/bash
read -r body
[ -e "$1/cmd.up" ] || { echo "the ledger is closed" >&2; exit 3; }
echo "$body" >> "$1/taken"
V
chmod +x "$S/take.sh"; touch "$S/taken"
cat > "$R/connectors/cmd.vjs" <<V
driver "exec-sink"
SUBJECT = "sk.cmd"
CMD = "$S/take.sh $S"
ATTEMPTS = 2
DELAY_MS = 200
PROBE_MAX_MS = 1000
V

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $PORT > /dev/null 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
SINKS=11
start(){ # [port of another instance [its workspace]]
  NATS_URL=$URL VEJAS_ROOT="${2:-$R}" VEJAS_HTTP_ADDR=127.0.0.1:${1:-$HP} VEJAS_TOKEN="$TOK" VEJAS_ACK_WAIT_SECS=4 \
    VEJAS_DLQ_EVENT_SECS=0 VEJAS_SECRETS_FILE="$S/secrets.json" "$BIN" > "$S/rt${1:-}.log" 2>&1 &
  [ -n "${1:-}" ] && RT2=$! || RT=$!
  until curl -sf -o /dev/null "http://127.0.0.1:${1:-$HP}/healthz"; do sleep 0.1; done
  for _ in $(seq 1 100); do [ "$(grep -c 'consuming vx.sk' "$S/rt${1:-}.log")" -ge $SINKS ] && break; sleep 0.1; done
}
SINKS=1 start $HP3 "$S/own"; RT3=$RT2; RT2=""
start
nats -s $URL sub 'vx.flow.events' --raw > "$S/events" 2>/dev/null & SUB=$!
sleep 0.5

# at_once SUBJECT ID...: the messages {"id": ID} in one write, in order.
at_once(){ python3 - "$PORT" "$@" <<'PY'
import socket, sys
port, subject, ids = int(sys.argv[1]), sys.argv[2], sys.argv[3:]
s = socket.create_connection(("127.0.0.1", port), timeout=5)
f = s.makefile("rb")
f.readline()  # INFO
out = b'CONNECT {"verbose":false,"pedantic":false}\r\n'
for i in ids:
    data = b'{"id":"%s"}' % i.encode()
    out += b"PUB %s %d\r\n%s\r\n" % (subject.encode(), len(data), data)
s.sendall(out + b"PING\r\n")
while True:
    line = f.readline()
    if not line or line.startswith(b"PONG"):
        break
PY
}
# letters NAME: the ids of the sink's dead letters
letters(){ curl -s -m 5 "$H/dlq" | python3 -c 'import json,sys
print(" ".join(sorted(json.loads(d["payload"]).get("id", "?") for d in json.load(sys.stdin)["dead_letters"] if d["unit"] == "connector:" + sys.argv[1])))' "$1"; }
# state NAME [PORT]: the sink's status, then of its hold: the system, the
# messages behind, the subject, the error.
state(){ curl -s -m 5 "http://127.0.0.1:${2:-$HP}/topology" | python3 -c 'import json,sys
c = next(c for c in json.load(sys.stdin)["connectors"] if c["name"] == "connector:" + sys.argv[1])
h = c.get("hold") or {}
print("%s | %s | %s | %s | %s" % (c["status"], h.get("service"), h.get("behind"), h.get("subject"), h.get("last_error")))' "$1"; }
held_until(){ for _ in $(seq 1 100); do state "$@" | matches '^held' && return 0; sleep 0.1; done; return 1; }
# until_called NAME ID [SECONDS]
until_called(){ for _ in $(seq 1 $((${3:-15} * 10))); do [ "$(ncalls "$1" "$2")" -ge 1 ] && return 0; sleep 0.1; done; return 1; }
# until_letter NAME ID [SECONDS]
until_letter(){ for _ in $(seq 1 $((${3:-10} * 10))); do letters "$1" | matches -w "$2" && return 0; sleep 0.1; done; return 1; }
# event TRANSITION NAME: how many the sink announced
event(){ python3 - "$S/events" "$1" "connector:$2" <<'PY'
import json, sys
n = 0
for line in open(sys.argv[1]):
    if line.startswith("{"):
        e = json.loads(line)
        n += (e["transition"], e["unit"]) == (sys.argv[2], sys.argv[3])
print(n)
PY
}
flow(){ curl -s -m 5 "$H/topology" | python3 -c 'import json,sys
print(next(f["status"] for f in json.load(sys.stdin)["flows"] if f["name"].endswith("ask")))'; }
gauge(){ curl -s "$H/metrics" | grep "^vejas_flow_held{unit=\"connector:$1\"" | awk '{print $2}'; }
probes(){ curl -s "$H/metrics" | grep "^vejas_hold_probes_total{unit=\"connector:$1\"" | awk '{print $2}'; }
act(){ curl -s -m 5 -w ' %{http_code}' -X POST -H "Authorization: Bearer $TOK" -H 'Content-Type: application/json' "$@"; }
# consumer NAME: its messages redelivered, delivered and not acked, and waiting
consumer(){ nats -s $URL consumer info VEJAS "connector_$1" -j 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["num_redelivered"], d["num_ack_pending"], d["num_pending"])'; }

# This one ends last: five deliveries, 0.3, 5, 15 and 30 s apart.
at_once vx.sk.letters BAD-l l2

echo "── a system down: the sink holds its message, and the others wait"
told pay 503
at_once vx.sk.pay p1 p2 p3
held_until pay
sleep 5   # longer than the ack wait of 4 s
STATE=$(state pay)
[ "$STATE" = "held | pay | 2 | vx.sk.pay | HTTP 503: not now" ] && ok "the sink says it holds: $STATE" || ko "state: $STATE"
P=$(calls pay)
echo "$P" | matches -E '^p1( p1){2,}$' && [ -z "$(letters pay)" ] \
  && ok "it is tried in hand, then probed: $(ncalls pay p1) requests, none for those behind it, no dead letter" \
  || ko "during the outage: calls $P, letters: $(letters pay)"
[ "$(event held pay)" = 1 ] && [ "$(gauge pay)" = 1 ] \
  && ok "announced once on vx.flow.events, and in /metrics" || ko "events $(event held pay), gauge $(gauge pay)"
[ "$(consumer pay | cut -d' ' -f1)" = 0 ] && ok "kept in progress: nothing is delivered again" || ko "redelivered, not acked, waiting: $(consumer pay)"

echo "── the system is back: in order, one request each"
told pay up
until_called pay p3
sleep 0.3
[ "$(took pay)" = "p1 p2 p3" ] && [ "$(ncalls pay p2)" = 1 ] && [ "$(ncalls pay p3)" = 1 ] \
  && ok "p1, p2, p3 went out in order, p2 and p3 with one request each" || ko "after: $(calls pay)"
[ "$(event resumed pay)" = 1 ] && [ "$(gauge pay)" = 0 ] && [ "$(state pay)" = "running (sink) | None | None | None | None" ] \
  && ok "resumed: announced, the gauge down, the state clear" || ko "resumed $(event resumed pay), gauge $(gauge pay), $(state pay)"
grep '^\[connector:pay\] ' "$S/rt.log" | tr '\n' '~' | matches 'held while its system is down: HTTP 503: not now~.*its system answers again, resumed~' \
  && ok "the log says the one and the other" || ko "the log: $(grep '^\[connector:pay\] ' "$S/rt.log")"

echo "── a system with a health URL: the message is sent once that answers"
told doctor 503; told health 503
at_once vx.sk.doctor d1 d2
held_until doctor
told doctor up
sleep 1.5
A=$(ncalls health GET); B=$(probes doctor); C=$(ncalls health GET)
[ "$(ncalls doctor d1)" = 1 ] && [ "$A" -ge 2 ] && [ "$B" -ge $((A - 1)) ] && [ "$B" -le "$C" ] \
  && ok "$A probes ask it, $B in /metrics, and the message is not sent: $(state doctor)" || ko "calls $(calls doctor), health asked $A times, $B probes in /metrics"
told health up
until_called doctor d2
sleep 0.2
[ "$(calls doctor)" = "d1 d1 d2" ] && [ -z "$(letters doctor)" ] && ok "it answers: d1, d2 go out" || ko "doctor: calls $(calls doctor), letters $(letters doctor)"

echo "── nothing listens for the system: the same"
at_once vx.sk.late t1 t2
held_until late
state late | matches -F 'held | late | 1 | vx.sk.late | no connection: 127.0.0.1' && ok "$(state late)" || ko "state: $(state late)"
python3 "$S/system.py" $LP "$S/sys" & LATE=$!
until_called late t2
sleep 0.2
[ "$(calls late)" = "t1 t2" ] && [ -z "$(letters late)" ] && ok "it starts: t1, t2 in order, no dead letter" || ko "late: calls $(calls late), letters $(letters late)"

echo "── one message of ten is answered an error, for ever"
at_once vx.sk.fault f1 f2 f3 BAD-4 f5 f6 f7 f8 f9 f10
until_called fault f10
until_letter fault BAD-4
[ "$(calls fault)" = "f1 f2 f3 BAD-4 BAD-4 f5 f6 f7 f8 f9 f10" ] && [ "$(letters fault)" = BAD-4 ] && [ "$(event held fault)" = 0 ] \
  && ok "two tries, then f5 passes: it is a dead letter, and the nine others are delivered in order" \
  || ko "calls $(calls fault), letters $(letters fault), held $(event held fault)"
curl -s "$H/dlq" | matches -F 'HTTP 500: not now: the system takes the messages after it' \
  && ok "its letter says why" || ko "the letter: $(curl -s "$H/dlq" | grep -o '"error":"[^"]*"' | head -5)"
at_once vx.sk.fault GONE-1 f11
until_called fault f11
until_letter fault GONE-1
[ "$(ncalls fault GONE-1)" = 1 ] && [ "$(letters fault)" = "BAD-4 GONE-1" ] \
  && ok "a 404 no later try changes: one request, a dead letter at once" || ko "404: $(ncalls fault GONE-1) requests, letters $(letters fault)"
told fault 500
at_once vx.sk.fault g1 g2 g3
held_until fault
sleep 3
[ "$(letters fault)" = "BAD-4 GONE-1" ] && state fault | matches -F 'HTTP 500: not now; the ' \
  && ok "an error for each of them: held, and none is a dead letter: $(state fault)" || ko "500 for all: $(state fault), letters $(letters fault)"
told fault up
for _ in $(seq 1 60); do took fault | matches 'g3$' && break; sleep 0.1; done
sleep 0.3
[ "$(took fault)" = "f1 f2 f3 f5 f6 f7 f8 f9 f10 f11 g1 g2 g3" ] && [ "$(letters fault)" = "BAD-4 GONE-1" ] \
  && ok "back: g1, g2, g3 are taken once each, in order" || ko "after: taken $(took fault), letters $(letters fault)"

echo "── a credential changed where the system checks it: held, then sent with the new one"
told keyed key/second-token; told asked key/second-token
at_once vx.sk.keyed k1 k2 k3
at_once vx.fk.ask a1 a2 a3
held_until keyed
for _ in $(seq 1 100); do [ "$(flow)" = held ] && break; sleep 0.1; done
sleep 1.5
state keyed | matches -F 'HTTP 401: not now' && [ -z "$(letters keyed)" ] && [ -z "$(took keyed)" ] \
  && ok "held on the 401, no dead letter: $(state keyed)" || ko "keyed: $(state keyed), letters $(letters keyed)"
printf '{"keyed/token":"second-token"}' > "$S/.secrets"; mv "$S/.secrets" "$S/secrets.json"
for _ in $(seq 1 100); do took keyed | matches 'k3$' && break; sleep 0.1; done
[ "$(took keyed)" = "k1 k2 k3" ] && [ -z "$(letters keyed)" ] \
  && ok "the new secret: k1, k2, k3 are taken in order" || ko "keyed: calls $(calls keyed), letters $(letters keyed)"
# (of the requests taken, a GET is the health URL's)
asked(){ took asked | sed 's/GET//g' | xargs; }
for _ in $(seq 1 100); do asked | matches 'a3$' && break; sleep 0.1; done
[ "$(asked)" = "a1 a2 a3" ] && [ "$(flow)" = running ] && [ "$(curl -s "$H/dlq" | grep -c flow:ask)" = 0 ] \
  && ok "so does the flow, held on its service's 401: a1, a2, a3 in order" || ko "flow: $(flow), calls $(calls asked)"

echo "── alone, it waits for the message that will tell"
at_once vx.sk.alone BAD-1
held_until alone
sleep 1.5
[ -z "$(letters alone)" ] && [ "$(ncalls alone BAD-1)" = 1 ] && ok "held, with nothing behind it: $(state alone)" || ko "calls $(calls alone), letters: $(letters alone)"
at_once vx.sk.alone a2
until_called alone a2 6
until_letter alone BAD-1
[ "$(letters alone)" = BAD-1 ] && [ "$(calls alone)" = "BAD-1 BAD-1 a2" ] && [ "$(event resumed alone)" = 1 ] \
  && ok "a2 comes: the first is tried once more, a2 passes, and the first is a dead letter" || ko "alone: calls $(calls alone), letters $(letters alone)"

echo "── a person has the sink probe now, or release its message"
told person 503
at_once vx.sk.person r1 r2
held_until person
A=$(curl -s -m 5 -w ' %{http_code}' -X POST -H 'Content-Type: application/json' -d '{"unit":"connector:person"}' "$H/hold/probe")
echo "$A" | matches ' 401$' && ok "without the token: 401" || ko "probe without token: $A"
A=$(act -d '{"unit":"connector:person"}' "$H/hold/probe")
for _ in $(seq 1 20); do [ "$(ncalls person r1)" -ge 2 ] && break; sleep 0.1; done
echo "$A" | matches ' 200$' && [ "$(ncalls person r1)" = 2 ] && ok "probe now: one more request at once" || ko "probe now: $A, $(ncalls person r1) requests"
told person up
A=$(act -d '{"unit":"connector:person"}' "$H/hold/release")
until_called person r2
until_letter person r1
echo "$A" | matches ' 200$' && [ "$(letters person)" = r1 ] && [ "$(calls person)" = "r1 r1 r2" ] && [ "$(event released person)" = 1 ] \
  && ok "released: r1 is a dead letter, with no request more, and r2 goes out" || ko "release: $A, letters $(letters person), calls $(calls person)"
A=$(act -d '{"unit":"connector:person"}' "$H/hold/release")
echo "$A" | matches ' 409$' && ok "nothing held, nothing to release: 409" || ko "release with nothing held: $A"

echo "── a system that says when to come back"
told polite 429/3; told loose 429/3
at_once vx.sk.polite q1; at_once vx.sk.loose q1
until_called polite q1; until_called loose q1
told polite up; told loose up
for _ in $(seq 1 80); do [ "$(ncalls polite q1)$(ncalls loose q1)" = 22 ] && break; sleep 0.1; done
for S1 in polite loose; do
  GAP=$(awk -v s=$S1 '$2 == s { if (n++) printf "%.1f\n", $1 - last; last = $1 }' "$S/sys/calls" | head -1)
  [ "$(ncalls $S1 q1)" = 2 ] && awk -v g="$GAP" 'BEGIN { exit !(g >= 3) }' \
    && ok "Retry-After: 3, and the next request of $S1 comes $GAP s later" || ko "$S1: $(calls $S1), the next request ${GAP:-never} s later"
done

echo "── a command that fails, and a stop: in the hold, and with a request under way"
at_once vx.sk.cmd c1 c2 c3
held_until cmd
state cmd | matches 'the ledger is closed' && [ ! -s "$S/taken" ] && ok "held: $(state cmd)" || ko "cmd: $(state cmd), taken $(cat "$S/taken")"
told slow slow/30
at_once vx.sk.slow w1
until_called slow w1
T=$(date +%s%N)
kill -TERM $RT; wait $RT 2>/dev/null; RT=""
T=$(( ($(date +%s%N) - T) / 1000000 ))
# Well within their ack wait, the messages are there for the next reader, in
# order (read here and not acked: they come back after the ack wait).
next(){ nats -s $URL consumer next VEJAS "connector_$1" --count "$2" --no-ack --timeout 1s 2>/dev/null | grep -o '"id":"[^"]*"' | cut -d'"' -f4 | tr '\n' ' '; }
C=$(next cmd 3); W=$(next slow 1)
[ $T -lt 3000 ] && ok "the stop took $T ms: it waits for no system" || ko "the stop took $T ms"
[ "$C" = "c1 c2 c3 " ] && [ "$W" = "w1 " ] && ok "what they had in hand went back at once, in order: $C$W" || ko "after the stop, the next reader gets: '$C' and '$W'"
sleep 0.3
[ "$(event stopped cmd)" = 1 ] && ok "and the hold says it stopped" || ko "stopped events: $(event stopped cmd)"
touch "$S/cmd.up"
told slow slow/0.15
sleep 4.5   # the ack wait of those read above
start
for _ in $(seq 1 100); do [ "$(wc -l < "$S/taken")" -ge 3 ] && break; sleep 0.1; done
[ "$(grep -o '"id":"[^"]*"' "$S/taken" | cut -d'"' -f4 | tr '\n' ' ')" = "c1 c2 c3 " ] \
  && ok "the next start delivered c1, c2, c3" || ko "after the restart: $(cat "$S/taken")"

echo "── an instance that stands still for longer than the ack wait: what it had in hand is another's"
at_once vx.sk.slow $(seq -f 'f%g' 1 80)
until_called slow f2
start $HP2
kill -STOP $RT
still(){ calls slow | tr ' ' '\n' | grep '^f'; }
for _ in $(seq 1 400); do [ "$(still | sort -u | wc -l)" -ge 80 ] && break; sleep 0.1; done
kill -CONT $RT
sleep 3
N=$(still | wc -l); U=$(still | sort -u | wc -l)
# the one under way as it stood still may be sent again
[ "$U" = 80 ] && [ "$N" -le 81 ] && [ -z "$(letters slow)" ] && ok "80 messages, $N requests, no dead letter" || ko "$N requests for $U of 80 messages, letters $(letters slow)"

echo "── two instances, and a burst that lasts longer than the ack wait: one request a message"
at_once vx.sk.slow $(seq -f 'b%g' 1 100)
burst(){ calls slow | tr ' ' '\n' | grep '^b'; }
for _ in $(seq 1 400); do [ "$(burst | wc -l)" -ge 100 ] && [ "$(consumer slow | cut -d' ' -f2-)" = "0 0" ] && break; sleep 0.1; done
sleep 1
N=$(burst | wc -l); U=$(burst | sort -u | wc -l)
[ "$N $U" = "100 100" ] && [ -z "$(letters slow)" ] && ok "100 messages, $N requests, no dead letter" || ko "burst: $N requests for $U of 100 messages, letters $(letters slow)"
kill $RT2; wait $RT2 2>/dev/null; RT2=""

echo "── WHEN_DOWN = \"dead-letter\": a message comes back later and later, and the others pass it"
until_letter letters BAD-l 60
GAPS=$(awk '$3 == "BAD-l" { if (n++) printf "%.1f ", $1 - last; last = $1 }' "$S/sys/calls")
[ "$(calls letters | cut -d' ' -f1-2)" = "BAD-l l2" ] && [ "$(letters letters)" = BAD-l ] && [ "$(event held letters)" = 0 ] \
  && echo "$GAPS" | awk '{ exit !(NF == 4 && $1 >= 0.3 && $2 >= 5 && $3 >= 15 && $4 >= 30) }' \
  && ok "l2 goes out right behind it; it is a dead letter at its fifth delivery, ${GAPS}s apart" \
  || ko "calls $(calls letters), ${GAPS}s apart, letters $(letters letters)"

[ $fail = 0 ] && echo "A SINK HOLDS WHILE ITS SYSTEM IS DOWN" || { echo "SINK HOLDS REGRESSION — do not ship"; tail -30 "$S/rt.log"; exit 1; }
