#!/bin/bash
# A unit that fails says so, and says when it works again: a flow, an api flow,
# a sink, a poll, a command, a rule and an MQTT source are each made to fail,
# then to work again. For each: the word of its health and its last error in
# /topology, the error in /events, and the gauge in /metrics.
#   e2e/unit-health.sh            (needs nats-server, the nats CLI, jq, docker)
#   BIN=path/to/vejas-runtime e2e/unit-health.sh
#   NATS_PORT HTTP_PORT SYSTEM_PORT BROKER_PORT: other ports than the usual ones
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NATS_PORT="${NATS_PORT:-28910}"; HTTP_PORT="${HTTP_PORT:-28920}"
SYSTEM_PORT="${SYSTEM_PORT:-28930}"; BROKER_PORT="${BROKER_PORT:-28940}"
ports_free "$NATS_PORT" "$HTTP_PORT" "$SYSTEM_PORT" "$BROKER_PORT" || exit 1
export MOSQ_NAME="mosq-health-$BROKER_PORT"
URL="nats://127.0.0.1:$NATS_PORT"; H="http://127.0.0.1:$HTTP_PORT"
S=$(mktemp -d); R=$(mktemp -d)
NP=""; RT=""; SYS=""
trap '{ kill $RT $SYS $NP; wait; } 2>/dev/null; e2e/admission/brokers/mosquitto.sh stop "$BROKER_PORT"; rm -rf "$S" "$R"' EXIT

fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

# what a unit has in /topology, one field
field() { curl -sf -m 2 "$H/topology" | jq -r --arg n "$1" '[.flows[], .connectors[], .detects[]] | .[] | select(.name == $n) | .'"$2"; }
# the value of a unit's gauge
gauge() { curl -sf -m 2 "$H/metrics" | grep -F "$1{unit=\"$2\"" | awk '{print $NF}'; }
# until_is SECONDS WANT COMMAND...
until_is() {
  local i
  for ((i = 0; i < $1 * 10; i++)); do [ "$("${@:3}" 2>/dev/null)" = "$2" ] && return 0; sleep 0.1; done
  return 1
}

# failing UNIT TEXT: its word, its last error, its gauge and its row
failing() {
  if until_is 15 failing field "$1" health && field "$1" last_error | matches -F "$2" &&
    [ "$(field "$1" 'failures > 0')" = true ] && [ "$(gauge vejas_unit_failing "$1")" = 1 ] &&
    curl -sf -m 2 "$H/events?flow=$1" | matches -F '"ok":false'; then
    ok "$1 fails and says so"
  else
    ko "$1 does not say that it fails: $(field "$1" health), $(field "$1" last_error)"
  fi
}
# works UNIT: as above, once it works again
works() {
  if until_is 20 ok field "$1" health && [ "$(field "$1" last_error)" = null ] && [ "$(field "$1" failures)" = 0 ] &&
    [ "$(field "$1" 'last_error_at != null')" = true ] && [ "$(gauge vejas_unit_failing "$1")" = 0 ]; then
    ok "$1 works again and says so"
  else
    ko "$1 does not say that it works again: $(field "$1" health), $(field "$1" last_error)"
  fi
}

# The system the sink and the poll call: a status in the file `status`.
echo 200 > "$S/status"
python3 -c '
import http.server, sys
class H(http.server.BaseHTTPRequestHandler):
    def answer(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self.send_response(int(open(sys.argv[2]).read()))
        self.send_header("Content-Length", "2"); self.end_headers(); self.wfile.write(b"{}")
    do_GET = answer
    do_POST = answer
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
' "$SYSTEM_PORT" "$S/status" & SYS=$!

mkdir -p "$R/flows" "$R/connectors" "$R/detects"
printf 'source "vx.h.in"\nemit "vx.h.done", event\n' > "$R/flows/copy.vjs"
printf 'source "vx.h.keep"\nremember "k" for "1h"\n' > "$R/flows/keeps.vjs"
printf 'api "POST /answer"\nrespond event.status, {}\n' > "$R/flows/answer.vjs"
printf 'driver "http-out"\nSUBJECT = "vx.h.out"\nURL = "http://127.0.0.1:%s/"\n' "$SYSTEM_PORT" > "$R/connectors/deliver.vjs"
printf 'driver "http-poll"\nURL = "http://127.0.0.1:%s/"\nSUBJECT = "vx.h.polled"\nINTERVAL_SECS = 1\n' "$SYSTEM_PORT" > "$R/connectors/poll.vjs"
# it says nothing: a turn that ends well ends the row all the same
printf 'driver "exec-source"\nCMD = "test ! -e %s/broken || { echo login refused >&2; exit 3; }"\nSUBJECT = "vx.h.command"\nINTERVAL_SECS = 1\n' "$S" > "$R/connectors/command.vjs"
printf 'driver "mqtt-in"\nBROKER = "127.0.0.1:%s"\nTOPIC = "h/#"\nSUBJECT = "vx.h.mqtt"\nQOS = 1\nCLIENT_ID = "e2e-health"\n' "$BROKER_PORT" > "$R/connectors/sensor.vjs"
cat > "$R/detects/orders.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str

stream Orders = Order
    .from(Bus, topic: "vx.h.order")
    .emit(id: id)
    .to(Bus, topic: "vx.h.seen")
VPL

e2e/admission/brokers/mosquitto.sh start "$BROKER_PORT" > /dev/null || { echo "no broker" >&2; exit 1; }
nats-server -js -sd "$S/nats" -a 127.0.0.1 -p "$NATS_PORT" > "$S/nats-server.log" 2>&1 & NP=$!
for _ in $(seq 1 100); do nats -s "$URL" server check connection > /dev/null 2>&1 && break; sleep 0.1; done
NATS_URL="$URL" VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_PORT" "$BIN" > "$S/rt.log" 2>&1 & RT=$!
# its memory's bucket takes no value of a mark's size: each mark is refused
nats -s "$URL" kv add "VEJAS_SEEN_flow_keeps_$(printf flow:keeps | sha256sum | cut -c1-8)" --max-value-size=1 > /dev/null || ko "no bucket for flow:keeps"
for unit in flow:copy flow:keeps detect:orders; do
  until_is 20 running field "$unit" status || ko "$unit does not run"
done
for _ in $(seq 1 100); do grep -q "mqtt subscribed" "$S/rt.log" && break; sleep 0.1; done

publish() { nats -s "$URL" pub "$1" "$2" > /dev/null 2>&1; }
api() { curl -s -m 5 -o /dev/null -X POST "$H/api/answer" -d "$1"; }

echo "== each fails"
publish vx.h.in 'not json'
api '{"status": "none"}'
publish vx.h.order 'not json'
echo 400 > "$S/status"
publish vx.h.out '{"n":1}'
touch "$S/broken"
e2e/admission/brokers/mosquitto.sh stop "$BROKER_PORT"
failing flow:copy "bad json"
failing flow:answer "respond"
failing detect:orders "bad payload"
failing connector:deliver "400"
failing connector:poll "400"
failing connector:command "login refused"
# closed by the broker, then "Connection refused" at each try
failing connector:sensor "onnection"

echo "== each works again"
echo 200 > "$S/status"
rm "$S/broken"
publish vx.h.in '{"n":2}'
api '{"status": 200}'
publish vx.h.order '{"id":"a"}'
publish vx.h.out '{"n":2}'
e2e/admission/brokers/mosquitto.sh start "$BROKER_PORT" > /dev/null || { echo "no broker" >&2; exit 1; }
for _ in $(seq 1 100); do [ "$(grep -c "mqtt subscribed" "$S/rt.log")" -ge 2 ] && break; sleep 0.1; done
# nothing is published to the sensor: subscribed again, it works
for unit in flow:copy flow:answer detect:orders connector:deliver connector:poll connector:command connector:sensor; do
  works "$unit"
done

echo "== a new version of a flow"
publish vx.h.keep '{"n":1}'
if until_is 15 failing field flow:keeps health && field flow:keeps last_error | matches -F "remember: "; then
  ok "flow:keeps says that its mark is not stored"
else
  ko "flow:keeps: $(field flow:keeps health), $(field flow:keeps last_error)"
fi
printf 'source "vx.h.keep"\nemit "vx.h.kept", event\n' > "$R/flows/keeps.vjs"
curl -sf -m 5 -X POST "$H/reload" > /dev/null || ko "the reload"
if until_is 20 ok field flow:keeps health && [ "$(field flow:keeps last_error)" = null ]; then
  ok "flow:keeps started again is ok, with no last error"
else
  ko "flow:keeps started again: $(field flow:keeps health), $(field flow:keeps last_error)"
fi

[ "$(gauge vejas_unit_up connector:poll)" = 1 ] && ok "a unit that runs is up" || ko "vejas_unit_up"

[ "$fail" = 0 ] || { echo "--- runtime"; tail -40 "$S/rt.log"; }
exit $fail
