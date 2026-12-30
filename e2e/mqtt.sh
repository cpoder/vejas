#!/bin/bash
# mqtt-in and mqtt-out against a real mosquitto (ADR-0025):
#   - what was published while the runtime was stopped is on the bus once it
#     starts again, once each, with its topic in mqtt-topic, and a retained
#     message says mqtt-retained;
#   - a message larger than the bus takes is a dead letter, and the source
#     goes on;
#   - with TOPIC changed, what the broker's session still sends for the old one
#     is not published;
#   - two instances of a cluster with an mqtt-out each, at QoS 0, send 100
#     messages of 100, and neither takes the other's session.
#   e2e/mqtt.sh                     (needs nats-server, the nats CLI, docker)
#   BIN=path/to/vejas-runtime e2e/mqtt.sh
#   NATS_PORT BROKER_PORT HTTP_PORT HTTP_PORT_B: other ports than the usual ones
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NATS_PORT="${NATS_PORT:-26810}"; BROKER_PORT="${BROKER_PORT:-26820}"
HTTP_PORT="${HTTP_PORT:-26830}"; HTTP_PORT_B="${HTTP_PORT_B:-26831}"
ports_free "$NATS_PORT" "$BROKER_PORT" "$HTTP_PORT" "$HTTP_PORT_B" || exit 1
export MOSQ_NAME="${MOSQ_NAME:-mosq-$BROKER_PORT}"
URL="nats://127.0.0.1:$NATS_PORT"
S=$(mktemp -d); R=$(mktemp -d); C=$(mktemp -d)
NP=""; SUB=""; MSUB=""; RT=""; RTB=""
trap '{ kill $RT $RTB $SUB $MSUB $NP; wait; } 2>/dev/null; e2e/admission/brokers/mosquitto.sh stop "$BROKER_PORT"; rm -rf "$S" "$R" "$C"' EXIT

fail() {
  echo "FAIL: $*" >&2
  for log in "$S"/*.log; do echo "--- $log" >&2; tail -20 "$log" >&2; done
  exit 1
}
# until_ok SECONDS COMMAND...
until_ok() {
  local i
  for ((i = 0; i < $1 * 10; i++)); do "${@:2}" > /dev/null 2>&1 && return 0; sleep 0.1; done
  return 1
}
start() { # LOG WORKSPACE HTTP_PORT [VAR=VALUE...]
  env NATS_URL="$URL" VEJAS_ROOT="$2" VEJAS_HTTP_ADDR="127.0.0.1:$3" "${@:4}" "$BIN" > "$S/$1.log" 2>&1 &
}
stop() { kill "$1" 2>/dev/null; wait "$1" 2>/dev/null; }
pub() { docker exec -i "$MOSQ_NAME" mosquitto_pub -p "$BROKER_PORT" -q 1 "$@"; }
on_bus() { grep -c -x "{\"n\":$1}" "$S/bus"; }
source_of() { # TOPIC
  printf 'driver "mqtt-in"\nBROKER = "127.0.0.1:%s"\nTOPIC = "%s"\nSUBJECT = "vx.m.in"\nQOS = 1\nCLIENT_ID = "e2e-in"\n' \
    "$BROKER_PORT" "$1" > "$R/connectors/in.vjs"
}
subscribed() { grep -q "mqtt subscribed" "$S/$1.log"; }

e2e/admission/brokers/mosquitto.sh start "$BROKER_PORT" > /dev/null || fail "no broker"
nats-server -js -sd "$S/nats" -a 127.0.0.1 -p "$NATS_PORT" > "$S/nats-server.log" 2>&1 &
NP=$!
until_ok 10 nats -s "$URL" server check connection || fail "no nats-server"
nats -s "$URL" sub 'vx.m.in' > "$S/bus" 2>/dev/null &
SUB=$!
mkdir -p "$R/connectors" "$C/connectors"

# --- what the session kept
source_of 'sensors/#'
pub -r -t sensors/last -m '{"n":100}' || fail "publish"
start first "$R" "$HTTP_PORT"; RT=$!
until_ok 20 subscribed first || fail "not subscribed"
until_ok 10 grep -q '"n":100' "$S/bus" || fail "the retained message is not on the bus"
matches -x 'mqtt-retained: true' < "$S/bus" || fail "no mqtt-retained header"
matches -x 'mqtt-topic: sensors/last' < "$S/bus" || fail "no mqtt-topic header"
stop "$RT"
for n in 1 2 3; do pub -t sensors/a -m "{\"n\":$n}" || fail "publish $n"; done
start second "$R" "$HTTP_PORT"; RT=$!
pub -t sensors/a -m '{"n":4}' || fail "publish 4"
for n in 1 2 3 4; do until_ok 20 grep -q -x "{\"n\":$n}" "$S/bus" || fail "message $n is not on the bus"; done
until_ok 20 subscribed second || fail "not subscribed again"
sleep 1
for n in 1 2 3 4; do [ "$(on_bus $n)" = 1 ] || fail "message $n is on the bus $(on_bus $n) times"; done
echo "ok: what was published while the runtime was stopped is on the bus, once each"

# --- larger than the bus takes (1 MiB by default)
head -c 1500000 /dev/zero | tr '\0' x | pub -t sensors/big -s || fail "publish the large one"
pub -t sensors/a -m '{"n":5}' || fail "publish 5"
until_ok 20 grep -q -x '{"n":5}' "$S/bus" || fail "the source did not go on after the large message"
letters=$(curl -s -m 5 "http://127.0.0.1:$HTTP_PORT/dlq")
printf '%s' "$letters" | matches -F 'a message of 1500000 bytes is over' || fail "no dead letter for the large message: ${letters:0:600}"
printf '%s' "$letters" | matches -F 'sensors/big' || fail "the letter does not name the topic"
echo "ok: a message larger than the bus takes is a dead letter, and the source goes on"

# --- another TOPIC, same session
stop "$RT"
source_of 'valves/#'
start third "$R" "$HTTP_PORT"; RT=$!
until_ok 20 subscribed third || fail "not subscribed to valves"
pub -t sensors/a -m '{"n":6}' || fail "publish 6"
pub -t sensors/a -m '{"n":7}' || fail "publish 7"
pub -t valves/a -m '{"n":8}' || fail "publish 8"
until_ok 20 grep -q -x '{"n":8}' "$S/bus" || fail "the valve's message is not on the bus"
[ "$(on_bus 6)$(on_bus 7)" = 00 ] || fail "a message of the old TOPIC is on the bus"
[ "$(grep -c 'A new CLIENT_ID makes a new session' "$S/third.log")" = 1 ] || fail "not said once"
echo "ok: what the session sends for another TOPIC is not published, and that is said once"
stop "$RT"; RT=""

# --- two instances, each with its mqtt-out, at QoS 0
printf 'driver "mqtt-out"\nBROKER = "127.0.0.1:%s"\nTOPIC = "out"\nSUBJECT = "vx.m.out"\nQOS = 0\n' \
  "$BROKER_PORT" > "$C/connectors/out.vjs"
docker exec "$MOSQ_NAME" mosquitto_sub -p "$BROKER_PORT" -t out -q 0 -C 100 -W 30 > "$S/out" &
MSUB=$!
start a "$C" "$HTTP_PORT" VEJAS_CLUSTER=1 VEJAS_INSTANCE=a; RT=$!
start b "$C" "$HTTP_PORT_B" VEJAS_CLUSTER=1 VEJAS_INSTANCE=b; RTB=$!
for i in a b; do until_ok 20 grep -q "consuming vx.m.out" "$S/$i.log" || fail "instance $i does not consume"; done
nats -s "$URL" pub vx.m.out '{"n":{{Count}}}' --count 100 --sleep 30ms > /dev/null 2>&1 || fail "publish on the bus"
wait "$MSUB"; MSUB=""
got=$(sort -u "$S/out" | wc -l)
[ "$got" = 100 ] || fail "$got messages of 100 reached the broker's subscriber"
docker logs "$MOSQ_NAME" 2>&1 | matches -F 'already connected' && fail "one instance took the other's session"
echo "ok: two instances sent 100 messages of 100, each on its own session"
stop "$RT"; RT=""; stop "$RTB"; RTB=""

# --- a source whose file is renamed goes on with its session
W=$(mktemp -d); mkdir -p "$W/connectors"
printf 'driver "mqtt-in"\nBROKER = "127.0.0.1:%s"\nTOPIC = "moved"\nSUBJECT = "vx.m.in"\nQOS = 1\n' \
  "$BROKER_PORT" > "$W/connectors/before.vjs"
start before "$W" "$HTTP_PORT"; RT=$!
until_ok 20 subscribed before || fail "not subscribed"
matches -F 'a new session at the broker' < "$S/before.log" || fail "the new session is not said"
stop "$RT"; RT=""
mv "$W/connectors/before.vjs" "$W/connectors/after.vjs"
for n in 201 202 203; do pub -t moved -m "{\"n\":$n}" || fail "publish $n"; done
start after "$W" "$HTTP_PORT"; RT=$!
until_ok 20 subscribed after || fail "not subscribed after the rename"
for n in 201 202 203; do until_ok 20 grep -q -x "{\"n\":$n}" "$S/bus" || fail "message $n is not on the bus"; done
sleep 1
for n in 201 202 203; do [ "$(on_bus $n)" = 1 ] || fail "message $n is on the bus $(on_bus $n) times"; done
matches -F '[connector:after] goes on where connector:before stopped' < "$S/after.log" || fail "the rename is not said"
matches -F 'a new session at the broker' < "$S/after.log" && fail "the session is a new one"
rm -rf "$W"
echo "ok: what was published while the file was renamed is on the bus, once each"

