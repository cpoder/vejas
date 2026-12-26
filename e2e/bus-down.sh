#!/bin/bash
# An event the bus did not confirm is never answered as taken. With the bus down,
# an `api` flow that emits answered 200 and its event was lost; it now answers
# 503, as http-in does, and the caller sends it again (ADR-0002). A flow that
# emits nothing does not need the bus to answer. Nor does an outage cost the
# command of a source the lines it had printed: they are published, or counted.
#   e2e/bus-down.sh                          (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="$PWD/core/target/release/vejas-runtime"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; SUB=""
trap 'kill $RT $NP $SUB 2>/dev/null; wait $RT $NP $SUB 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

URL=nats://127.0.0.1:4291; H="http://127.0.0.1:8762"; IN=18795
ports_free 4291 8762 "$IN" || exit 1
mkdir -p "$R/flows" "$R/connectors"
printf '# flow: order\napi "POST /orders"\nemit "vx.orders.new", {id: id}\nrespond 201, {id: id}\n' > "$R/flows/order.vjs"
printf '# flow: price\napi "POST /price"\nrespond 200, {total: total * 2}\n' > "$R/flows/price.vjs"
printf '# connector: http_in\ndriver "http-in"\nPORT = %s\n' $IN > "$R/connectors/http_in.vjs"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p 4291 > /dev/null 2>&1 & NP=$!
sleep 0.5
NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:8762 \
  "$BIN" > "$S/rt.log" 2>&1 & RT=$!
for _ in $(seq 1 300); do curl -sf -o /dev/null "$H/healthz" && break; sleep 0.1; done
curl -sf -o /dev/null "$H/healthz" || { echo "the runtime never came up"; tail -20 "$S/rt.log"; exit 1; }
order(){ curl -s -m 15 -o "$S/answer" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
  -d "{\"id\":$1}" "$H/api/orders"; }
ingest(){ curl -s -m 15 -o "$S/answer" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
  -d '{"id":1}' "http://127.0.0.1:$IN/ingest/orders.raw"; }
for _ in $(seq 1 100); do [ "$(ingest)" = "202" ] && break; sleep 0.1; done
[ "$(ingest)" = "202" ] || { echo "http-in never took an event"; tail -20 "$S/rt.log"; exit 1; }
nats -s $URL sub vx.orders.new --raw > "$S/bus" 2>/dev/null & SUB=$!
sleep 0.5

echo "── the bus up: the order is answered once its event is on the bus"
C=$(order 1)
[ "$C" = "201" ] && ok "the flow answered $C" || ko "the flow answered $C: $(cat "$S/answer")"
for _ in $(seq 1 50); do grep -q '"id":1' "$S/bus" && break; sleep 0.1; done
grep -q '"id":1' "$S/bus" && ok "its event is on the bus" || ko "its event is not on the bus"

echo "── the bus down: no event is answered as taken"
kill $NP; wait $NP 2>/dev/null; NP=""
sleep 1
C=$(order 2)
[ "$C" = "503" ] && ok "the flow that emits answered $C" || ko "the flow that emits answered $C: $(cat "$S/answer")"
grep -q 'send the request again' "$S/answer" && ok "the answer says what to do" || ko "the answer: $(cat "$S/answer")"
C=$(curl -s -m 15 -o "$S/answer" -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d '{"total":21}' "$H/api/price")
[ "$C" = "200" ] && grep -q '"total":42' "$S/answer" && ok "a flow that emits nothing still answers ($C)" \
  || ko "the flow that emits nothing answered $C: $(cat "$S/answer")"
C=$(ingest)
[ "$C" = "503" ] && ok "http-in answered $C" || ko "http-in answered $C: $(cat "$S/answer")"
grep -q 'send it again' "$S/answer" && ok "its answer says what to do" || ko "its answer: $(cat "$S/answer")"

echo "── the bus back: the order sent again is taken"
nats-server -js -sd "$S/n" -a 127.0.0.1 -p 4291 > /dev/null 2>&1 & NP=$!
C=""
for _ in $(seq 1 100); do C=$(order 2); [ "$C" = "201" ] && break; sleep 0.2; done
[ "$C" = "201" ] && ok "the order sent again answered $C" || ko "the order sent again answered $C: $(cat "$S/answer")"

echo "── the bus down while the command of a source prints"
kill $RT $NP; wait $RT $NP 2>/dev/null; RT=""; NP=""
# the rows that are on the bus, each once
rows(){
  local last s
  last=$(nats -s $URL stream info VEJAS --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["last_seq"])' 2>/dev/null)
  for s in $(seq 1 ${last:-0}); do nats -s $URL req '$JS.API.STREAM.MSG.GET.VEJAS' "{\"seq\":$s}" --raw 2>/dev/null; echo; done |
    python3 -c 'import base64,json,sys
print(len({base64.b64decode(json.loads(l)["message"]["data"]) for l in sys.stdin if "\"vx.rows\"" in l}))'
}
# $1 names the run, $2 is VEJAS_CLUSTER: an exec-source whose command takes 100
# rows, prints 20, and prints the others once the bus is gone. The lease lasts
# 3 s; the bus is away 8 s, and then until the log holds a line that matches $3,
# for 30 s more at most.
outage(){
  local d="$S/$1"
  mkdir -p "$d/root/connectors"
  cat > "$d/take.sh" <<SH
[ -e $d/taken ] && exit 0
touch $d/taken
row() { echo "{\"n\":\$1}"; }
for n in \$(seq 1 20); do row \$n; done
until [ -e $d/gone ]; do sleep 0.1; done
for n in \$(seq 21 100); do row \$n; done
touch $d/printed
sleep 60
SH
  printf '# connector: take\ndriver "exec-source"\nCMD = "sh %s/take.sh"\nSUBJECT = "vx.rows"\nINTERVAL_SECS = 3600\n' "$d" > "$d/root/connectors/take.vjs"
  nats-server -js -sd "$d/n" -a 127.0.0.1 -p 4291 > /dev/null 2>&1 & NP=$!
  sleep 0.5
  env ${2:+VEJAS_CLUSTER=$2} NATS_URL=$URL VEJAS_ROOT="$d/root" VEJAS_HTTP_ADDR=127.0.0.1:8762 VEJAS_LEASE_TTL_SECS=3 \
    "$BIN" > "$d/rt.log" 2>&1 & RT=$!
  for _ in $(seq 1 200); do [ "$(rows)" = 20 ] && break; sleep 0.1; done
  kill $NP; wait $NP 2>/dev/null; NP=""
  touch "$d/gone"
  sleep 8
  for _ in $(seq 1 300); do grep -q "${3:-.}" "$d/rt.log" && break; sleep 0.1; done
  [ -e "$d/printed" ] || ko "$1: the command did not print its rows"
  nats-server -js -sd "$d/n" -a 127.0.0.1 -p 4291 > /dev/null 2>&1 & NP=$!
}
stop_outage(){ kill $RT $NP; wait $RT $NP 2>/dev/null; RT=""; NP=""; }

outage alone ""
N=0
for _ in $(seq 1 100); do N=$(rows); [ "$N" = 100 ] && break; sleep 0.3; done
[ "$N" = 100 ] && ok "alone, the source went on: 100 rows of 100 are on the bus" || ko "alone, $N rows of 100 are on the bus: $(tail -5 "$S/alone/rt.log")"
stop_outage

outage cluster 1 'lines that it had printed'
sleep 3
N=$(rows)
SAID=$(sed -n 's/.*the command was stopped, and \([0-9]*\) lines that it had printed.*/\1/p' "$S/cluster/rt.log")
# the record in hand has its own line, and may or may not have reached the bus
MORE=$((100 - N - ${SAID:-0}))
if [ -n "$SAID" ] && { [ $MORE = 0 ] || [ $MORE = 1 ]; } && grep -q 'a record may be lost' "$S/cluster/rt.log"; then
  ok "in a cluster the source stopped: $N rows are on the bus, the log counts $SAID and names the one in hand"
else
  ko "in a cluster $N rows of 100 are on the bus and the log counts '$SAID': $(grep -i 'lost\|lines' "$S/cluster/rt.log" | tail -5)"
fi
stop_outage

echo "── a stop while the bus does not answer"
# A command that prints on, and says how many rows went into its pipe.
forever(){
  local d="$S/$1"
  mkdir -p "$d/root/connectors"
  cat > "$d/print.sh" <<SH
n=0
while [ \$n -lt 1500 ]; do n=\$((n+1)); echo "{\"n\":\$n}"; echo \$n >> $d/wrote; sleep 0.02; done
sleep 60
SH
  printf '# connector: take\ndriver "exec-stream-source"\nCMD = "exec sh %s/print.sh"\nSUBJECT = "vx.rows"\n' "$d" > "$d/root/connectors/take.vjs"
  nats-server -js -sd "$d/n" -a 127.0.0.1 -p 4291 > /dev/null 2>&1 & NP=$!
  sleep 0.5
  NATS_URL=$URL VEJAS_ROOT="$d/root" VEJAS_HTTP_ADDR=127.0.0.1:8762 VEJAS_LEASE_TTL_SECS=3 "$BIN" > "$d/rt.log" 2>&1 & RT=$!
  for _ in $(seq 1 200); do [ "$(rows)" -ge 20 ] 2>/dev/null && break; sleep 0.1; done
}

forever stop
kill -STOP $NP
sleep 2
T0=$(date +%s%N)
kill -TERM $RT; wait $RT 2>/dev/null; RT=""
MS=$(( ($(date +%s%N) - T0) / 1000000 ))
kill -CONT $NP
[ $MS -le 7000 ] && ok "the runtime ended $MS ms after SIGTERM" || ko "the runtime ended $MS ms after SIGTERM"
sleep 1
N=$(rows); W=$(tail -n 1 "$S/stop/wrote")
SAID=$(sed -n 's/.*the command was stopped, and \([0-9]*\) lines that it had printed.*/\1/p' "$S/stop/rt.log")
# the record in hand, which the bus may have taken before it stopped answering
HAND=$((W - N - ${SAID:-0}))
at(){ grep -n -m1 "$1" "$S/stop/rt.log" | cut -d: -f1; }
A=$(at 'stopped while a record waited'); B=$(at 'lines that it had printed'); C=$(at 'a record may be lost\|it is a dead letter')
if [ -n "$SAID" ] && [ $HAND -ge -1 ] && [ $HAND -le 1 ]; then
  ok "of $W rows $N are on the bus and $SAID counted, the one in hand apart"
else
  ko "of $W rows $N are on the bus and the log counts '$SAID'"
fi
if [ -n "$A" ] && [ -n "$B" ] && [ -n "$C" ] && [ "$A" -lt "$B" ] && [ "$B" -lt "$C" ] && ! grep -q 'not ended' "$S/stop/rt.log"; then
  ok "the log names the record, then counts the lines, then says what became of the letter"
else
  ko "the log: $(grep -i 'lost\|lines\|waited\|not ended\|letter' "$S/stop/rt.log" | tail -6)"
fi
kill $NP; wait $NP 2>/dev/null; NP=""

echo "── the bus back without what it held"
forever wiped
kill $NP; wait $NP 2>/dev/null; NP=""
rm -rf "$S/wiped/n"
sleep 6
nats-server -js -sd "$S/wiped/n" -a 127.0.0.1 -p 4291 > /dev/null 2>&1 & NP=$!
N=0
for _ in $(seq 1 100); do N=$(rows); [ "${N:-0}" -ge 20 ] 2>/dev/null && break; sleep 0.3; done
[ "${N:-0}" -ge 20 ] 2>/dev/null && ok "the source stores again: $N rows" || ko "$N rows stored: $(tail -5 "$S/wiped/rt.log")"
grep -q 'came back without what it held' "$S/wiped/rt.log" && ok "the log says why it started again" || ko "the log: $(tail -5 "$S/wiped/rt.log")"
stop_outage

[ $fail -eq 0 ] && echo "BUS DOWN HOLDS" || echo "BUS DOWN REGRESSION — do not ship"
exit $fail
