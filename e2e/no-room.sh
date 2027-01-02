#!/bin/bash
# An emit the bus has no room for now is waited for (ADR-0015, ADR-0040): the
# run is done and its emit is sent again until the stream stores it. A flow
# that calls a system calls it once for each message, though the wait lasts
# several ack waits. A reload, the removal of the file and a stop of the
# runtime give the messages back, with no letter, and they run again. A stop
# makes a letter of a detect unit's alert that waits, and a replay publishes it.
#   e2e/no-room.sh                                          (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R="$S/root"
RT=""; NP=""; SYS=""
trap 'kill $RT $NP $SYS 2>/dev/null; wait $RT $NP $SYS 2>/dev/null; rm -rf "$S"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

PORT=4321; URL=nats://127.0.0.1:$PORT; HP=8793; H="http://127.0.0.1:$HP"; SP=8794
ports_free $PORT $HP $SP || exit 1

# a system that writes down each path asked of it
cat > "$S/system.py" <<'PY'
import http.server, sys
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with open(sys.argv[2], "a") as f:
            f.write(self.path + "\n")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")
    def log_message(self, *args):
        pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
PY
touch "$S/calls"
python3 "$S/system.py" $SP "$S/calls" & SYS=$!
calls(){ grep -cx "/count/$1" "$S/calls"; }

mkdir -p "$R/flows" "$R/services" "$R/detects"
printf 'driver "http-rpc"\nURL = "http://127.0.0.1:%s/count/{id}"\n' $SP > "$R/services/count.vjs"
printf '# flow: pay\nsource "vx.s.pay"\nr = invoke count(id: id)\nemit f"vx.out.pay.{id}", {id: id}\n' > "$R/flows/pay.vjs"
cat > "$R/detects/big.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
    total: float

stream Orders = Order
    .from(Bus, topic: "vx.s.orders")

stream Big = Order
    .where(total > 100.0)
    .emit(id: id, total: total)
    .to(Bus, topic: "vx.out.big")
VPL

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $PORT > /dev/null 2>&1 & NP=$!
wait_for 10 nats -s $URL server check connection || { echo "no nats-server"; exit 1; }
mk(){ nats -s $URL req "\$JS.API.STREAM.CREATE.$1" "$2" > "$S/create-$1" 2>&1
  ! grep -q '"error"' "$S/create-$1" || { echo "stream $1: $(cat "$S/create-$1")"; exit 1; }; }
# OUT takes the emits, and refuses what it has no room for; what fills it is on
# a subject of its own, which a purge frees
mk VEJAS '{"name":"VEJAS","subjects":["vx.s.>","vx.dlq.>","vx.flow.>","vx.proposals.>"],"retention":"limits","storage":"file"}'
mk OUT '{"name":"OUT","subjects":["vx.out.>","vx.fill.>"],"retention":"limits","storage":"file","discard":"new","max_bytes":100000}'
fill(){
  local size pad
  for size in 20000 4000 500 100 10 1; do
    pad=$(head -c $size /dev/zero | tr '\0' x)
    for _ in $(seq 1 60); do
      nats -s $URL req vx.fill.x "$pad" 2> /dev/null | matches '"error"' && break
    done
  done; }
room(){ nats -s $URL stream purge OUT --subject vx.fill.x -f > /dev/null 2>&1; }

start(){ NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$HP VEJAS_ACK_WAIT_SECS=1 \
    "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  wait_for 20 curl -sf -o /dev/null "$H/readyz" || { echo "the runtime is not ready"; tail -20 "$S/rt.log"; exit 1; }; }
stop(){ kill $RT; wait $RT 2>/dev/null; RT=""; }
post(){ curl -s -m 10 -X POST -H 'Content-Type: application/json' -d "$2" "$H$1"; }
order(){ nats -s $URL req vx.s.pay "{\"id\":\"$1\"}" > /dev/null 2>&1; }
# whether the unit $1, of the list $2 of /topology, holds on the bus
held(){ curl -s -m 5 "$H/topology" | python3 -c '
import json, sys
u = next(u for u in json.load(sys.stdin)[sys.argv[2]] if u["name"] == sys.argv[1])
sys.exit(0 if (u.get("hold") or {}).get("service") == "the bus" else 1)' "$1" "$2"; }
probe(){ post /hold/probe "{\"flow\":\"$1\"}" > /dev/null; }
# how often OUT holds the subject $1
stored(){ nats -s $URL stream subjects OUT --json 2>/dev/null | python3 -c '
import json, sys; print((json.load(sys.stdin) or {}).get(sys.argv[1], 0))' "$1"; }
is_stored(){ [ "$(stored "$1")" = 1 ]; }
letters(){ curl -s -m 5 "$H/dlq" | python3 -c '
import json, sys
for d in json.load(sys.stdin)["dead_letters"]:
    print(d.get("seq"), d.get("unit"), d.get("original_subject"), json.dumps(d.get("payload")))'; }

start
echo "── a flow that calls a system, over a wait of several ack waits"
fill
for id in a b c; do order $id; done
wait_for 20 held flow:pay flows && ok "the flow holds on the bus" || ko "no hold: $(tail -5 "$S/rt.log")"
sleep 5   # five ack waits
[ "$(calls a) $(calls b)" = "1 0" ] && ok "a's call was made once, and b has not run" || ko "calls: $(cat "$S/calls")"
room; probe flow:pay
wait_for 30 is_stored vx.out.pay.c
sleep 2
[ "$(calls a) $(calls b) $(calls c)" = "1 1 1" ] && ok "the system was called once for each" || ko "calls: $(cat "$S/calls")"
[ "$(stored vx.out.pay.a) $(stored vx.out.pay.b) $(stored vx.out.pay.c)" = "1 1 1" ] && ok "each emit is stored once" \
  || ko "stored: $(stored vx.out.pay.a) $(stored vx.out.pay.b) $(stored vx.out.pay.c)"
[ -z "$(letters)" ] && ok "with no letter" || ko "letters: $(letters)"

# $1: what ends the wait, $2: the id of the message that waits
over(){
  fill; order "$2"
  wait_for 20 held flow:pay flows || ko "no hold: $(tail -5 "$S/rt.log")"
}
then_stored(){ room; probe flow:pay; wait_for 30 is_stored "vx.out.pay.$1"
  sleep 2
  [ "$(stored "vx.out.pay.$1")" = 1 ] && [ "$(calls "$1")" = 2 ] && [ -z "$(letters)" ] \
    && ok "then its emit is stored once, after a second run, with no letter" \
    || ko "stored $(stored "vx.out.pay.$1"), calls $(calls "$1"), letters: $(letters)"; }

echo "── a reload during the wait"
over reload d
echo "# changed" >> "$R/flows/pay.vjs"
post /reload '{}' > /dev/null
for _ in $(seq 1 100); do [ "$(calls d)" = 2 ] && break; sleep 0.1; done
wait_for 20 held flow:pay flows && [ "$(calls d)" = 2 ] && ok "the unit that starts again runs it, and holds" \
  || ko "calls of d: $(calls d)"
then_stored d

echo "── the file removed during the wait, then put back"
over removal e
mv "$R/flows/pay.vjs" "$S/pay.vjs"
post /reload '{}' > /dev/null
sleep 3
[ -z "$(letters)" ] && [ "$(calls e)" = 1 ] && ok "no letter, no run" || ko "calls $(calls e), letters: $(letters)"
mv "$S/pay.vjs" "$R/flows/pay.vjs"
post /reload '{}' > /dev/null
wait_for 20 held flow:pay flows || ko "no hold once put back"
then_stored e

echo "── the runtime stopped during the wait"
over stop f
began=$(now_ms); stop
[ $(($(now_ms) - began)) -lt 20000 ] && ok "it stops" || ko "it took $(($(now_ms) - began)) ms"
start
wait_for 20 held flow:pay flows || ko "no hold after the start"
then_stored f

echo "── a stop while a detect unit's alert waits"
fill
nats -s $URL req vx.s.orders '{"id":"o1","total":150.0}' > /dev/null 2>&1
wait_for 20 held detect:big detects && ok "the unit holds on the bus" || ko "no hold: $(tail -5 "$S/rt.log")"
stop
start
L=$(letters)
echo "$L" | matches " detect:big vx.out.big " && ok "the alert is a dead letter: $(echo "$L" | cut -c1-120)" || ko "letters: '$L'"
room
SEQ=$(echo "$L" | awk '/ detect:big / {print $1}')
post /dlq/replay "{\"seq\":${SEQ:-0}}" | matches '"replayed":1' && wait_for 10 is_stored vx.out.big \
  && sleep 3 && is_stored vx.out.big && ok "its replay publishes it, once" || ko "stored: $(stored vx.out.big)"

[ $fail -eq 0 ] && echo "NO ROOM HOLDS" || echo "NO ROOM REGRESSION — do not ship"
exit $fail
