#!/bin/bash
# An emit the stream does not store. One the stream has no room for now is
# waited for: the run is done, its emit is sent again until it is stored, and
# its message is acked then, with no letter. An api flow answers 503. Then,
# with streams of their own for some subjects under the root: a refusal no
# later try changes is a dead letter at the first delivery (500 for an api
# flow), and a detect unit's alert that a full stream refuses waits too, its
# message acked once the alert is stored. Last, a detect unit whose acks never
# reach the server: the engine of a program with state takes each message in
# once, however often it comes back.
#   e2e/emit-stored.sh                       (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
trap 'kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

PORT=4296; URL=nats://127.0.0.1:$PORT; H="http://127.0.0.1:8767"
ports_free 4296 8767 4294 8766 4297 8768 || exit 1   # the servers of its three parts
mkdir -p "$R/flows"
printf '# flow: fan\nsource "vx.s6.in"\nemit f"vx.s6.out.{id}", {id: id}\n' > "$R/flows/fan.vjs"
printf '# flow: post\napi "POST /post"\nemit f"vx.s6.out.{id}", {id: id}\nrespond 200, {ok: true}\n' > "$R/flows/post.vjs"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $PORT > /dev/null 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
# VEJAS made before the runtime, which keeps a stream it finds: three messages
# at most, and a fourth is refused rather than an old one dropped.
nats -s $URL req '$JS.API.STREAM.CREATE.VEJAS' \
  '{"name":"VEJAS","subjects":["vx.>"],"retention":"limits","storage":"file","discard":"new","max_msgs":3}' \
  > "$S/create" 2>&1
grep -q '"type":"io.nats.jetstream.api.v1.stream_create_response"' "$S/create" && ! grep -q '"error"' "$S/create" \
  || { echo "stream create failed: $(cat "$S/create")"; exit 1; }
# The flow ran before: it reads what was published since, where a flow that is
# new on the bus reads what comes from its start on.
nats -s $URL consumer add VEJAS flow_fan --filter vx.s6.in --pull --deliver all --ack explicit --defaults > /dev/null \
  || { echo "no durable flow_fan"; exit 1; }
# Two events wait for the flow: its first batch takes both. a's emit is the
# third message; b's would be the fourth.
for id in ev-a ev-b; do nats -s $URL req vx.s6.in "{\"id\":\"$id\"}" > /dev/null 2>&1; done
count(){ nats -s $URL stream info VEJAS --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["messages"])'; }
[ "$(count)" = "2" ] || { echo "the two events are not stored: $(count)"; exit 1; }

NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:8767 VEJAS_ACK_WAIT_SECS=1 \
  "$BIN" > "$S/rt.log" 2>&1 & RT=$!
until curl -sf -o /dev/null "$H/healthz"; do sleep 0.1; done
letter(){ curl -s -m 5 "$H/dlq" | python3 -c '
import json, sys
for d in json.load(sys.stdin)["dead_letters"]:
    if sys.argv[1] in json.dumps(d.get("payload")):
        print(d.get("attempts"), d.get("last_error")); break' "$1"; }

# whether the unit $1, of the list $2 of /topology, holds on the bus
held(){ curl -s -m 5 "$H/topology" | python3 -c '
import json, sys
u = next(u for u in json.load(sys.stdin)[sys.argv[2]] if u["name"] == sys.argv[1])
h = u.get("hold") or {}
sys.exit(0 if h.get("service") == "the bus" and "maximum messages exceeded" in h.get("last_error", "") else 1)' "$1" "$2"; }
probe(){ curl -s -m 10 -o /dev/null -X POST -H 'Content-Type: application/json' -d "{\"flow\":\"$1\"}" "$H/hold/probe"; }
pending(){ nats -s $URL consumer info VEJAS "$1" --json 2>/dev/null | python3 -c '
import json, sys; c = json.load(sys.stdin); print(c["num_ack_pending"], c["num_pending"])'; }
subjects(){ nats -s $URL stream subjects VEJAS --json 2>/dev/null > "$S/subjects"; }

echo "── a batch of two runs: one emit stored, one that the stream has no room for"
wait_for 20 held flow:fan flows && ok "the flow holds on the bus, with the refusal" || ko "no hold: $(grep 'flow:fan' "$S/rt.log" | tail -3)"
sleep 6   # six ack waits: a run that failed would be a dead letter by now
subjects
grep -q '"vx.s6.out.ev-a"' "$S/subjects" && ! grep -q '"vx.s6.out.ev-b"' "$S/subjects" \
  && ok "a's emit is stored, b's waits" || ko "subjects: $(cat "$S/subjects")"
[ -z "$(letter ev-a)$(letter ev-b)" ] && ok "no dead letter" || ko "letters: $(letter ev-a)$(letter ev-b)"
P=$(pending flow_fan)
[ "$P" = "1 0" ] && ok "a is acked, b is kept" || ko "ack pending, pending: $P"

echo "── an api flow whose emit the stream refuses"
C=$(curl -s -m 10 -o "$S/answer" -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d '{"id":"ev-c"}' "$H/api/post")
[ "$C" = "503" ] && grep -q "maximum messages exceeded" "$S/answer" && ok "503: $(cat "$S/answer")" || ko "$C: $(cat "$S/answer")"

echo "── room is made"
nats -s $URL req '$JS.API.STREAM.UPDATE.VEJAS' \
  '{"name":"VEJAS","subjects":["vx.>"],"retention":"limits","storage":"file","discard":"new","max_msgs":100}' > "$S/update" 2>&1
! grep -q '"error"' "$S/update" || ko "stream update: $(cat "$S/update")"
probe flow:fan
stored(){ subjects; grep -q '"vx.s6.out.ev-b": *1' "$S/subjects" && [ "$(pending flow_fan)" = "0 0" ]; }
wait_for 20 stored && ok "b's emit is stored once, and b is acked" || ko "subjects: $(cat "$S/subjects"), pending: $(pending flow_fan)"
[ -z "$(letter ev-b)" ] && ok "with no letter" || ko "letter of b: $(letter ev-b)"
curl -s -m 5 "$H/events" > "$S/events"
python3 - "$S/events" <<'PY' && ok "/events shows b's hold, then its success" || ko "/events: $(head -c 600 "$S/events")"
import json, sys
rows = json.load(open(sys.argv[1]))
rows = rows.get("events", rows) if isinstance(rows, dict) else rows
b = [r for r in rows if r.get("flow", r.get("unit")) == "flow:fan" and "ev-b" in (r.get("preview") or "")]
assert any("held until the bus stores it" in (r.get("error") or "") for r in b), b
assert any(r.get("ok") for r in b), b
PY

# Part two, on a bus of its own.
kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; RT=""; NP=""
PORT=4294; URL=nats://127.0.0.1:$PORT; H="http://127.0.0.1:8766"; R2="$S/root2"
mkdir -p "$R2/flows" "$R2/detects"
PAD=$(python3 -c 'print("x" * 100)')
printf '# flow: wide\nsource "vx.s6.wide"\nemit "vx.small.out", {id: id, pad: "%s"}\n' "$PAD" > "$R2/flows/wide.vjs"
printf '# flow: wideapi\napi "POST /wide"\nemit "vx.s6.kept", {id: id}\nemit "vx.small.out", {id: id, pad: "%s"}\nrespond 200, {ok: true}\n' "$PAD" \
  > "$R2/flows/wideapi.vjs"
cat > "$R2/detects/big.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
    total: float

stream Orders = Order
    .from(Bus, topic: "vx.s6.orders")

stream Big = Order
    .where(total > 100.0)
    .emit(id: id, total: total)
    .to(Bus, topic: "vx.alerts.big")
VPL
nats-server -js -sd "$S/n2" -a 127.0.0.1 -p $PORT > /dev/null 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
# VEJAS holds what is left of the root: ALERTS takes one message and refuses
# the next, SMALL refuses any over 64 bytes
mk(){ nats -s $URL req "\$JS.API.STREAM.CREATE.$1" "$2" > "$S/create-$1" 2>&1
  grep -q '"error"' "$S/create-$1" && { echo "stream $1: $(cat "$S/create-$1")"; exit 1; }; }
mk VEJAS '{"name":"VEJAS","subjects":["vx.s6.>","vx.dlq.>","vx.flow.>","vx.proposals.>"],"retention":"limits","storage":"file"}'
mk ALERTS '{"name":"ALERTS","subjects":["vx.alerts.>"],"retention":"limits","storage":"file","discard":"new","max_msgs":1}'
mk SMALL '{"name":"SMALL","subjects":["vx.small.>"],"retention":"limits","storage":"file","max_msg_size":64}'
NATS_URL=$URL VEJAS_ROOT="$R2" VEJAS_HTTP_ADDR=127.0.0.1:8766 VEJAS_ACK_WAIT_SECS=1 \
  "$BIN" > "$S/rt2.log" 2>&1 & RT=$!
until curl -sf -o /dev/null "$H/healthz"; do sleep 0.1; done
for _ in $(seq 1 100); do [ "$(grep -c 'consuming' "$S/rt2.log")" -ge 2 ] && break; sleep 0.1; done
for id in o1 o2; do nats -s $URL pub vx.s6.orders "{\"id\":\"$id\",\"total\":150.0}" > /dev/null 2>&1; done
nats -s $URL pub vx.s6.wide '{"id":"w1"}' > /dev/null 2>&1
letters(){ curl -s -m 5 "$H/dlq" | python3 -c '
import json, sys
for d in json.load(sys.stdin)["dead_letters"]:
    print(d.get("seq"), d.get("unit"), d.get("original_subject"), d.get("attempts"), bool(d.get("emit")),
          json.dumps(d.get("payload")), d.get("last_error"))'; }
L=""; for _ in $(seq 1 150); do L=$(letters); echo "$L" | matches "flow:wide" && break; sleep 0.1; done

echo "── a detect unit's alert that a full stream of its own refuses"
wait_for 20 held detect:big detects && ok "the unit holds on the bus" || ko "no hold: $(grep 'detect:big' "$S/rt2.log" | tail -3)"
sleep 3   # three ack waits
! letters | matches " detect:big " && ok "no dead letter" || ko "letters: $(letters)"
nats -s $URL stream purge ALERTS -f > /dev/null 2>&1
probe detect:big
last(){ nats -s $URL stream get ALERTS "$(nats -s $URL stream info ALERTS --json 2>/dev/null \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["last_seq"])')" --json 2>/dev/null | python3 -c '
import json, sys, base64; print(base64.b64decode(json.load(sys.stdin).get("data", "")).decode())' 2>/dev/null; }
alerted(){ last | matches '"o2"'; }
wait_for 20 alerted && ok "o2's alert is stored once there is room: $(last)" || ko "stored: '$(last)'"
sleep 3   # three ack waits: a message left un-acked would be back by now
P=$(nats -s $URL consumer info VEJAS detect_big --json 2>/dev/null | python3 -c '
import json, sys; c = json.load(sys.stdin); print(c["num_ack_pending"], c["num_pending"], c["delivered"]["consumer_seq"])')
[ "$P" = "0 0 2" ] && ok "both orders settled, each delivered once" || ko "ack pending, pending, deliveries: $P"

echo "── an emit no later try could store"
W=$(echo "$L" | grep " flow:wide ")
echo "$W" | matches " vx.s6.wide 1 False " && echo "$W" | matches "exceeds maximum" \
  && ok "the flow's message is a dead letter at its first delivery: $(echo "$W" | cut -c1-120)" || ko "letter of wide: '$W'"
C=$(curl -s -m 10 -o "$S/wide" -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d '{"id":"a1"}' "$H/api/wide")
[ "$C" = "500" ] && grep -q "which no later try changes: 1 of this request's 2 events went out" "$S/wide" \
  && ok "an api flow answers 500: $(cat "$S/wide")" || ko "$C: $(cat "$S/wide")"

# Part three: the runtime may not ack its detect unit's messages, so the
# server delivers each again at every ack wait, as after a lost ack.
kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; RT=""; NP=""
PORT=4297; ADMIN=nats://admin:admin@127.0.0.1:$PORT; H="http://127.0.0.1:8768"; R3="$S/root3"
mkdir -p "$R3/detects"
cat > "$S/nats3.conf" <<EOF
port: $PORT
host: 127.0.0.1
jetstream: { store_dir: "$S/n3" }
accounts: {
  A: {
    jetstream: enabled
    users: [
      {user: rt, password: rt, permissions: { publish: { allow: [">"], deny: ["\$JS.ACK.VEJAS.*.>"] }, subscribe: { allow: [">"] } }},
      {user: admin, password: admin}
    ]
  }
}
EOF
# two failed logons where a brute force takes three, and one big order
cat > "$R3/detects/guard.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Auth:
    ip: str
    status: str
    total: float

stream Logons = Auth
    .from(Bus, topic: "vx.s6.auth")

stream Failed = Auth
    .where(status == "failure")

stream Brute = Failed
    .partition_by(ip)
    .window(5m)
    .aggregate(ip: last(ip), n: count())
    .where(n >= 3)
    .emit(rule: "brute_force", ip: ip, n: n)
    .to(Bus, topic: "vx.s6.brute")

stream Big = Auth
    .where(total > 100.0)
    .emit(ip: ip, total: total)
    .to(Bus, topic: "vx.s6.big")
VPL
nats-server -c "$S/nats3.conf" > /dev/null 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $ADMIN server check connection > /dev/null 2>&1 && break; sleep 0.1; done
NATS_URL=nats://rt:rt@127.0.0.1:$PORT VEJAS_ROOT="$R3" VEJAS_HTTP_ADDR=127.0.0.1:8768 VEJAS_ACK_WAIT_SECS=1 VEJAS_IDLE_CLOSE_SECS=0 \
  "$BIN" > "$S/rt3.log" 2>&1 & RT=$!
until curl -sf -o /dev/null "$H/healthz"; do sleep 0.1; done
for _ in $(seq 1 100); do grep -q 'consuming vx.s6.auth' "$S/rt3.log" && break; sleep 0.1; done
auth(){ nats -s $ADMIN pub vx.s6.auth "{\"event_type\":\"Auth\",\"@timestamp\":\"2026-09-21T18:$1Z\",\"ip\":\"$2\",\"status\":\"$3\",\"total\":$4}" > /dev/null 2>&1; }
auth 00:00 10.0.0.1 failure 1.0
auth 00:10 10.0.0.1 failure 1.0
auth 00:20 10.0.0.2 success 500.0
sleep 4   # four ack waits: each message is delivered again
# the consumer of the unit's holding of its lease, as /topology names it
GUARD=$(curl -s "$H/topology" | python3 -c 'import json,sys; print(next(d["consumer"] for d in json.load(sys.stdin)["detects"] if d["name"] == "detect:guard"))' 2>/dev/null)
D=$(nats -s $ADMIN consumer info VEJAS "$GUARD" --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["delivered"]["consumer_seq"])')
echo "── a detect unit whose messages come back"
[ "${D:-0}" -gt 6 ] && ok "the server delivered the three messages $D times, its acks denied" || ko "deliveries: '${D:-none}', the acks were not denied"
auth 06:00 10.0.0.9 success 1.0   # closes 10.0.0.1's window, in event time
sleep 2
nats -s $ADMIN stream subjects VEJAS --json 2>/dev/null > "$S/subjects3"
python3 - "$S/subjects3" <<'PY' && ok "the engine took each in once: one big order alert, no brute force" || ko "alerts: $(cat "$S/subjects3")"
import json, sys
subjects = json.load(open(sys.argv[1]))
assert subjects.get("vx.s6.big") == 1 and "vx.s6.brute" not in subjects, subjects
PY
# the control: three failures of one address raise one brute force, counted
# three, however often their messages come back
auth 10:00 10.0.0.5 failure 1.0
auth 10:10 10.0.0.5 failure 1.0
auth 10:20 10.0.0.5 failure 1.0
sleep 3
auth 16:00 10.0.0.9 success 1.0
B=""; for _ in $(seq 1 50); do
  B=$(nats -s $ADMIN req '$JS.API.STREAM.MSG.GET.VEJAS' '{"last_by_subj":"vx.s6.brute"}' 2>/dev/null)
  echo "$B" | matches '"message"' && break; sleep 0.1; done
sleep 1   # a second brute force, from a copy, would be stored by now
nats -s $ADMIN stream subjects VEJAS --json 2>/dev/null > "$S/subjects3"
python3 - "$S/subjects3" "$B" <<'PY' && ok "the control: one brute force, of three failures" || ko "brute force: $B, subjects: $(cat "$S/subjects3")"
import json, sys, base64
subjects = json.load(open(sys.argv[1]))
answer = [l for l in sys.argv[2].splitlines() if l.startswith("{")][-1]
alert = json.loads(base64.b64decode(json.loads(answer)["message"]["data"]))
assert subjects.get("vx.s6.brute") == 1 and alert["n"] == 3 and alert["ip"] == "10.0.0.5", (subjects, alert)
PY

[ $fail -eq 0 ] && echo "EMIT STORED HOLDS" || echo "EMIT STORED REGRESSION — do not ship"
exit $fail
