#!/bin/bash
# A flow holds its source while a system it calls is down (ADR-0040). A
# declared service holds by default: the message stays in hand, it is tried
# again `DELAY_MS` apart up to `ATTEMPTS` runs, then the flow is held and
# probes, its `HEALTH_URL` when it has one, until the system answers. No
# message behind it is called during the outage, none is a dead letter, and
# they all pass in order once the system is back. The hold is seen: the
# flow's state in /topology, `held`/`resumed`/`released` on vx.flow.events,
# a gauge in /metrics. Held longer than its `ack_wait`, the message is not
# delivered again. A person can release the held message, which is then a
# dead letter, or have the flow probe now; both take the write token. A
# status no later try changes is a dead letter at once, and a service that
# says `WHEN_DOWN = "dead-letter"` keeps today's path. A stop gives the held
# message back at once, and the next start runs it first. A flow that takes
# its messages in rounds settles what ran before the held one and gives back
# the rest, in the round after its first call too.
#   e2e/flow-holds.sh                            (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; RT2=""; NP=""; SUB=""; SYS=""
trap 'kill $RT $RT2 $NP $SUB $SYS 2>/dev/null; wait $RT $RT2 $NP $SUB $SYS 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

PORT=4306; URL=nats://127.0.0.1:$PORT; HP=8790; H="http://127.0.0.1:$HP"; SP=8791; HP2=8792
ports_free "$PORT" "$HP" "$SP" "$HP2" || exit 1
TOK="e2e-holds-$$"

# A system that is down (503) until the file up exists, answers 404 for an id
# with GONE in it, and has a health URL, and one that never answers 2xx. Down,
# an id with SLOW in it answers after 6 s, one with LATE after 3.2 s; b1, b2,
# b4, b5, f0, f1, f3 and f4 answer anyway.
# /dl/ is another system, up once dl.up exists. It writes down each path asked.
cat > "$S/system.py" <<'PY'
import http.server, json, os, sys, time
calls, up = sys.argv[2], sys.argv[2] + ".up"
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with open(calls, "a") as f:
            f.write(self.path + "\n")
        live = os.path.exists(up)
        if self.path == "/health":
            status = 200 if live else 503
        elif self.path == "/never":
            status = 503
        elif self.path.startswith("/dl/"):
            status = 200 if os.path.exists(calls + ".dl.up") else 503
        elif self.path.rsplit("/", 1)[-1] in ("b1", "b2", "b4", "b5", "f0", "f1", "f3", "f4"):
            status = 200
        else:
            if not live:
                time.sleep(6 if "SLOW" in self.path else 3.2 if "LATE" in self.path else 0)
            status = 404 if "GONE" in self.path else 200 if live else 503
        body = json.dumps({"ok": status == 200}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
PY
touch "$S/calls"
python3 "$S/system.py" $SP "$S/calls" & SYS=$!
calls(){ grep -cx "$1" "$S/calls"; }
down(){ rm -f "$S/calls.up"; }
up(){ touch "$S/calls.up"; }

mkdir -p "$R/flows" "$R/services"
# no WHEN_DOWN: the default holds
cat > "$R/services/pay.vjs" <<V
driver "http-rpc"
URL = "http://127.0.0.1:$SP/pay/{id}"
ATTEMPTS = 2
DELAY_MS = 300
PROBE_MAX_MS = 1000
V
cat > "$R/services/pay_health.vjs" <<V
driver "http-rpc"
BASE_URL = "http://127.0.0.1:$SP"
URL = "{BASE_URL}/pay/{id}"
HEALTH_URL = "{BASE_URL}/health"
WHEN_DOWN = "hold"
ATTEMPTS = 2
DELAY_MS = 300
PROBE_MAX_MS = 600
V
cat > "$R/services/pay_dl.vjs" <<V
driver "http-rpc"
URL = "http://127.0.0.1:$SP/pay/{id}"
WHEN_DOWN = "dead-letter"
ATTEMPTS = 2
DELAY_MS = 200
V
# its health never answers: only a person ends its hold
cat > "$R/services/pay_rel.vjs" <<V
driver "http-rpc"
URL = "http://127.0.0.1:$SP/pay/{id}"
HEALTH_URL = "http://127.0.0.1:$SP/never"
ATTEMPTS = 1
DELAY_MS = 200
PROBE_MAX_MS = 500
V
# calls that outlast the ack wait of 4 s while the system is down
cat > "$R/services/pay_slow.vjs" <<V
driver "http-rpc"
URL = "http://127.0.0.1:$SP/pay/{id}"
TIMEOUT_MS = 5000
ATTEMPTS = 2
DELAY_MS = 200
PROBE_MAX_MS = 500
V
cat > "$R/services/dl3.vjs" <<V
driver "http-rpc"
URL = "http://127.0.0.1:$SP/dl/{id}"
WHEN_DOWN = "dead-letter"
ATTEMPTS = 3
DELAY_MS = 200
V
# code for now: the flow takes its messages in rounds, until it is edited
cat > "$R/services/quote.vjs" <<'V'
status = 200
V
cat > "$R/flows/rel.vjs" <<'V'
# flow: rel
source "vx.fh.rel"
try:
    o = invoke pay_rel(id: event.id)
    emit "vx.fh.rel_paid", {id: event.id}
catch e:
    emit "vx.fh.rel_rejected", {id: event.id, status: e.status}
end
V
cat > "$R/flows/slow.vjs" <<'V'
# flow: slow
source "vx.fh.slow"
o = invoke pay_slow(id: event.id)
emit "vx.fh.paids", {id: event.id}
V
cat > "$R/flows/mix.vjs" <<'V'
# flow: mix
source "vx.fh.mix"
a = invoke pay(id: event.id)
try:
    b = invoke dl3(id: event.id)
    emit "vx.fh.mixed", {id: event.id}
catch e:
    emit "vx.fh.mix_rejected", {id: event.id, attempts: e.attempts}
end
V
cat > "$R/flows/batchy.vjs" <<'V'
# flow: batchy
source "vx.fh.batch"
o = invoke quote(id: event.id)
emit "vx.fh.batched", {id: event.id}
V
cat > "$R/flows/flipy.vjs" <<'V'
# flow: flipy
source "vx.fh.flip"
o = invoke quote(id: event.id)
emit "vx.fh.flipped", {id: event.id}
V
cat > "$R/flows/pay.vjs" <<'V'
# flow: pay
source "vx.fh.pay"
o = invoke pay(id: event.id)
emit "vx.fh.paid", {id: event.id}
V
cat > "$R/flows/payh.vjs" <<'V'
# flow: payh
source "vx.fh.payh"
o = invoke pay_health(id: event.id)
emit "vx.fh.paidh", {id: event.id}
V
cat > "$R/flows/payd.vjs" <<'V'
# flow: payd
source "vx.fh.payd"
o = invoke pay_dl(id: event.id)
emit "vx.fh.paidd", {id: event.id}
V

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $PORT > /dev/null 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
start(){
  NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:${2:-$HP} VEJAS_TOKEN="$TOK" VEJAS_ACK_WAIT_SECS=4 \
    VEJAS_DLQ_EVENT_SECS=0 "$BIN" > "$S/rt${2:-}.log" 2>&1 &
  [ -n "${2:-}" ] && RT2=$! || RT=$!
  until curl -sf -o /dev/null "http://127.0.0.1:${2:-$HP}/healthz"; do sleep 0.1; done
  for _ in $(seq 1 100); do [ "$(grep -c 'consuming vx.fh' "$S/rt${2:-}.log")" -ge "$1" ] && break; sleep 0.1; done
}
start 8
nats -s $URL sub 'vx.>' > "$S/bus" 2>/dev/null & SUB=$!
sleep 0.5

# The payloads sent to one subject, one per line.
msgs(){ python3 - "$S/bus" "$1" <<'PY'
import sys
subject, at = sys.argv[2], None
for line in open(sys.argv[1], errors="replace").read().split("\n"):
    if line.startswith("[#") and "Received on" in line:
        at = line.split('"')[1]
    elif at is not None and line.startswith("{"):
        if at == subject:
            print(line)
        at = None
PY
}
count(){ msgs "$1" | grep -c "$2"; }
until_sent(){ for _ in $(seq 1 150); do [ "$(count "$1" "$2")" -ge "${3:-1}" ] && return 0; sleep 0.1; done; return 1; }
ids(){ msgs "$1" | python3 -c 'import json,sys; print(" ".join(json.loads(l)["id"] for l in sys.stdin))'; }
letters(){ curl -s -m 5 "$H/dlq" | python3 -c 'import json,sys
print(" ".join(json.loads(d["payload"]).get("id", "?") for d in json.load(sys.stdin)["dead_letters"]))'; }
hold(){ curl -s -m 5 "$H/topology" | python3 -c 'import json,sys
f = next(f for f in json.load(sys.stdin)["flows"] if f["name"] == sys.argv[1])
h = f.get("hold") or {}
print(f["status"], h.get("service"), h.get("behind"), h.get("subject"), h.get("probes", 0) > 0 or h.get("tries", 0) > 1)' "$1"; }
held_until(){ for _ in $(seq 1 100); do hold "$1" | matches "^held" && return 0; sleep 0.1; done; return 1; }
event(){ msgs vx.flow.events | python3 -c 'import json,sys
n = 0
for l in sys.stdin:
    e = json.loads(l)
    n += e["transition"] == sys.argv[1] and e["unit"] == sys.argv[2]
print(n)' "$1" "$2"; }
gauge(){ curl -s "$H/metrics" | grep "^vejas_flow_held{unit=\"$1\"" | awk '{print $2}'; }
act(){ curl -s -m 5 -w ' %{http_code}' -X POST -H 'Content-Type: application/json' "$@"; }
# at_once SUBJECT ID...: the messages {"id": ID} in one write, which the
# server stores together, so that a flow takes several of them in a round.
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
# taken CONSUMER: the deliveries acked in a row from the first (the ack
# floor), and the messages delivered and not acked, given back ones included.
taken(){ nats -s $URL consumer info VEJAS "$1" -j 2>/dev/null | python3 -c 'import json,sys
d = json.load(sys.stdin)
print(d["ack_floor"]["consumer_seq"], d["num_ack_pending"])'; }
# free CONSUMER: the ids of the messages another reader gets at once, those
# the flow gave back; it gives them back too, in order. A message the flow
# keeps in hand is not among them. One given back can come twice: each once.
free(){ nats -s $URL consumer next VEJAS "$1" --count 2 --no-ack --nak --timeout 1s 2>/dev/null \
  | python3 -c 'import json,sys
ids = []
for line in sys.stdin:
    try:
        ids.append(json.loads(line)["id"])
    except (ValueError, KeyError, TypeError):
        pass
print(" ".join(dict.fromkeys(ids)))'; }

echo "── a system down: the flow holds its message, and the others wait"
down
for id in p1 p2 p3; do nats -s $URL pub vx.fh.pay "{\"id\":\"$id\"}" > /dev/null 2>&1; done
nats -s $URL pub vx.fh.payh '{"id":"h1"}' > /dev/null 2>&1
held_until flow:pay && held_until flow:payh
sleep 5   # longer than the ack wait of 4 s
STATE=$(hold flow:pay)
[ "$(echo "$STATE" | cut -d' ' -f1-4)" = "held pay 2 vx.fh.pay" ] \
  && ok "the flow says it holds: $STATE" || ko "state: $STATE"
[ "$(calls /pay/p2)" = 0 ] && [ "$(calls /pay/p3)" = 0 ] && [ -z "$(letters)" ] \
  && ok "no message behind it is called, none is a dead letter" \
  || ko "during the outage: p2 $(calls /pay/p2), p3 $(calls /pay/p3) calls, letters: $(letters)"
P1=$(calls /pay/p1)
[ "$P1" -ge 3 ] && ok "the held message is tried in hand, then probed: $P1 calls" || ko "p1: $P1 calls"
TID=$(curl -s "$H/topology" | python3 -c 'import json,sys
print(next(f for f in json.load(sys.stdin)["flows"] if f["name"] == "flow:pay")["hold"]["trace_id"])')
[ "$(calls /pay/h1)" = 2 ] && [ "$(calls /health)" -ge 2 ] \
  && ok "with a HEALTH_URL, the probes ask it and the message waits: $(calls /pay/h1) runs, $(calls /health) probes" \
  || ko "health: h1 $(calls /pay/h1), health $(calls /health)"
[ "$(event held flow:pay)" = 1 ] && [ "$(gauge flow:pay)" = 1 ] \
  && ok "announced on vx.flow.events and in /metrics" || ko "events $(event held flow:pay), gauge $(gauge flow:pay)"
MAP=$(nats -s $URL consumer info VEJAS flow_pay -j 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["config"].get("max_ack_pending"), d["num_redelivered"])')
[ "$MAP" = "1 0" ] && ok "one message at a time across instances, and the held one never delivered again" || ko "consumer: $MAP"

echo "── the system is back: in order, the held one first"
up
until_sent vx.fh.paid p3 && until_sent vx.fh.paidh h1
sleep 0.3
[ "$(ids vx.fh.paid)" = "p1 p2 p3" ] && [ "$(calls /pay/p2)" = 1 ] && [ "$(calls /pay/p3)" = 1 ] \
  && ok "p1, p2, p3 passed in order, one call each behind the held one" || ko "after: $(ids vx.fh.paid); p2 $(calls /pay/p2), p3 $(calls /pay/p3)"
[ "$(event resumed flow:pay)" = 1 ] && [ "$(event resumed flow:payh)" = 1 ] && [ "$(gauge flow:pay)" = 0 ] \
  && [ "$(hold flow:pay | cut -d' ' -f1-2)" = "running None" ] \
  && ok "resumed: announced, the gauge down, the state clear" || ko "resumed $(event resumed flow:pay), gauge $(gauge flow:pay), $(hold flow:pay)"
# why TRACE: what the hop of the run that passed says of the last try before it
why(){ curl -s "$H/traces/$1" | python3 -c 'import json,sys
print(next((h["attributes"].get("vejas.hold.last_error") for h in json.load(sys.stdin)["hops"] if h["unit"] == "flow:pay" and h["ok"]), None))' 2>/dev/null; }
for _ in $(seq 1 50); do why "$TID" | matches 503 && break; sleep 0.1; done
why "$TID" | matches "HTTP 503" && ok "the trace of the run that passed says why the last try before it did not" || ko "trace $TID: $(why "$TID")"

echo "── a person releases the held message, or has the flow probe now"
down
A=$(act -H "Authorization: Bearer $TOK" -d '{"flow":"flow:pay"}' "$H/hold/release")
echo "$A" | matches ' 409$' && ok "nothing held, nothing to release: 409" || ko "release with nothing held: $A"
nats -s $URL pub vx.fh.pay '{"id":"r1"}' > /dev/null 2>&1
held_until flow:pay
B=$(calls /pay/r1)
A=$(act -d '{"flow":"flow:pay"}' "$H/hold/probe")
echo "$A" | matches ' 401$' && ok "without the token: 401" || ko "probe without token: $A"
A=$(act -H "Authorization: Bearer $TOK" -d '{"flow":"flow:pay"}' "$H/hold/probe")
sleep 0.4
echo "$A" | matches ' 200$' && [ "$(calls /pay/r1)" -gt "$B" ] && ok "probe now: one more try at once" || ko "probe now: $A, calls $B then $(calls /pay/r1)"
A=$(act -H "Authorization: Bearer $TOK" -d '{"flow":"flow:pay"}' "$H/hold/release")
for _ in $(seq 1 50); do letters | matches r1 && break; sleep 0.1; done
echo "$A" | matches ' 200$' && letters | matches r1 && [ "$(event released flow:pay)" = 1 ] \
  && [ "$(hold flow:pay | cut -d' ' -f1)" = running ] \
  && ok "released: a dead letter now, announced, and the flow runs again" || ko "release: $A, letters $(letters), $(hold flow:pay)"
AUD=$(nats -s $URL stream info VEJAS_AUDIT -j 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["messages"])')
[ "$AUD" = 2 ] && ! grep -q "audit not written" "$S/rt.log" \
  && ok "the probe and the release are in the audit" || ko "audit: $AUD records"

echo "── what the hold does not take"
nats -s $URL pub vx.fh.pay '{"id":"GONE-1"}' > /dev/null 2>&1
for _ in $(seq 1 50); do letters | matches GONE-1 && break; sleep 0.1; done
[ "$(calls /pay/GONE-1)" = 1 ] && [ "$(hold flow:pay | cut -d' ' -f1)" = running ] \
  && ok "a 404 no later try changes: one call, a dead letter at once, no hold" || ko "404: $(calls /pay/GONE-1) calls, $(hold flow:pay), letters $(letters)"
nats -s $URL pub vx.fh.payd '{"id":"d1"}' > /dev/null 2>&1
for _ in $(seq 1 60); do letters | matches d1 && break; sleep 0.1; done
[ "$(calls /pay/d1)" = 2 ] && [ "$(event held flow:payd)" = 0 ] && letters | matches d1 \
  && ok "WHEN_DOWN = \"dead-letter\": today's path, two deliveries then a dead letter" \
  || ko "dead-letter service: $(calls /pay/d1) calls, held $(event held flow:payd), letters $(letters)"

echo "── a release does not call the held system again"
down
nats -s $URL pub vx.fh.rel '{"id":"rel1"}' > /dev/null 2>&1
held_until flow:rel
C=$(calls /pay/rel1)
up
sleep 1   # its health still says down: it stays held
# two people release it at once: one release is taken, the other answers 409
act -H "Authorization: Bearer $TOK" -d '{"flow":"flow:rel"}' "$H/hold/release" > "$S/rel.a" & RA=$!
act -H "Authorization: Bearer $TOK" -d '{"flow":"flow:rel"}' "$H/hold/release" > "$S/rel.b" & RB=$!
wait $RA $RB
A=$(for f in "$S/rel.a" "$S/rel.b"; do tail -c 4 "$f"; echo; done | sort | tr -d '\n')
until_sent vx.fh.rel_rejected rel1
sleep 0.3
R1=$(msgs vx.fh.rel_rejected | grep rel1)
[ "$A" = " 200 409" ] && [ "$(count vx.fh.rel_rejected rel1)" = 1 ] && [ "$(calls /pay/rel1)" = "$C" ] && [ "$(count vx.fh.rel_paid rel1)" = 0 ] \
  && echo "$R1" | matches '"status":503' \
  && ok "the system back, a release still sends the message to its catch, with no call: $R1" \
  || ko "release: $A, calls $C then $(calls /pay/rel1), paid $(count vx.fh.rel_paid rel1), rejected $R1"
[ "$A" = " 200 409" ] && ok "two releases at once: one taken, the other 409" || ko "two releases: $A"

echo "── a flow that took its messages in rounds holds one: the round before is settled, the rest go back"
cat > "$R/services/quote.vjs" <<V
driver "http-rpc"
URL = "http://127.0.0.1:$SP/pay/{id}"
ATTEMPTS = 1
DELAY_MS = 200
PROBE_MAX_MS = 500
V
sleep 1.5   # the flows read their services again at most once a second
down
# The five in one write. The server shares them out between the two rounds
# the flow has asked for, not the same way every run, and the flow may take
# b4 and b5 before it holds b3, or not: what follows holds either way. A
# message given back is still pending until it is delivered again.
at_once vx.fh.batch b1 b2 b3 b4 b5
held_until flow:batchy
sleep 0.5
read FLOOR PEND < <(taken flow_batchy)
FREE=$(free flow_batchy)
[ "$(ids vx.fh.batched)" = "b1 b2" ] && [ "$FLOOR" = 2 ] && [ "$(echo $FREE | wc -w)" = $((PEND - 1)) ] \
  && ! echo "$FREE" | matches 'b[123]' \
  && ok "held on b3: b1 and b2 are out and acked, and what the flow took behind it went back: ${FREE:-nothing taken}" \
  || ko "batch held: out $(ids vx.fh.batched), acked to delivery $FLOOR, $PEND pending, another reader gets ${FREE:-nothing}"
up
until_sent vx.fh.batched b5
[ "$(ids vx.fh.batched)" = "b1 b2 b3 b4 b5" ] && ok "back: b3, b4, b5 in order" || ko "batch after: $(ids vx.fh.batched)"

echo "── the round after a flow's first call was asked for in rounds: a hold there settles the run before it, and the rest go back"
down
# f0 alone, just after the flow asked for its next two rounds: the first
# round ends with f0, and its call turns the flow to one message at a time.
# The second round was asked for before, in rounds, and f1 to f4 go to it in
# one write: it runs f1 and holds on f2. However many of them it takes, what
# follows holds.
timeout 5 nats -s $URL sub '$JS.API.CONSUMER.MSG.NEXT.VEJAS.flow_flipy' --count 1 > /dev/null 2>&1
nats -s $URL pub vx.fh.flip '{"id":"f0"}' > /dev/null 2>&1
for _ in $(seq 1 100); do grep -q 'on "vx.fh.flipped"' "$S/bus" && break; sleep 0.02; done
at_once vx.fh.flip f1 f2 f3 f4
held_until flow:flipy
sleep 0.5
read FLOOR PEND < <(taken flow_flipy)
FREE=$(free flow_flipy)
[ "$(ids vx.fh.flipped)" = "f0 f1" ] && [ "$FLOOR" = 2 ] && [ "$(echo $FREE | wc -w)" = $((PEND - 1)) ] \
  && ! echo "$FREE" | matches 'f[012]' \
  && ok "held on f2: f0 and f1 are out and acked, and what the flow took behind it went back: ${FREE:-nothing taken}" \
  || ko "round after the first call held: out $(ids vx.fh.flipped), acked to delivery $FLOOR, $PEND pending, another reader gets ${FREE:-nothing}"
up
until_sent vx.fh.flipped f4
[ "$(ids vx.fh.flipped)" = "f0 f1 f2 f3 f4" ] && ok "back: f2, f3, f4 in order" || ko "after the first call: $(ids vx.fh.flipped)"

echo "── a rerun is no delivery: a service that says dead-letter keeps its attempts after a hold"
down
rm -f "$S/calls.dl.up"
nats -s $URL pub vx.fh.mix '{"id":"m1"}' > /dev/null 2>&1
held_until flow:mix
sleep 1.5
up
until_sent vx.fh.mix_rejected m1
A=$(msgs vx.fh.mix_rejected | grep m1)
[ "$(calls /dl/m1)" = 3 ] && echo "$A" | matches '"attempts":3' \
  && ok "held on pay, then dl3 down: its catch on the third delivery, three calls: $A" \
  || ko "mix: $(calls /dl/m1) calls to dl3, $A"

echo "── held through calls that outlast the ack wait, with another instance reading"
down
start 8 $HP2
# Its first call fails late in the ack wait of 4 s: the bus hears at once that
# the message is in hand, and gives it to nobody else.
nats -s $URL pub vx.fh.slow '{"id":"LATE-1"}' > /dev/null 2>&1
sleep 5.5
RED=$(nats -s $URL consumer info VEJAS flow_slow -j 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["num_ack_pending"], d["num_redelivered"])')
[ "$RED" = "1 0" ] && ok "a first call that fails late: the message is in hand, and never delivered again" || ko "late: $RED in hand and redelivered"
up
until_sent vx.fh.paids LATE-1
down
nats -s $URL pub vx.fh.slow '{"id":"SLOW-1"}' > /dev/null 2>&1
sleep 14   # two runs of 5 s in hand, then held, probes of 5 s
up
until_sent vx.fh.paids SLOW-1
sleep 0.5
RED=$(nats -s $URL consumer info VEJAS flow_slow -j 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["num_redelivered"])')
[ "$RED" = 0 ] && [ "$(count vx.fh.paids SLOW-1)" = 1 ] \
  && ok "kept in progress through every run: never delivered again, out once" \
  || ko "slow: $RED redelivered, $(count vx.fh.paids SLOW-1) out"
kill $RT2; wait $RT2 2>/dev/null; RT2=""

echo "── a stop gives the held message back at once, and the next start runs it first"
down
nats -s $URL pub vx.fh.pay '{"id":"s1"}' > /dev/null 2>&1
nats -s $URL pub vx.fh.pay '{"id":"s2"}' > /dev/null 2>&1
held_until flow:pay
STOPPED=$(event stopped flow:pay)
kill -TERM $RT; wait $RT 2>/dev/null; RT=""
# Well within its ack wait, the held message is there for the next reader at
# once (read here and not acked: it comes back after the ack wait).
NEXT=$(nats -s $URL consumer next VEJAS flow_pay --no-ack --timeout 1s 2>/dev/null | tr '\n' ' ')
sleep 0.3
echo "$NEXT" | matches '"id":"s1"' && [ "$(event stopped flow:pay)" = $((STOPPED + 1)) ] \
  && ok "stopped: the held message went back at once, and the hold says it stopped" || ko "after the stop: $NEXT, stopped events $(event stopped flow:pay)"
up
start 8
until_sent vx.fh.paid s2
[ "$(ids vx.fh.paid | tr ' ' '\n' | grep '^s' | tr '\n' ' ')" = "s1 s2 " ] \
  && ok "the next start ran s1, then s2" || ko "after the restart: $(ids vx.fh.paid)"

[ $fail = 0 ] && echo "A FLOW HOLDS ITS SOURCE WHILE A SYSTEM IS DOWN" || { echo "FLOW HOLDS REGRESSION — do not ship"; tail -30 "$S/rt.log"; exit 1; }
