#!/bin/bash
# One reload runs at a time, and one supervisor reads a durable consumer at a
# time. The reloads asked while one runs wait for it, then run as one. A
# reload waits on no run: a unit whose file changed starts once the run it
# replaces has ended, and says `waiting` until then. The script counts the
# threads named after its flows: a unit's supervisor runs on a thread of its
# own, named after the unit.
#
#   R1 a burst    F new flows, then N reloads asked at once: each is answered
#                 with the F units, and F supervisors run, one a flow
#   R2 an edit    one flow edited, then N reloads at once: one supervisor runs
#                 it, and every message it takes after runs the new code
#   R3 a removal  every file removed, then one reload: no supervisor is left
#   R4 a long run flow a's run waits 35 s on a system; a and nine other flows
#                 edited, then one reload: it answers at once, the nine run
#                 their new code at once, and a says `waiting` until its run
#                 ends; its new code runs after, and none of its old code
#   R5 a rename   a flow file renamed onto the same durable consumer while its
#                 run waits on a system: the renamed unit waits for that run
#   R6 in a burst a flow edited and reloaded twice, then the runtime stopped
#                 and started, while 5 000 numbered messages arrive: each runs
#                 once, in order, and none waits for its ack wait
#   R7 two        of two runtimes that run one flow, one is stopped in a burst:
#                 the other takes what it gives back, and each runs once
#
# Throwaway nats(-js)+runtime on ports the system picks; teardown by PID.
#   e2e/reload-serial.sh             (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/reload-serial.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$NATSD" ] && [ -x "$NATS" ] || { echo "need nats-server and nats on PATH or in ~/.local/bin" >&2; exit 1; }
F="${F:-200}"; N="${N:-8}"

S=$(mktemp -d)
NP=""; RT=""; RT2=""; PUB=""; SUB=""; SLOW=""
cleanup() {
  [ -n "$PUB" ] && { kill "$PUB" 2>/dev/null; wait "$PUB" 2>/dev/null; }
  [ -n "$RT2" ] && { kill "$RT2" 2>/dev/null; wait "$RT2" 2>/dev/null; }
  [ -n "$SUB" ] && { kill "$SUB" 2>/dev/null; wait "$SUB" 2>/dev/null; }
  [ -n "$RT" ] && { kill "$RT" 2>/dev/null; wait "$RT" 2>/dev/null; }
  [ -n "$SLOW" ] && { kill "$SLOW" 2>/dev/null; wait "$SLOW" 2>/dev/null; }
  [ -n "$NP" ] && { kill "$NP" 2>/dev/null; wait "$NP" 2>/dev/null; }
  rm -rf "$S"
}
trap cleanup EXIT
FAILED=0
ok() { echo "  ok: $*"; }
ko() { echo "  FAIL: $*"; FAILED=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

"$NATSD" -js -sd "$S/nats" -a 127.0.0.1 -p -1 > "$S/nats.out" 2>&1 & NP=$!
for _ in $(seq 100); do
  NPORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats.out" | grep -o '[0-9]*$')
  [ -n "$NPORT" ] && break
  sleep 0.1
done
[ -n "${NPORT:-}" ] || { echo "nats-server never said its port"; exit 1; }
URL="nats://127.0.0.1:$NPORT"

FLOWS="$S/root/flows"
mkdir -p "$FLOWS"
PORT=$(free_port)
API="http://127.0.0.1:$PORT"
# start_runtime PORT: a runtime of this script's flows, its pid in $STARTED
start_runtime() {
  env NATS_URL="$URL" VEJAS_ROOT="$S/root" VEJAS_HTTP_ADDR="127.0.0.1:$1" \
    VEJAS_STREAM=TRELOAD VEJAS_SUBJECT_ROOT=vxr VEJAS_TRACES=off \
    "$BIN" >> "$S/rt.out" 2>> "$S/rt.log" &
  STARTED=$!
  for _ in $(seq 150); do
    curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:$1/healthz" && return 0
    sleep 0.1
  done
  ko "the runtime never came up: $(tail -3 "$S/rt.log")"; exit 1
}
start_runtime "$PORT"; RT=$STARTED

# supervisors [NAME]: the runtime's threads named after a flow of this script,
# or after flow NAME
supervisors() {
  local want="${1:-}" n=0 comm task
  for task in /proc/"$RT"/task/*; do
    comm=$(cat "$task/comm" 2>/dev/null) || continue
    if [ -n "$want" ]; then
      [ "$comm" = "flow:$want" ] && n=$((n + 1))
    elif [[ "$comm" =~ ^flow:r[0-9]+$ ]]; then
      n=$((n + 1))
    fi
  done
  echo "$n"
}
# burst: N reloads asked at once, from a barrier; each answer on a line of
# $S/answers, as "status body"
burst() {
  python3 -I - "$API" "$N" > "$S/answers" <<'PY'
import sys, threading, urllib.request
api, n = sys.argv[1], int(sys.argv[2])
gate = threading.Barrier(n)
answers = []
def ask():
    gate.wait()
    try:
        r = urllib.request.urlopen(urllib.request.Request(api + "/reload", method="POST"), timeout=120)
        answers.append(f"{r.status} {r.read().decode()}")
    except Exception as e:
        answers.append(f"error {e}")
threads = [threading.Thread(target=ask) for _ in range(n)]
[t.start() for t in threads]
[t.join() for t in threads]
print("\n".join(answers))
PY
}
# eventually SECONDS COMMAND...: true once the command is
eventually() {
  local deadline=$((SECONDS + $1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
is() { [ "$("${@:2}")" = "$1" ]; }

echo "== R1: $F new flows, then $N reloads at once"
for i in $(seq 1 "$F"); do
  printf 'source "vxr.in.%s"\nemit "vxr.out", {n: 1}\n' "$i" > "$FLOWS/r$i.vjs"
done
burst
ANSWERED=$(grep -c "^200 {\"started\":[0-9]*,\"stopped\":0,\"total\":$F}$" "$S/answers")
if [ "$ANSWERED" = "$N" ]; then
  ok "each of the $N reloads is answered, with the $F units"
else
  ko "$ANSWERED of $N reloads answered with the $F units: $(sort "$S/answers" | uniq -c | tr '\n' ' ')"
fi
sleep 2
COUNT=$(supervisors)
[ "$COUNT" = "$F" ] && ok "$F supervisors run, one a flow" || ko "$COUNT supervisors run for $F flows"
LISTED=$(curl -s "$API/topology" | python3 -I -c 'import json, sys; print(sum(1 for u in json.load(sys.stdin)["flows"] if u["name"].startswith("flow:r")))')
[ "$LISTED" = "$F" ] && ok "the topology lists the $F flows" || ko "the topology lists $LISTED flows"

echo "== R2: flow r1 edited, then $N reloads at once"
printf 'source "vxr.in.1"\nemit "vxr.out", {n: 2}\n' > "$FLOWS/r1.vjs"
burst
ANSWERED=$(grep -c "^200 " "$S/answers")
[ "$ANSWERED" = "$N" ] && ok "each of the $N reloads is answered" || ko "$ANSWERED of $N reloads answered: $(sort "$S/answers" | uniq -c | tr '\n' ' ')"
eventually 10 is 1 supervisors r1 && ok "one supervisor runs r1" || ko "$(supervisors r1) supervisors run r1"
COUNT=$(supervisors)
[ "$COUNT" = "$F" ] && ok "$F supervisors run in all" || ko "$COUNT supervisors run for $F flows"
# the run replaced may have left a pull asked ahead: it expires within a second
sleep 2
# its own process, which the cleanup stops by its PID
timeout 60 "$NATS" -s "$URL" sub vxr.out --raw > "$S/out" 2>/dev/null & SUB=$!
sleep 0.5
for i in $(seq 1 40); do "$NATS" -s "$URL" pub vxr.in.1 "{\"i\": $i}" > /dev/null 2>&1; done
outputs() { grep -c '"n"' "$S/out"; }
eventually 30 is 40 outputs || true
NEW=$(grep -c '"n": *2' "$S/out"); OLD=$(grep -c '"n": *1' "$S/out")
if [ "$NEW" = 40 ] && [ "$OLD" = 0 ]; then
  ok "the 40 messages ran the new code"
else
  ko "of 40 messages, $NEW ran the new code and $OLD the code before the edit"
fi
kill "$SUB" 2>/dev/null; wait "$SUB" 2>/dev/null; SUB=""

echo "== R3: every file removed, then one reload"
rm -f "$FLOWS"/r*.vjs
curl -sf --max-time 120 -o /dev/null -X POST "$API/reload" || ko "POST /reload failed"
eventually 15 is 0 supervisors && ok "no supervisor is left" || ko "$(supervisors) supervisors are left"

# A system that answers the first call for an id after the seconds it names,
# and the next ones at once; each call it gets is a line of $S/calls.
SPORT=$(free_port)
python3 -I - "$SPORT" "$S/calls" <<'PY' > /dev/null 2>&1 &
import http.server, sys, threading, time
seen, lock = set(), threading.Lock()
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        _, _, secs, oid = self.path.split("/", 3)
        with lock:
            first = oid not in seen
            seen.add(oid)
            with open(sys.argv[2], "a") as calls:
                calls.write(oid + "\n")
        if first:
            time.sleep(float(secs))
        body = b'{"ok":true}'
        self.send_response(200); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
PY
SLOW=$!
mkdir -p "$S/root/services"
printf 'driver "http-rpc"\nURL = "http://127.0.0.1:%s/d/{s}/{id}"\nTIMEOUT_MS = 120000\nATTEMPTS = 1\nWHEN_DOWN = "dead-letter"\n' \
  "$SPORT" > "$S/root/services/slow.vjs"
touch "$S/calls"
called() { grep -qx "$1" "$S/calls"; }
# topo NAME FIELD: a field of the flow NAME in /topology
topo() {
  curl -s --max-time 5 "$API/topology" | python3 -I -c '
import json, sys
name, field = sys.argv[1], sys.argv[2]
unit = next((u for u in json.load(sys.stdin)["flows"] if u["name"] == name), None)
value = unit
for key in field.split("."):
    value = value.get(key) if isinstance(value, dict) else None
print(value if isinstance(value, str) else json.dumps(value))' "flow:$1" "$2"
}
# runs_of WHO: the code (v) each output of WHO ran, "id:v" in the order the
# stream stored them
runs_of() {
  python3 -I -c '
import json, sys
for line in open(sys.argv[1]):
    try: e = json.loads(line)
    except ValueError: continue
    if e.get("who") == sys.argv[2]: print("%s:%s" % (e["id"], e["v"]))' "$S/slow.out" "$1" | tr '\n' ' '
}
# in_order WHO: every output of WHO's old code (v 1) was stored before any of
# its new code (v 2)
in_order() {
  python3 -I -c '
import json, sys
vs = []
for line in open(sys.argv[1]):
    try: e = json.loads(line)
    except ValueError: continue
    if e.get("who") == sys.argv[2]: vs.append(e["v"])
sys.exit(0 if vs == sorted(vs) else 1)' "$S/slow.out" "$1"
}
has() { [[ " $(runs_of "$1") " == *" $2 "* ]]; }
since_ms() { echo $(( ($(date +%s%N) - $1) / 1000000 )); }

echo "== R4: flow a's run waits 35 s on a system; a and b1..b9 edited, then one reload"
printf 'source "vxr.a"\no = invoke slow(s: s, id: id)\nemit "vxr.slow", {who: "a", v: 1, id: id}\n' > "$FLOWS/a.vjs"
for i in $(seq 1 9); do
  printf 'source "vxr.b.%s"\nemit "vxr.slow", {who: "b%s", v: 1, id: id}\n' "$i" "$i" > "$FLOWS/b$i.vjs"
done
curl -sf --max-time 120 -o /dev/null -X POST "$API/reload" || ko "POST /reload failed"
all_running() { for f in a b1 b2 b3 b4 b5 b6 b7 b8 b9; do [ "$(topo "$f" status)" = running ] || return 1; done; }
eventually 20 all_running || ko "the ten flows do not all run"
"$NATS" -s "$URL" sub vxr.slow --raw > "$S/slow.out" 2>/dev/null & SUB=$!
sleep 0.5
"$NATS" -s "$URL" pub vxr.a '{"s": 35, "id": "a1"}' > /dev/null 2>&1
eventually 10 called a1 || ko "flow a never called its system"
sed -i 's/v: 1/v: 2/' "$FLOWS/a.vjs" "$FLOWS"/b*.vjs
T0=$(date +%s%N)
# the reload asked aside: the other flows are looked at while it runs
( curl -s --max-time 120 -X POST "$API/reload" > "$S/answer"; since_ms "$T0" > "$S/took" ) & RELOAD=$!
nine_running() { for i in $(seq 1 9); do [ "$(topo "b$i" status)" = running ] || return 1; done; }
# the runs replaced, told to stop, have ended within a pull round: a flow
# that runs is one of the new ones
sleep 2
if eventually 8 nine_running && [ "$(since_ms "$T0")" -lt 10000 ]; then
  ok "the nine other flows run their new code within $(since_ms "$T0") ms of the reload"
else
  ko "the nine other flows say, $(since_ms "$T0") ms after the reload: $(for i in $(seq 1 9); do echo -n "b$i $(topo "b$i" status), "; done)"
fi
if [ "$(topo a status)" = waiting ] && [ "$(topo a waiting.reason)" = "the run it replaces has not ended" ]; then
  ok "flow a says it waits: the run it replaces has not ended"
else
  ko "flow a says $(topo a status), $(topo a waiting)"
fi
wait "$RELOAD"
TOOK=$(cat "$S/took"); ANSWER=$(cat "$S/answer")
if [ "$TOOK" -lt 3000 ] && [[ "$ANSWER" == *'"started":10,"stopped":10'* ]]; then
  ok "the reload answers at once, in $TOOK ms: $ANSWER"
else
  ko "the reload answers in $TOOK ms: $ANSWER"
fi
# a pull the runs replaced asked ahead expires within a second
sleep 2
for i in $(seq 1 9); do "$NATS" -s "$URL" pub "vxr.b.$i" "{\"id\": \"b$i-1\"}" > /dev/null 2>&1; done
"$NATS" -s "$URL" pub vxr.a '{"s": 0, "id": "a2"}' > /dev/null 2>&1
nine_new() { for i in $(seq 1 9); do has "b$i" "b$i-1:2" || return 1; done; }
if eventually 5 nine_new; then
  ok "each of them runs a message with its new code, while flow a waits"
else
  ko "the nine other flows' outputs: $(for i in $(seq 1 9); do echo -n "b$i[$(runs_of "b$i")] "; done)"
fi
[ -z "$(runs_of a)" ] && ok "flow a has run nothing more meanwhile" || ko "flow a's outputs while its run lasts: $(runs_of a)"
eventually 45 has a a1:1 || ko "flow a's run never ended: $(runs_of a)"
ENDED=$(since_ms "$T0")
eventually 10 has a a2:2 || ko "a2 never ran: $(runs_of a)"
[ "$ENDED" -ge 30000 ] && ok "flow a's run ended $ENDED ms after the reload" || ko "flow a's run ended $ENDED ms after the reload, before 30 s"
if in_order a && ! has a a2:1; then
  ok "its old code ran a1, its new code a2, after it: $(runs_of a)"
else
  ko "flow a's outputs, in the order stored: $(runs_of a)"
fi
[ "$(topo a status)" = running ] && [ "$(topo a waiting)" = null ] && ok "flow a runs" || ko "flow a says $(topo a status), $(topo a waiting)"
grep -q 'flow:a: waiting: the run it replaces has not ended' "$S/rt.log" && ok "the log says flow a waits" || ko "the log never says flow a waits"

echo "== R5: a flow file renamed onto the same durable consumer while its run waits 10 s"
printf 'source "vxr.n"\no = invoke slow(s: s, id: id)\nemit "vxr.slow", {who: "n", v: 1, id: id}\n' > "$FLOWS/n.a.vjs"
curl -sf --max-time 120 -o /dev/null -X POST "$API/reload" || ko "POST /reload failed"
eventually 20 is running topo n.a status || ko "flow n.a does not run"
"$NATS" -s "$URL" pub vxr.n '{"s": 10, "id": "n1"}' > /dev/null 2>&1
eventually 10 called n1 || ko "flow n.a never called its system"
mv "$FLOWS/n.a.vjs" "$FLOWS/n_a.vjs"
sed -i 's/v: 1/v: 2/' "$FLOWS/n_a.vjs"
ANSWER=$(curl -s --max-time 120 -X POST "$API/reload")
[[ "$ANSWER" == *'"started":1,"stopped":1'* ]] && ok "the reload stops n.a and starts n_a: $ANSWER" || ko "the reload answers $ANSWER"
eventually 3 is waiting topo n_a status && ok "flow n_a waits for the run of n.a" || ko "flow n_a says $(topo n_a status)"
"$NATS" -s "$URL" pub vxr.n '{"s": 0, "id": "n2"}' > /dev/null 2>&1
eventually 20 has n n1:1 || ko "the run of n.a never ended: $(runs_of n)"
eventually 10 has n n2:2 || ko "n2 never ran: $(runs_of n)"
if in_order n && ! has n n2:1; then
  ok "n.a ran n1, then n_a ran n2: $(runs_of n)"
else
  ko "the outputs of n.a and n_a, in the order stored: $(runs_of n)"
fi
kill "$SUB" 2>/dev/null; wait "$SUB" 2>/dev/null; SUB=""

# burst_of FIRST: 5 000 messages numbered from FIRST, one a millisecond or so,
# published behind the script's back ($PUB)
burst_of() {
  "$NATS" -s "$URL" pub vxr.k --count 5000 --sleep 1ms "{\"i\": {{Count}}, \"from\": $1}" > /dev/null 2>&1 & PUB=$!
}
# outputs_of FROM: how many outputs of the burst FROM came, and whether they
# are each message once ("once"), in the order published ("in order")
outputs_of() {
  python3 -I -c '
import json, sys
seen = []
for line in open(sys.argv[1]):
    try: e = json.loads(line)
    except ValueError: continue
    if e["from"] == int(sys.argv[2]): seen.append(e["i"])
each = list(range(1, 5001))
print(len(seen), "once" if sorted(seen) == each else "not-once", "in-order" if seen == each else "not-in-order")' "$S/k.out" "$1"
}
came() { [ "$(outputs_of "$1" | cut -d' ' -f1)" -ge 5000 ]; }

echo "== R6: a flow reloaded twice, then the runtime stopped and started, in a burst"
printf 'source "vxr.k"\nemit "vxr.kout", {i: i, from: from, v: 1}\n' > "$FLOWS/k.vjs"
curl -sf --max-time 120 -o /dev/null -X POST "$API/reload" || ko "POST /reload failed"
eventually 20 is running topo k status || ko "flow k does not run"
"$NATS" -s "$URL" sub vxr.kout --raw > "$S/k.out" 2>/dev/null & SUB=$!
sleep 0.5
burst_of 1
for v in 2 3; do
  sleep 1.2
  sed -i "s/v: [0-9]/v: $v/" "$FLOWS/k.vjs"
  curl -sf --max-time 120 -o /dev/null -X POST "$API/reload" || ko "POST /reload failed"
done
sleep 1.2
kill -TERM "$RT"; wait "$RT"
start_runtime "$PORT"; RT=$STARTED
wait "$PUB"; PUB=""
# under the 30 s of the ack wait
eventually 15 came 1 || ko "of 5000 messages, $(outputs_of 1) 15 s after the last one"
sleep 1
[ "$(outputs_of 1)" = "5000 once in-order" ] && ok "each of the 5000 messages ran once, in order" \
  || ko "the outputs of the 5000 messages: $(outputs_of 1)"

echo "== R7: of two runtimes on one flow, one stopped in a burst"
PORT2=$(free_port)
start_runtime "$PORT2"; RT2=$STARTED
sleep 1
burst_of 2
sleep 2
kill -TERM "$RT2"; wait "$RT2"; RT2=""
wait "$PUB"; PUB=""
eventually 10 came 2 || ko "of 5000 messages, $(outputs_of 2) 10 s after the last one"
sleep 1
[[ "$(outputs_of 2)" == "5000 once "* ]] && ok "each of the 5000 messages ran once, none after its ack wait" \
  || ko "the outputs of the 5000 messages: $(outputs_of 2)"
kill "$SUB" 2>/dev/null; wait "$SUB" 2>/dev/null; SUB=""

echo
if [ "$FAILED" = 0 ]; then
  echo "PASS: one reload runs at a time, and one supervisor reads a durable consumer at a time"
else
  echo "--- the runtime's log"; tail -20 "$S/rt.log"
  echo "FAIL"; exit 1
fi
