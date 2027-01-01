#!/bin/bash
# An emit carries a key, headers and a time (ADR-0042), end to end through
# NATS: a flow sets them, a second flow reads them in `envelope`, an exec sink
# gets in its child's environment those its manifest names, and the trace
# record shows them, an Authorization header masked. Then the emit id
# (ADR-0043): the runtime stops, its flow's consumer is reset so that the same
# messages run again, and the stream stores none of their emits twice; the
# copies it dropped are counted and marked in the record, on a hop the
# sampler dropped too. With
# VEJAS_EMIT_IDS=off the same restart doubles them, which shows it is the id
# that drops them. A run that takes another branch the second time, because
# a service answered otherwise, stores what it emits: the id holds a hash of
# the emit. Last, a flow whose emit sets a key for a sink that has no place
# for one does not start.
#   e2e/emit-options.sh                      (needs the nats CLI)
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

PORT=4291; URL=nats://127.0.0.1:$PORT; H="http://127.0.0.1:8763"; API=18803
ports_free "$PORT" 8763 "$API" || exit 1
mkdir -p "$R/flows" "$R/connectors"
cat > "$R/flows/route.vjs" <<'VJS'
# flow: route
source "vx.e2e.in"
emit "vx.e2e.out", {id: id}, {key: f"c-{customer}", headers: {eventType: "order.accepted", correlationId: envelope.headers["x-correlation-id"] ?? "none", Authorization: f"Bearer {token}"}, time: at}
VJS
cat > "$R/flows/echo.vjs" <<'VJS'
# flow: echo
source "vx.e2e.out"
emit "vx.e2e.seen", {id: id, subject: envelope.subject, key: envelope.key, time: envelope.time, emit_id: envelope.id, eventType: envelope.headers.eventType, correlationId: envelope.headers.correlationId}
VJS
cat > "$S/sink.sh" <<SH
cat > /dev/null
printf '%s|%s|%s|%s\n' "\${VEJAS_KEY-unset}" "\${VEJAS_TIME-unset}" "\${VEJAS_EMIT_ID-unset}" "\${VEJAS_HEADERS-unset}" >> "$S/sink.txt"
SH
printf '# connector: to_exec\ndriver "exec-sink"\nSUBJECT = "vx.e2e.out"\nCMD = "sh %s"\nOPTIONS = "key,headers,time,id"\n' "$S/sink.sh" > "$R/connectors/to_exec.vjs"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $PORT > /dev/null 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
start(){
  NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:8763 "$@" "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  until curl -sf -o /dev/null "$H/healthz"; do sleep 0.1; done
}
stop(){ kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""; }
stored(){  # how many messages the stream holds on a subject
  nats -s $URL stream subjects VEJAS --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin).get(sys.argv[1], 0))' "$1"
}
waitfor(){  # subject, count
  for _ in $(seq 1 100); do [ "$(stored "$1")" -ge "$2" ] 2>/dev/null && return 0; sleep 0.1; done; return 1
}
start env
until nats -s $URL consumer info VEJAS flow_route > /dev/null 2>&1 && nats -s $URL consumer info VEJAS flow_echo > /dev/null 2>&1; do sleep 0.1; done

echo "── a key, headers and a time travel with the message"
TID=4bf92f3577b34da6a3ce929d0e0e4736
nats -s $URL pub vx.e2e.in '{"id":"o-1","customer":7,"at":"2026-11-27T10:15:00.123Z","token":"s3cr3t-T0K3N"}' \
  -H "x-correlation-id:corr-42" -H "traceparent:00-$TID-00f067aa0ba902b7-01" > /dev/null 2>&1
# the second message's trace is not sampled (flag 00)
TID2=4bf92f3577b34da6a3ce929d0e0e4737
for i in 2 3 4 5; do
  TP=(); [ $i = 2 ] && TP=(-H "traceparent:00-$TID2-00f067aa0ba902b7-00")
  nats -s $URL pub vx.e2e.in "{\"id\":\"o-$i\",\"customer\":$i,\"at\":1795774500000,\"token\":\"t\"}" ${TP[@]+"${TP[@]}"} > /dev/null 2>&1
done
waitfor vx.e2e.seen 5 || ko "the echo flow did not run 5 times: $(stored vx.e2e.seen)"
python3 - "$URL" > "$S/seen.json" <<'PY'
import base64, json, subprocess, sys
url, seq, out = sys.argv[1], 1, []
while True:  # each message on vx.e2e.seen, in order
    raw = subprocess.run(["nats", "-s", url, "req", "$JS.API.STREAM.MSG.GET.VEJAS",
                          json.dumps({"seq": seq, "next_by_subj": "vx.e2e.seen"})], capture_output=True, text=True).stdout
    msg = json.loads(raw).get("message")
    if not msg:
        break
    out.append(json.loads(base64.b64decode(msg["data"])))
    seq = msg["seq"] + 1
print(json.dumps(out))
PY
python3 - "$S/seen.json" <<'PY' && ok "the second flow reads them in envelope: key, time in ms, headers, the emit id" || ko "seen: $(cat "$S/seen.json" | cut -c1-600)"
import json, re, sys
seen = {s["id"]: s for s in json.load(open(sys.argv[1]))}
one = seen["o-1"]
assert one["key"] == "c-7", one
assert one["time"] == 1795774500123, one
assert one["subject"] == "vx.e2e.out", one
assert one["eventType"] == "order.accepted", one
assert one["correlationId"] == "corr-42", one
assert re.fullmatch(r"VEJAS:\d+:0:flow:route:[0-9a-f]{16}", one["emit_id"]), one
assert seen["o-2"]["correlationId"] == "none" and seen["o-2"]["key"] == "c-2", seen["o-2"]
assert len({s["emit_id"] for s in seen.values()}) == 5, seen
PY
for _ in $(seq 1 50); do [ "$(wc -l < "$S/sink.txt" 2>/dev/null)" -ge 5 ] && break; sleep 0.1; done
grep -q '^c-7|1795774500123|VEJAS:[0-9]*:0:flow:route:[0-9a-f]\{16\}|{.*"eventType":"order.accepted"' "$S/sink.txt" \
  && ok "the exec sink's child gets VEJAS_KEY, VEJAS_TIME, VEJAS_EMIT_ID and VEJAS_HEADERS" \
  || ko "sink: $(head -2 "$S/sink.txt")"
for _ in $(seq 1 100); do
  curl -s "$H/traces/$TID" > "$S/trace.json"
  grep -q 'connector:to_exec' "$S/trace.json" && grep -q 'flow:echo' "$S/trace.json" && break; sleep 0.1
done
python3 - "$S/trace.json" <<'PY' && ok "the trace record shows each emit's id, key, headers and time, the Authorization masked" || ko "trace: $(cut -c1-900 "$S/trace.json")"
import json, re, sys
text = open(sys.argv[1]).read()
assert "s3cr3t-T0K3N" not in text, "the token is in the record"
hops = json.loads(text)["hops"]
route = next(h for h in hops if h["unit"] == "flow:route")
opt = route["emit_options"][0]
assert opt["key"] == "c-7" and opt["time"] == 1795774500123, opt
assert opt["headers"]["eventType"] == "order.accepted", opt
assert opt["headers"]["Authorization"] == "<masked>", opt
assert re.fullmatch(r"VEJAS:\d+:0:flow:route:[0-9a-f]{16}", opt["id"]), opt
echo = next(h for h in hops if h["unit"] == "flow:echo")
assert echo["envelope"]["key"] == "c-7" and echo["envelope"]["headers"]["Authorization"] == "<masked>", echo
sink = next(h for h in hops if h["unit"] == "connector:to_exec")
assert sink["envelope"]["id"] == opt["id"], sink
PY

# The consumer of a flow made anew, to read all that the stream holds: a flow
# whose consumer is only removed is new on the bus, and reads what comes next.
reset(){ # flow, subject
  nats -s $URL consumer rm VEJAS "flow_$1" -f > /dev/null 2>&1 \
    && nats -s $URL consumer add VEJAS "flow_$1" --filter "$2" --pull --deliver all --ack explicit --defaults > /dev/null 2>&1 \
    || ko "could not reset flow_$1"
}

echo "── a restart that runs the same messages again stores none twice"
[ "$(curl -s -o /dev/null -w '%{http_code}' "$H/traces/$TID2")" = 404 ] \
  && ok "a hop the sampler dropped, that went well, is not in the record" || ko "$TID2: $(curl -s "$H/traces/$TID2" | cut -c1-300)"
OUT=$(stored vx.e2e.out); SEEN=$(stored vx.e2e.seen)
stop
reset route vx.e2e.in
start env
ran_again(){  # the new consumer took the 5 messages and acked them all
  nats -s $URL consumer info VEJAS flow_route --json 2>/dev/null | python3 -c 'import json,sys
c = json.load(sys.stdin)
sys.exit(0 if c["delivered"]["consumer_seq"] >= 5 and c["num_pending"] == 0 and c["num_ack_pending"] == 0 else 1)'
}
for _ in $(seq 1 100); do ran_again && break; sleep 0.1; done
sleep 1
ran_again && [ "$(stored vx.e2e.out)" = "$OUT" ] && ok "the 5 messages ran again: vx.e2e.out still holds $OUT" || ko "vx.e2e.out: $(stored vx.e2e.out), was $OUT"
[ "$(stored vx.e2e.seen)" = "$SEEN" ] && ok "downstream sees nothing twice: vx.e2e.seen still holds $SEEN" || ko "vx.e2e.seen: $(stored vx.e2e.seen), was $SEEN"
[ "$(wc -l < "$S/sink.txt")" = "5" ] && ok "the sink was not called again" || ko "sink calls: $(wc -l < "$S/sink.txt")"
curl -s "$H/metrics" | matches '^vejas_emit_duplicates_total{flow="flow:route"} 5$' \
  && ok "the 5 copies the stream dropped are counted" || ko "metrics: $(curl -s "$H/metrics" | grep emit_duplicates)"
for _ in $(seq 1 50); do
  curl -s "$H/traces/$TID" > "$S/trace.json"
  [ "$(grep -o '"duplicate":true' "$S/trace.json" | wc -l)" -ge 1 ] && break; sleep 0.1
done
python3 - "$S/trace.json" <<'PY' && ok "and the record marks the emit the stream dropped, on the run that made it again" || ko "trace: $(cut -c1-900 "$S/trace.json")"
import json, sys
runs = [h for h in json.load(open(sys.argv[1]))["hops"] if h["unit"] == "flow:route"]
assert len(runs) == 2, [r.get("emit_options") for r in runs]
first, again = sorted(runs, key=lambda h: "duplicate" in h["emit_options"][0])
assert "duplicate" not in first["emit_options"][0], first["emit_options"]
assert again["emit_options"][0]["duplicate"] is True and again["emit_options"][0]["id"] == first["emit_options"][0]["id"], again["emit_options"]
PY
python3 - "$H" "$TID2" <<'PY' && ok "so does a hop the sampler dropped, when the stream dropped its emit" || ko "unsampled: $(curl -s "$H/traces/$TID2" | cut -c1-600)"
import json, sys, time, urllib.request
for _ in range(50):
    try:
        hops = json.load(urllib.request.urlopen(f"{sys.argv[1]}/traces/{sys.argv[2]}"))["hops"]
    except Exception:
        hops = []
    runs = [h for h in hops if h["unit"] == "flow:route"]
    if runs:
        assert len(runs) == 1 and runs[0]["emit_options"][0]["duplicate"] is True, runs
        sys.exit(0)
    time.sleep(0.1)
sys.exit(1)
PY

echo "── the same restart with VEJAS_EMIT_IDS=off stores them again"
stop
reset route vx.e2e.in
start env VEJAS_EMIT_IDS=off
waitfor vx.e2e.out $((OUT * 2)) && ok "without ids, vx.e2e.out doubles: $(stored vx.e2e.out)" || ko "vx.e2e.out: $(stored vx.e2e.out)"
stop

echo "── a run that takes another branch the second time stores what it emits"
python3 -c '
import http.server, sys, json, collections
calls = collections.Counter()
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        oid = self.path.rsplit("/", 1)[-1]; calls[oid] += 1
        body = json.dumps({"ok": False} if calls[oid] == 1 else {"ok": True, "price": 42}).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
' $API & APIP=$!
mkdir -p "$R/services"
printf 'driver "http-rpc"\nURL = "http://127.0.0.1:%s/price/{id}"\nTIMEOUT_MS = 2000\nWHEN_DOWN = "dead-letter"\n' $API > "$R/services/price.vjs"
cat > "$R/flows/quote.vjs" <<'VJS'
# flow: quote
source "vx.e2e.quote"
q = invoke price(id: id)
if q.body.ok:
    emit "vx.e2e.confirmed", {id: id, price: q.body.price}
    emit "vx.e2e.charge", {id: id, amount: q.body.price}
else:
    emit "vx.e2e.failed", {id: id}
end
VJS
start env
until nats -s $URL consumer info VEJAS flow_quote > /dev/null 2>&1; do sleep 0.1; done
nats -s $URL pub vx.e2e.quote '{"id":"q-1"}' > /dev/null 2>&1
waitfor vx.e2e.failed 1 || ko "the first run did not emit failed"
stop
reset quote vx.e2e.quote
start env
waitfor vx.e2e.charge 1
sleep 1
COUNTS="failed=$(stored vx.e2e.failed) confirmed=$(stored vx.e2e.confirmed) charge=$(stored vx.e2e.charge)"
[ "$COUNTS" = "failed=1 confirmed=1 charge=1" ] && ok "the second run's confirmation is stored beside the first's failure: $COUNTS" || ko "$COUNTS"
stop; kill $APIP 2>/dev/null; wait $APIP 2>/dev/null
rm -f "$R/flows/quote.vjs"

echo "── a key for a sink with no place for it: the flow does not start"
printf '# connector: chat\ndriver "slack-out"\nSUBJECT = "vx.e2e.chat"\n' > "$R/connectors/chat.vjs"
printf '# flow: bad\nsource "vx.e2e.in2"\nemit "vx.e2e.chat", {text: "x"}, {key: id}\n' > "$R/flows/bad.vjs"
"$BIN" vjs-check "$R/flows/bad.vjs" > "$S/check" 2>&1
grep -q 'line 3: this emit sets the key of vx.e2e.chat, which connector:chat (slack-out) reads and has no place for' "$S/check" \
  && ok "vjs-check says which line, which sink, which part" || ko "vjs-check: $(cat "$S/check")"
start env
refused(){  # the bad flow refused with its reason, the others running
  curl -s "$H/topology" > "$S/topo.json"
  python3 - "$S/topo.json" <<'PY'
import json, sys
flows = {f["name"]: f for f in json.load(open(sys.argv[1]))["flows"]}
bad = flows["flow:bad"]
assert bad["status"] != "running" and "has no place for" in (bad["last_error"] or ""), bad
assert flows["flow:route"]["status"] == "running", flows["flow:route"]
PY
}
for _ in $(seq 1 100); do refused 2> /dev/null && break; sleep 0.1; done
refused && ok "the runtime refuses it, and says why" || ko "topology: $(cut -c1-600 "$S/topo.json")"
grep -qF '[vejas] flow:bad: does not start: line 3: this emit sets the key of vx.e2e.chat' "$S/rt.log" \
  && ok "its log line says that the flow does not start" || ko "the log: $(grep flow:bad "$S/rt.log" | head -3)"
printf '# connector: chat\ndriver "slack-out"\nSUBJECT = "vx.e2e.chat"\nOPTIONS = "body"\n' > "$R/connectors/chat.vjs"
"$BIN" vjs-check "$R/flows/bad.vjs" > "$S/check" 2>&1 && ok "with OPTIONS = \"body\" the sink takes the body alone, knowingly" || ko "vjs-check: $(cat "$S/check")"

[ $fail = 0 ] && echo "emit options: all checks pass" || { echo "--- runtime log"; tail -30 "$S/rt.log"; }
exit $fail
