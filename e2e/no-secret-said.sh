#!/bin/bash
# What the runtime writes is masked where it leaves it (ADR-0017). A workspace
# whose secrets are random texts has flows, a service and connectors that fail
# in ten ways. None of those texts is then in the log, /topology, /events,
# /dlq, /traces, an answer, the last_error of a letter at rest, the trace
# record, the audit or a control message. Nor is one shown of a dead letter
# whose payload held it, by a runtime started after the secret was rotated.
# And with VEJAS_LOG_FORMAT=json, each line of the log is one object, with its
# time and its unit, and none holds a secret.
#   e2e/no-secret-said.sh                        (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-${VEJAS_BIN:-$PWD/core/target/release/vejas-runtime}}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; SUB=""; SYS=""
trap 'kill $RT $NP $SUB $SYS 2>/dev/null; wait $RT $NP $SUB $SYS 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

PORT=4350; URL=nats://127.0.0.1:$PORT; H="http://127.0.0.1:8850"; SP=8851
ports_free "$PORT" 8850 "$SP" || exit 1
TOK="e2e-said-$$"

# a system that refuses every request and quotes the key it was given
cat > "$S/system.py" <<'PY'
import http.server, json, sys
class Handler(http.server.BaseHTTPRequestHandler):
    def refuse(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        body = json.dumps({"error": "the key %s is not accepted" % self.headers.get("Authorization")}).encode()
        self.send_response(400)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    do_GET = do_POST = refuse
    def log_message(self, *args):
        pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
PY
python3 "$S/system.py" $SP & SYS=$!

# ten secrets, each a text of 24 characters that nothing else writes
: > "$S/secrets"
for name in FLOW_FIELD FLOW_SUBJECT FLOW_TIME CRM_KEY ERP_KEY SINK_KEY DB_PASS APP_LINK API_KEY API_STATUS; do
  value=$(python3 -c 'import secrets, string; print("".join(secrets.choice(string.ascii_letters + string.digits) for _ in range(24)))')
  export "VEJAS_SECRET_$name=$value"
  echo "$value" >> "$S/secrets"
done

mkdir -p "$R/flows" "$R/services" "$R/connectors"
printf 'source "vx.n.field"\nk = secret("flow/field")\nx = k.value\n' > "$R/flows/field.vjs"
printf 'source "vx.n.subject"\nemit secret("flow/subject"), {}\n' > "$R/flows/subject.vjs"
printf 'source "vx.n.time"\nk = secret("flow/time")\nemit "vx.n.out", {}, {time: k}\n' > "$R/flows/time.vjs"
printf 'source "vx.n.call"\no = invoke quote(id: event.id)\n' > "$R/flows/call.vjs"
printf 'source "vx.n.tell"\nlink = secret("app/link")\nemit "vx.n.slack", {text: f"the link is {link}"}\n' > "$R/flows/tell.vjs"
printf 'api "GET /field"\nk = secret("api/key")\nx = k.value\nrespond 200, {x: x}\n' > "$R/flows/broken.vjs"
printf 'api "GET /status"\nk = secret("api/status")\nrespond k, {}\n' > "$R/flows/status.vjs"
printf 'driver "http-rpc"\nURL = "http://127.0.0.1:%s/quotes/{id}"\nHEADERS = {"Authorization": f"Bearer {secret("crm/key")}"}\nATTEMPTS = 1\nWHEN_DOWN = "dead-letter"\n' $SP > "$R/services/quote.vjs"
printf 'driver "http-out"\nSUBJECT = "vx.n.erp"\nURL = "http://127.0.0.1:%s/erp"\nHEADERS = {"Authorization": f"Bearer {secret("erp/key")}"}\n' $SP > "$R/connectors/erp.vjs"
# the sink's command refuses m3 and takes the message behind it, so m3 is a
# dead letter at once
printf 'driver "exec-sink"\nSUBJECT = "vx.n.sink"\nCMD = f"if grep -q m3; then echo refused {secret("sink/key")} >&2; exit 3; fi"\nATTEMPTS = 1\n' > "$R/connectors/sink.vjs"
printf 'driver "exec-source"\nSUBJECT = "vx.n.pulled"\nINTERVAL_SECS = 3600\nCMD = f"echo {{}} # --password={secret("db/pass")}"\n' > "$R/connectors/pull.vjs"
printf 'driver "slack-out"\nSUBJECT = "vx.n.slack"\n' > "$R/connectors/alerts.vjs"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $PORT > "$S/nats.log" 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL account info > /dev/null 2>&1 && break; sleep 0.1; done
kill -0 $NP 2>/dev/null || { echo "nats-server did not start"; exit 1; }
nats -s $URL sub 'vxc.>' > "$S/control" 2>&1 & SUB=$!
start(){
  env -u SLACK_WEBHOOK_URL NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:8850 VEJAS_TOKEN="$TOK" \
    VEJAS_ACK_WAIT_SECS=1 VEJAS_TENANT=said VEJAS_STATUS_SECS=5 "$BIN" >> "${LOG:-$S/log}" 2>&1 & RT=$!
  for _ in $(seq 1 100); do curl -sf -o /dev/null "$H/healthz" && break; sleep 0.1; done
  kill -0 $RT 2>/dev/null || { echo "the runtime exited"; tail -20 "${LOG:-$S/log}"; exit 1; }
  for _ in $(seq 1 100); do [ "$(curl -s "$H/topology" | grep -o '"status":"running' | wc -l)" -ge 9 ] && break; sleep 0.1; done
}
start

for subject in field subject time call tell; do nats -s $URL pub vx.n.$subject '{"id":"m1"}' > /dev/null 2>&1; done
nats -s $URL pub vx.n.erp '{"id":"m2"}' > /dev/null 2>&1
nats -s $URL pub vx.n.sink '{"id":"m3"}' > /dev/null 2>&1
nats -s $URL pub vx.n.sink '{"id":"m4"}' > /dev/null 2>&1
# a message that carries one of the secrets in its text, and dies
nats -s $URL pub vx.n.field "{\"id\":\"m5\",\"note\":\"sent with $VEJAS_SECRET_DB_PASS\"}" > /dev/null 2>&1

letters(){ curl -s "$H/dlq" | python3 -c 'import json,sys; print(len({d["unit"] for d in json.load(sys.stdin)["dead_letters"]}))' 2>/dev/null; }
for _ in $(seq 1 300); do [ "$(letters)" -ge 6 ] 2>/dev/null && break; sleep 0.1; done
[ "$(letters)" -ge 6 ] && ok "six units left a dead letter" || ko "dead letters from $(letters) units: $(curl -s "$H/dlq" | head -c 600)"

curl -s -w ' %{http_code}\n' "$H/api/field" > "$S/answers"
curl -s -w ' %{http_code}\n' "$H/api/status" >> "$S/answers"
[ "$(grep -c '"error":"the flow failed","trace_id":"[0-9a-f]\{32\}"} 500' "$S/answers")" = 2 ] \
  && ok "an api flow that fails says that it failed, and its trace" || ko "the api answered $(cat "$S/answers")"
curl -s -m 5 -X POST -H "Authorization: Bearer $TOK" -d '{"all":true}' "$H/dlq/replay" >> "$S/answers"
for _ in $(seq 1 60); do grep -q '"units"' "$S/control" && break; sleep 0.1; done
nats -s $URL request vxc.said.cmd '{"id":"1","cmd":"status"}' >> "$S/control" 2>&1
nats -s $URL request vxc.said.cmd '{"id":"2","cmd":"events","args":{"n":100}}' >> "$S/control" 2>&1
sleep 2

curl -s "$H/topology" > "$S/topology"
curl -s "$H/events" > "$S/events"
curl -s "$H/dlq" > "$S/dlq"
curl -s "$H/traces?search=vx.n" > "$S/traces"
for id in $(python3 -c 'import json,sys; print(" ".join(t["trace_id"] for t in json.load(open(sys.argv[1]))["traces"]))' "$S/traces"); do
  curl -s "$H/traces/$id" >> "$S/traces"
done
# what a stream holds, as it is at rest: of a letter its last_error alone, the
# payload being kept whole for the replay
stored(){
  local last seq
  last=$(nats -s $URL stream info "$1" --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["last_seq"])' 2>/dev/null)
  for seq in $(seq 1 "${last:-0}"); do
    nats -s $URL stream get "$1" "$seq" --json 2>/dev/null | python3 -c '
import base64, json, sys
body = base64.b64decode(json.load(sys.stdin)["data"]).decode("utf-8", "replace")
print(json.loads(body)["last_error"] if sys.argv[1] == "VEJAS_DLQ" else body)' "$1" 2>/dev/null
  done
}
stored VEJAS_DLQ > "$S/letters"
stored VEJAS_TRACES > "$S/record"
stored VEJAS_AUDIT > "$S/audit"

# what failed did fail, or there would be nothing to look for
for said in 'cannot read field' 'emit ' 'RFC 3339' 'HTTP 400' 'exit Some(3)' 'DRY-RUN would post' 'exec-source: `echo` and' 'respond: the status is'; do
  matches -F "$said" < "$S/log" || ko "the log has no line with: $said"
done
for place in log topology events dlq traces answers letters record audit control; do
  [ -s "$S/$place" ] || { ko "$place: nothing was read"; continue; }
  n=$(grep -o -F -f "$S/secrets" "$S/$place" | wc -l)
  [ "$n" = 0 ] && ok "$place: none of the secrets" || ko "$place: $n times a secret, as in: $(grep -m1 -F -f "$S/secrets" "$S/$place" | head -c 400)"
done

# the secrets are rotated and the runtime started again: no process knows the
# former values, and the letters written before still hold one
for _ in $(seq 1 300); do curl -s "$H/dlq" | matches -F m5 && break; sleep 0.1; done
kill $RT; wait $RT 2>/dev/null
for name in FLOW_FIELD FLOW_SUBJECT FLOW_TIME CRM_KEY ERP_KEY SINK_KEY DB_PASS APP_LINK API_KEY API_STATUS; do
  export "VEJAS_SECRET_$name=$(python3 -c 'import secrets, string; print("".join(secrets.choice(string.ascii_letters + string.digits) for _ in range(24)))')"
done
start
curl -s "$H/dlq" > "$S/dlq-again"
matches -F 'sent with <secret>' < "$S/dlq-again" && ok "what the letter held is taken out of what is shown" \
  || ko "the letter after the rotation: $(grep -o '.\{0,40\}m5.\{0,80\}' "$S/dlq-again" | head -c 400)"
curl -s "$H/events" >> "$S/dlq-again"
curl -s "$H/traces?search=m5" >> "$S/dlq-again"
n=$(grep -o -F -f "$S/secrets" "$S/dlq-again" | wc -l)
[ "$n" = 0 ] && ok "after a rotation and a restart: none of the former secrets" || ko "after a restart: $n times a former secret"

# the log as JSON: beside what failed above, a connector that is refused, a
# command that writes on its standard error, and a secret with a quote and a
# line end in it, which an emit's error quotes
! matches '^{' < "$S/log" && ok "without VEJAS_LOG_FORMAT the log is text" || ko "a line of the text log begins with {"
kill $RT; wait $RT 2>/dev/null
printf 'driver "no-such-driver"\n' > "$R/connectors/bad.vjs"
printf 'driver "exec-stream-source"\nSUBJECT = "vx.n.bridged"\nCMD = "echo [bridge] up >&2; exec sleep 600"\n' > "$R/connectors/bridge.vjs"
export VEJAS_SECRET_FLOW_SUBJECT=$'Qm4"tR8xLp2\nZr7wVb3nHd9'
VEJAS_LOG_FORMAT=json LOG="$S/json" start
for subject in field subject; do nats -s $URL pub vx.n.$subject '{"id":"m6"}' > /dev/null 2>&1; done
for _ in $(seq 1 100); do
  matches -F 'cannot read field' < "$S/json" && matches -F 'a subject holds no' < "$S/json" && matches -F '[bridge] up' < "$S/json" && break
  sleep 0.1
done
python3 - "$S/json" <<'PY' && ok "in JSON each line is one object, with its time and its unit, and no secret" || ko "the JSON log: $(head -c 2000 "$S/json")"
import json, re, sys
log = open(sys.argv[1], encoding="utf-8").read()
lines = [json.loads(line) for line in log.split("\n")[:-1]]
assert log.endswith("\n") and lines
for line in lines:
    assert list(line) in (["time", "message"], ["time", "unit", "message"]), line
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", line["time"]), line
times = [line["time"] for line in lines]
assert times == sorted(times), times
def said(unit, text):
    found = [line["message"] for line in lines if line.get("unit") == unit and text in line["message"]]
    assert found, (unit, text)
    return found[0]
said("flow:field", "cannot read field")
said("connector:bad", "no-such-driver")
said("connector:bridge", "[bridge] up")
assert "<secret>" in said("flow:subject", "a subject holds no")
for part in ("Qm4", "tR8xLp2", "Zr7wVb3nHd9"):
    assert part not in log, part
PY
for wrong in JSON ""; do
  said=$(VEJAS_LOG_FORMAT="$wrong" NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:8850 timeout 10 "$BIN" 2>&1); code=$?
  [ $code = 1 ] && matches -F '`text` or `json`' <<< "$said" \
    && ok "VEJAS_LOG_FORMAT=$wrong stops the start" || ko "VEJAS_LOG_FORMAT=$wrong: status $code: $(head -c 300 <<< "$said")"
done
said=$(VEJAS_LOG_FORMAT=json NATS_URL=$URL VEJAS_ROOT="$R" timeout 10 "$BIN" vjs-run "$R/flows/none.vjs" "$R/none.json" 2>&1)
[ -n "$said" ] && ! matches '^{' <<< "$said" && ok "a command writes text" || ko "a command with VEJAS_LOG_FORMAT=json said: $said"

[ $fail = 0 ] && echo "NO SECRET SAID" || { echo "A SECRET IS SAID"; tail -30 "$S/log"; }
exit $fail
