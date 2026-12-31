#!/bin/bash
# A flow's tool that only reads, called by an agent over /mcp (ADR-0045): it
# runs, answers its `respond`, and its run is in the trace record. A call that
# acts is shown, never sent, and nothing is called while the record is off.
#   e2e/tool-actions.sh                      (needs the nats CLI)
# BIN=path/to/vejas-runtime tests another build.
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NATS_PORT=${NATS_PORT:-4312}; HTTP_PORT=${HTTP_PORT:-8812}; API_PORT=${API_PORT:-18812}
ports_free "$NATS_PORT" "$HTTP_PORT" "$API_PORT" || exit 1
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; API=""; HOPS=""; OUT=""
trap 'kill $RT $NP $API $HOPS $OUT 2>/dev/null; wait $RT $NP $API $HOPS $OUT 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

URL=nats://127.0.0.1:$NATS_PORT; H="http://127.0.0.1:$HTTP_PORT"
SECRET="tool-s3cret-$$-Kd93vQ"
AGENT="agent-tok-$$"; HUMAN="human-tok-$$"; OPER="operator-tok-$$"

mkdir -p "$R/flows" "$R/services"
# a service on the stand-in system: its path, and the lines before the URL
service(){ # name, path, first lines
  printf 'driver "http-rpc"\nMETHOD = "GET"\n%sHEADERS = {"Authorization": secret("sys/key")}\nURL = "http://127.0.0.1:%s/%s/{id}"\n' \
    "$3" "$API_PORT" "$2" > "$R/services/$1.vjs"
}
tool(){ # name, the code after the tool line
  printf 'tool "%s"\n%s\n' "$1" "$2" > "$R/flows/$1.vjs"
}
service person person $'READS = true\n'
service unsaid unsaid ''
service count count $'READS = true\n'
service slow slow $'READS = true\n'
printf 'driver "http-rpc"\nMETHOD = "GET"\nREADS = true\nURL = "http://127.0.0.1:%s/plain/{id}"\n' \
  "$API_PORT" > "$R/services/plain.vjs"
printf 'out = event.v\n' > "$R/services/shape.vjs"
tool look 'o = invoke person(id: 1)
respond 200, {name: o.body.name, echo: o.body.echo, mine: secret("sys/key")}'
tool unsaid 'o = invoke unsaid(id: 1)
respond 200, {name: o.body.name}'
tool four 'a = invoke count(id: 1)
b = invoke count(id: 2)
c = invoke count(id: 3)
d = invoke count(id: 4)
respond 200, {}'
tool held 'a = invoke slow(id: 1)
o = invoke shape(v: a.body.name)
respond 200, {v: o.out}'
tool keyless 'o = invoke plain(id: 1)
respond 200, {name: o.body.name}'
tool acts 'emit "vx.tools.acted", {id: 1}'

# The stand-in system: one line per call, its path and its Authorization. It
# answers a name and sends the header back. /slow answers once `release` is
# there.
python3 -c '
import http.server, json, os, sys, time
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        auth = self.headers.get("Authorization", "-")
        with open(sys.argv[2], "a") as f:
            f.write("%s %s\n" % (self.path, auth))
        if self.path.startswith("/slow/"):
            for _ in range(600):
                if os.path.exists(sys.argv[3]): break
                time.sleep(0.05)
        body = json.dumps({"name": "Ada", "echo": auth}).encode()
        self.send_response(200); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
' $API_PORT "$S/calls" "$S/release" & API=$!

nats-server -js -sd "$S/n" -a 127.0.0.1 -p "$NATS_PORT" > /dev/null 2>&1 & NP=$!
# waits for a command to succeed, 20 s at most
until_ok(){ for _ in $(seq 1 200); do "$@" 2>/dev/null && return 0; sleep 0.1; done; return 1; }
listening(){ (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
until_ok listening "$NATS_PORT"; until_ok listening "$API_PORT"
# every record of a hop, one line each, and everything the tools could emit
nats -s $URL sub 'vxtrace.>' --raw > "$S/hops" 2>/dev/null & HOPS=$!
nats -s $URL sub 'vx.tools.>' --raw > "$S/out" 2>/dev/null & OUT=$!
# a subscriber listens once a probe of its subject has reached it
sees(){ nats -s $URL pub "$1" '{"probe":true}' > /dev/null 2>&1; grep -q probe "$2"; }
until_ok sees vxtrace.probe "$S/hops" || ko "no subscriber on the record"
until_ok sees vx.tools.probe "$S/out" || ko "no subscriber on the tools' subjects"

start(){ # settings of this runtime, as NAME=value
  env NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$HTTP_PORT VEJAS_SECRET_SYS_KEY="$SECRET" \
    VEJAS_TOOL_CALLS_MAX=3 OTEL_TRACES_SAMPLER=traceidratio OTEL_TRACES_SAMPLER_ARG=0 "$@" "$BIN" > "$S/rt.log" 2>&1 & RT=$!
  until_ok curl -sf -o /dev/null "$H/healthz" || { echo "the runtime does not start:"; tail -5 "$S/rt.log"; exit 1; }
}
stop(){ kill $RT; wait $RT 2>/dev/null; RT=""; }

mcp(){ # tool, then curl options
  local name=$1; shift
  curl -s -m 30 -H 'Content-Type: application/json' "$@" \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"$name\",\"arguments\":{}}}" \
    "$H/mcp"
}
# the text of the result, then `error` when the result says it is one
said(){ python3 -c '
import json, sys
r = json.load(sys.stdin)["result"]
print(r["content"][0]["text"])
if r.get("isError"): print("error")'; }
asked(){ local n; n=$(grep -c "^/$1/" "$S/calls" 2>/dev/null); echo "${n:-0}"; }
answers(){ mcp flow_look | said | matches -F '"name":"Ada"'; }

start
until_ok grep -q 'trace record -> stream' "$S/rt.log" || ko "the trace record did not start"

echo "── a tool over a service with READS = true answers its respond"
got=$(mcp flow_look | said)
[ "$(asked person)" = 1 ] && ok "the system is asked once" || ko "asked $(asked person) times"
grep -q "^/person/1 $SECRET\$" "$S/calls" && ok "with the secret in its header" || ko "the header: $(cat "$S/calls")"
echo "$got" | matches -F '"name":"Ada"' && ! echo "$got" | matches -x error && ok "it answers its body" || ko "$got"
echo "$got" | matches -F '"echo":' && ! echo "$got" | matches -F "$SECRET" && ok "without the secret, which the system sends back" || ko "the answer holds the secret"
echo "$got" | matches -F '<secret:sys/key>' && ok "and a placeholder for secret() in its code" || ko "$got"

echo "── the same service without the line: nothing is asked"
got=$(mcp flow_unsaid | said)
[ "$(asked unsaid)" = 0 ] && echo "$got" | matches -F 'a run that is shown calls none' && ok "the run is shown" \
  || ko "asked $(asked unsaid) times, answered $got"

echo "── the run stops at VEJAS_TOOL_CALLS_MAX"
got=$(mcp flow_four | said)
[ "$(asked count)" = 3 ] && echo "$got" | matches -x error && ok "three are asked of four, and the result is an error" \
  || ko "asked $(asked count) times, answered $got"

echo "── the record holds the run, whatever the sampler and the caller say"
CALLER=4bf92f3577b34da6a3ce929d0e0e4736
mcp flow_look -H "traceparent: 00-$CALLER-00f067aa0ba902b7-00" > /dev/null
until_ok grep -q "$CALLER" "$S/hops" || ko "no record of this call"
hop=$(grep "$CALLER" "$S/hops")
echo "$hop" | matches -F "\"vejas.caller.trace_id\":\"$CALLER\"" && ok "with its caller's trace id" || ko "no hop of this caller: $(cut -c1-400 "$S/hops")"
echo "$hop" | matches -F '"vejas.tool":"flow_look"' && ok "and the tool's name" || ko "$hop"
[ -n "$hop" ] && ! echo "$hop" | matches -F "\"trace_id\":\"$CALLER\"" && ok "in a trace of its own" || ko "the run is in its caller's trace"
for _ in $(seq 1 50); do curl -s "$H/traces?search=$CALLER" | matches -F '"trace_id"' && break; sleep 0.2; done
curl -s "$H/traces?search=$CALLER" | matches -F '"trace_id"' && curl -s "$H/traces?search=flow_look" | matches -F '"trace_id"' \
  && ok "a search finds it by the caller's trace id and by the tool's name" || ko "no search finds the run"
grep -q flow_look "$S/hops" && ! grep -q "$SECRET" "$S/hops" && ok "no record holds the secret" || ko "a record holds the secret"

echo "── a service changed on the disk during the run"
( mcp flow_held > "$S/held" ) & H1=$!
until_ok grep -q '^/slow/' "$S/calls" || ko "the run did not call"
printf 'out = "changed"\n' > "$R/services/shape.vjs"
touch "$S/release"; wait $H1
got=$(said < "$S/held")
[ "$got" = '{"v":"Ada"}' ] && ok "the run ends with the text it began with" || ko "$got"

echo "── a tool that emits is shown, never sent"
got=$(mcp flow_acts | said)
nats -s $URL pub vx.tools.after '{"after":true}' > /dev/null 2>&1
until_ok grep -q after "$S/out" || ko "the subscriber did not hear what was published after"
echo "$got" | matches -F '"subject":"vx.tools.acted"' && [ "$(grep -v probe "$S/out")" = '{"after":true}' ] \
  && ok "its emit is listed, and nothing is on the subject" || ko "answered $got; sent: $(grep -v probe "$S/out")"
stop

echo "── governed mode serves a tool that reads"
governed=(VEJAS_REQUIRE_APPROVAL=1 VEJAS_TOKEN=$OPER VEJAS_APPROVAL_TOKEN=$HUMAN VEJAS_AGENT_TOKEN=$AGENT)
start "${governed[@]}"
before=$(asked person)
got=$(mcp flow_look -H "Authorization: Bearer $AGENT" | said)
echo "$got" | matches -F '"name":"Ada"' && [ "$(asked person)" = $((before + 1)) ] && ok "on the agent's credential" || ko "$got"
stop

echo "── with the record off, nothing is called"
start "${governed[@]}" VEJAS_TRACES=off
before=$(asked person)
got=$(mcp flow_look -H "Authorization: Bearer $AGENT" | said)
echo "$got" | matches -F 'the trace record is off (VEJAS_TRACES)' && echo "$got" | matches -x error \
  && ok "the call is refused, and says why" || ko "$got"
[ "$(asked person)" = "$before" ] && ok "and the system is not asked" || ko "the system was asked"
stop

echo "── while the bus refuses the record's stream, nothing is called"
nats -s $URL stream rm VEJAS_TRACES -f > /dev/null 2>&1
start VEJAS_TRACES_MAX_BYTES=1000000000000000
until_ok grep -q 'the trace record is not kept' "$S/rt.log" || ko "the stream was made: $(tail -3 "$S/rt.log")"
before=$(asked person)
got=$(mcp flow_look | said)
echo "$got" | matches -F 'the trace record is not kept: ' && echo "$got" | matches -x error \
  && ok "the call is refused, and says why" || ko "$got"
[ "$(asked person)" = "$before" ] && ok "and the system is not asked" || ko "the system was asked"
stop

echo "── once the bus takes the record's stream, the call is answered"
nats -s $URL stream add OTHER --subjects 'vxtrace.>' --defaults > /dev/null 2>&1
start
until_ok grep -q 'the trace record is not kept' "$S/rt.log" || ko "the stream was made: $(tail -3 "$S/rt.log")"
got=$(mcp flow_look | said)
echo "$got" | matches -F 'the trace record is not kept: ' && ok "refused at first" || ko "$got"
nats -s $URL stream rm OTHER -f > /dev/null 2>&1
# nothing runs meanwhile: the runtime asks for its stream by itself
until_ok answers && ok "then answered, though nothing else ran" || ko "$(mcp flow_look | said)"
stop

echo "── while a secret of the workspace is not read, nothing is called"
start VAULT_ADDR=http://127.0.0.1:9 VAULT_TOKEN=none
got=$(mcp flow_keyless | said)
echo "$got" | matches -F 'the secret store has not answered yet' && echo "$got" | matches -x error \
  && ok "the call is refused, and says why" || ko "$got"
[ "$(asked plain)" = 0 ] && ok "and the system is not asked" || ko "the system was asked"
stop

[ $fail -eq 0 ] && echo "TOOL ACTIONS HOLD" || echo "TOOL ACTIONS REGRESSION — do not ship"
exit $fail
