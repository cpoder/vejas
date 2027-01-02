#!/bin/bash
# A flow's tool that only reads, called by an agent over /mcp (ADR-0045): it
# runs, answers its `respond`, and its run is in the trace record. Where no one
# can approve, a call that acts is shown, never sent, and nothing is called
# while the record is off. With VEJAS_APPROVAL_TOKEN set, a call that acts
# waits for a person, who approves it once: it is made once, and the queue and
# the audit say what was done.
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
RT=""; NP=""; API=""; HOPS=""; OUT=""; AUD=""; EV=""
trap 'kill $RT $NP $API $HOPS $OUT $AUD $EV 2>/dev/null; wait $RT $NP $API $HOPS $OUT $AUD $EV 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

URL=nats://127.0.0.1:$NATS_PORT; H="http://127.0.0.1:$HTTP_PORT"
SECRET="tool-s3cret-$$-Kd93vQ"
AGENT="agent-tok-$$"; HUMAN="human-tok-$$"; OPER="operator-tok-$$"
# in an answer of the stand-in that the card masks: only the run's record holds it
MARK="only-the-run-$$"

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
tool stamp 'emit "vx.tools.stamped", {came: received()}'
service ticket ticket $'READS = true\n'
printf 'driver "http-rpc"\nMETHOD = "POST"\nURL = "http://127.0.0.1:%s/close/{id}"\n' "$API_PORT" > "$R/services/close.vjs"
tool close 't = invoke ticket(id: event.ticket)
emit "vx.tools.closed", {ticket: event.ticket, was: t.body.name}
remember "closed" for "1d"
o = invoke close(id: event.ticket)
respond 200, {closed: o.body.name}'
tool twice 'a = invoke close(id: "first")
b = invoke close(id: "second")'
tool maybe 'if event.ticket:
    invoke close(id: event.ticket)
end
respond 200, {done: true}'
tool masked 'emit "vx.tools.masked", {password: event.ticket}'
tool big 't = invoke ticket(id: "long")
emit "vx.tools.big", {list: t.body.list}'
tool inside 'emit "vx.tools.inside", {was: (invoke close(id: "inside")).body.name}'
# a read over a connection that the system keeps, then a DELETE that it takes
# and closes on
service kept kept $'READS = true\n'
service drop drop ''
sed -i 's/^METHOD = "GET"$/METHOD = "DELETE"/' "$R/services/drop.vjs"
tool drop 'k = invoke kept(id: 1)
o = invoke drop(id: 1)'
tool caught 'try:
    o = invoke close(id: "fail-1")
catch e:
    why = e.error
end
respond 200, {done: true}'

# The stand-in system: one line per call, its path and its Authorization. It
# answers a name and sends the header back. /slow answers once `release` is
# there. /ticket/ answers a password too, and /ticket/long 2,000 lines. A
# POST is written as `POST <path>`; one whose path holds `hold` answers once
# the file `go` is there, one whose path holds `fail` answers 500. A read of
# /kept/ keeps its connection; a DELETE is written, then its connection closed
# with no answer.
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
        said = {"name": "Ada", "echo": auth}
        if self.path.startswith("/ticket/"): said["password"] = sys.argv[4]
        if self.path == "/ticket/long": said["list"] = [0] * 2000
        if self.path.startswith("/kept/"):
            self.protocol_version, self.close_connection = "HTTP/1.1", False
        self.answer(said)
    def do_DELETE(self):
        with open(sys.argv[2], "a") as f:
            f.write("DELETE %s\n" % self.path)
        self.close_connection = True
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        with open(sys.argv[2], "a") as f:
            f.write("POST %s\n" % self.path)
        if "hold" in self.path:
            for _ in range(1200):
                if os.path.exists(sys.argv[5]): break
                time.sleep(0.05)
        self.answer({"name": "closed"}, 500 if "fail" in self.path else 200)
    def answer(self, said, status=200):
        body = json.dumps(said).encode()
        self.send_response(status); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body))); self.end_headers()
        # a caller that was stopped hears no answer
        try: self.wfile.write(body)
        except BrokenPipeError: pass
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
' $API_PORT "$S/calls" "$S/release" "$MARK" "$S/go" & API=$!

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
echo "$got" | matches -F '"note":"nothing was sent: ' && echo "$got" | matches -F 'VEJAS_APPROVAL_TOKEN' \
  && ok "with why: no one can approve" || ko "$got"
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

# ── A call that acts waits for a person ──────────────────────────────────────
nats -s $URL sub 'vxaudit.>' --raw > "$S/audit" 2>/dev/null & AUD=$!
nats -s $URL sub 'vx.proposals.events' --raw > "$S/events" 2>/dev/null & EV=$!
until_ok sees vxaudit.probe "$S/audit" || ko "no subscriber on the audit"
until_ok sees vx.proposals.events "$S/events" || ko "no subscriber on the queue's events"

# one value of a JSON document on stdin, by a path of keys and indexes
get(){ python3 -c '
import json, sys
v = json.load(sys.stdin)
for key in sys.argv[1:]:
    v = v[int(key)] if isinstance(v, list) else v[key]
print(v if isinstance(v, str) else json.dumps(v))' "$@" 2>/dev/null; }
# a call by the agent: the tool, its arguments; the text of the result
act(){ curl -s -m 30 -H 'Content-Type: application/json' -H "Authorization: Bearer $AGENT" \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"$1\",\"arguments\":$2}}" "$H/mcp" | said; }
# the record of an action as the agent reads it
record(){ act vejas_proposals "{\"id\":\"$1\"}" | get proposals 0 "${@:2}"; }
queued(){ curl -s -H "Authorization: Bearer $OPER" "$H/proposals" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["proposals"]))'; }
# a decision: the action, approve or reject, the body; the HTTP code, the answer in $5
decide(){ curl -s -m 60 -o "$5" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
    -H "X-Approval-Token: $4" -d "$3" "$H/proposals/$1/$2"; }
approve(){ decide "$1" approve "{\"diff_sha256\":\"$2\"}" "$HUMAN" "$S/answer"; }
posted(){ local n; n=$(grep -cx "POST /close/$1" "$S/calls" 2>/dev/null); echo "${n:-0}"; }
# the audit records of a kind about an action
audited(){ grep -F "\"$2\"" "$S/audit" | grep -cF "\"$1\""; }
status_is(){ [ "$(record "$1" status)" = "$2" ]; }
revisions(){ nats -s $URL stream subjects KV_VEJAS_PROPOSALS --json | get "\$KV.VEJAS_PROPOSALS.$1"; }
kept(){ nats -s $URL kv get VEJAS_PROPOSALS "$1" --raw; }

nats -s $URL stream rm VEJAS_TRACES -f > /dev/null 2>&1
start "${governed[@]}"
until_ok grep -q 'trace record -> stream' "$S/rt.log" || ko "the trace record did not start"

echo "── the tools' list says which tools wait"
listed=$(curl -s -H 'Content-Type: application/json' -H "Authorization: Bearer $AGENT" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' "$H/mcp" | python3 -c '
import json, sys
waits = "A call waits for a person\x27s approval: its answer names an action, whose outcome vejas_proposals gives."
tools = {t["name"]: t["description"] for t in json.load(sys.stdin)["result"]["tools"]}
print(tools["flow_close"].endswith(waits), tools["flow_look"].endswith(waits))')
[ "$listed" = "True False" ] && ok "the one that acts, not the one that reads" || ko "$listed"
code=$(curl -s -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' -H "Authorization: Bearer $OPER" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' "$H/mcp")
[ "$code" = 401 ] || [ "$code" = 403 ] && ok "/mcp refuses VEJAS_TOKEN" || ko "/mcp answered $code to VEJAS_TOKEN"

echo "── a call that acts stays pending, and nothing is sent"
reads=$(asked ticket)
got=$(act flow_close '{"ticket":"hold-1"}')
ID=$(echo "$got" | get action)
[ "$(echo "$got" | get status)" = pending ] && [ "$(echo "$got" | get read_it_with)" = vejas_proposals ] \
  && ok "it answers an action that is pending" || ko "$got"
preview=$(echo "$got" | get preview)
echo "$preview" | matches -F 'calls default:close, with' && echo "$preview" | matches -F 'then sends vx.tools.closed' \
  && echo "$preview" | matches -F 'then remembers "closed" for 1d' \
  && ! echo "$preview" | matches -F "$MARK" && ok "its card lists the call, the message and the mark, masked" || ko "$preview"
[ "$(posted hold-1)" = 0 ] && ! grep -qF '"was"' "$S/out" && [ "$(asked ticket)" = $((reads + 1)) ] \
  && ok "the read is made, the act and the message are not" || ko "posted $(posted hold-1); sent: $(grep -v probe "$S/out")"
got=$(act flow_close '{"ticket":"hold-1"}')
[ "$(echo "$got" | get action)" = "$ID" ] && [ "$(asked ticket)" = $((reads + 1)) ] && [ "$(queued)" = 1 ] \
  && ok "the same call is the same action, and reads nothing again" || ko "$got"
[ "$(record "$ID" status)" = pending ] && status_is "$ID" pending && ok "listing the queue leaves it pending" || ko "$(record "$ID")"
[ "$(record "$ID" raw)" = "" ] && ! act vejas_proposals '{}' | matches -F "$MARK" && ok "what the run takes is not shown" || ko "the list holds what was read"
kept "$ID" | matches -F "$MARK" && ok "and the queue holds it while it waits" || ko "the queue does not hold the read"
SHA=$(record "$ID" change sha256)

echo "── an approval needs the approval credential"
for who in "$AGENT" "$OPER"; do
  code=$(decide "$ID" approve "{\"diff_sha256\":\"$SHA\"}" "$who" "$S/answer")
  [ "$code" = 401 ] || [ "$code" = 403 ] || ko "approved with another credential: $code"
done
status_is "$ID" pending && [ "$(posted hold-1)" = 0 ] && ok "the agent's and the operator's are refused" || ko "$(record "$ID" status)"

echo "── two approvals at once run the action once"
decide "$ID" approve "{\"diff_sha256\":\"$SHA\"}" "$HUMAN" "$S/one" > "$S/code1" & A1=$!
decide "$ID" approve "{\"diff_sha256\":\"$SHA\"}" "$HUMAN" "$S/two" > "$S/code2" & A2=$!
one_answered(){ [ -s "$S/code1" ] || [ -s "$S/code2" ]; }
# the act holds until `go`: the approval that answers first is the refused one
until_ok one_answered || ko "neither approval answered while the act holds"
until_ok grep -qx 'POST /close/hold-1' "$S/calls" || ko "the act was not made"
touch "$S/go"; wait $A1 $A2; rm "$S/go"
codes="$(cat "$S/code1") $(cat "$S/code2")"
case "$codes" in
  "200 409"|"200 422") won="$S/one" ;;
  "409 200"|"422 200") won="$S/two" ;;
  *) won="" ;;
esac
[ -n "$won" ] && [ "$(get ok < "$won")" = true ] && ok "one is taken, the other refused ($codes)" || ko "$codes: $(cat "$S/one" "$S/two")"
[ "$(posted hold-1)" = 1 ] && ok "the act is made once" || ko "made $(posted hold-1) times"
until_ok grep -qF '"was"' "$S/out" || ko "the message did not leave"
[ "$(grep -cF '"was"' "$S/out")" = 1 ] && ok "and its message sent once" || ko "sent: $(grep -v probe "$S/out")"
[ "$(record "$ID" status)" = done ] && [ "$(record "$ID" outcome status)" = done ] \
  && ok "the queue says done, with its outcome" || ko "$(record "$ID")"
until_ok grep -qF '"proposal-done"' "$S/audit" || ko "no outcome in the audit"
# an approval writes its record before it claims: the one that lost may have
# too, and then a record says that it ran nothing
intents=$(audited "$ID" proposal-running); unrun=$(audited "$ID" proposal-not-run)
[ "$intents" -ge 1 ] && [ "$unrun" = $((intents - 1)) ] && [ "$(audited "$ID" proposal-done)" = 1 ] \
  && ok "the audit holds one approval that ran, and its outcome" \
  || ko "$intents approvals, $unrun ran nothing, $(audited "$ID" proposal-done) outcomes"
[ "$(revisions "$ID")" = 1 ] && ! kept "$ID" | matches -F "$MARK" \
  && ok "the bucket keeps one revision, without what was read" || ko "$(revisions "$ID") revisions"

echo "── the hash of another preview is refused"
ID2=$(act flow_close '{"ticket":"T2"}' | get action)
code=$(approve "$ID2" "$SHA")
[ "$code" != 200 ] && [ "$(posted T2)" = 0 ] && ok "refused ($code), and nothing is made" || ko "$code, posted $(posted T2)"

echo "── a rejected action makes nothing"
ID3=$(act flow_close '{"ticket":"T3"}' | get action)
code=$(decide "$ID3" reject '{}' "$HUMAN" "$S/answer")
[ "$code" = 200 ] && status_is "$ID3" rejected && [ "$(posted T3)" = 0 ] && ! kept "$ID3" | matches -F "$MARK" \
  && ok "and keeps nothing of what was read" || ko "$code: $(cat "$S/answer")"

echo "── a service changed after the preview expires the action"
got=$(act flow_close '{"ticket":"T4"}'); ID4=$(echo "$got" | get action); SHA4=$(record "$ID4" change sha256)
cp "$R/services/close.vjs" "$S/close.vjs"; printf '# changed\n' >> "$R/services/close.vjs"
code=$(approve "$ID4" "$SHA4")
[ "$code" != 200 ] && status_is "$ID4" expired && [ "$(posted T4)" = 0 ] && ok "refused ($code), and nothing is made" \
  || ko "$code: $(record "$ID4")"
cp "$S/close.vjs" "$R/services/close.vjs"

echo "── what an approved action sends holds the instant of the call, as its card does"
got=$(act flow_stamp '{}'); ID10=$(echo "$got" | get action)
came=$(echo "$got" | get preview | grep -o '"came": "[^"]*"' | sed 's/: /:/')
[ -n "$came" ] && ok "the card shows $came" || ko "$got"
sleep 2
code=$(approve "$ID10" "$(record "$ID10" change sha256)")
until_ok grep -qF '"came"' "$S/out" || ko "the message did not leave"
[ "$code" = 200 ] && [ -n "$came" ] && [ "$(grep -F '"came"' "$S/out")" = "{$came}" ] \
  && ok "and it is what is sent, two seconds later" || ko "$code: shown $came, sent $(grep -F '"came"' "$S/out")"

echo "── what cannot be asked stores nothing"
before=$(queued)
got=$(act flow_maybe '{}')
[ "$got" = '{"done":true}' ] && [ "$(queued)" = "$before" ] && ok "a run with no effect answers as a read" || ko "$got"
got=$(act flow_masked '{"ticket":"Zq81hush"}')
echo "$got" | matches -x error && [ "$(queued)" = "$before" ] && ok "an effect that the card would mask is refused" || ko "$got"
got=$(act flow_big '{}')
echo "$got" | matches -x error && [ "$(queued)" = "$before" ] && ok "a card past its bound is refused" || ko "$got"
got=$(act flow_inside '{}')
echo "$got" | matches -x error && echo "$got" | matches -F 'called in the values of this emit' && [ "$(queued)" = "$before" ] \
  && [ "$(posted inside)" = 0 ] && ok "a call that acts in the values of an emit is refused, and not made" \
  || ko "posted $(posted inside): $got"

echo "── a second call that acts is not made"
ID5=$(act flow_twice '{}' | get action)
code=$(approve "$ID5" "$(record "$ID5" change sha256)")
[ "$code" = 200 ] && [ "$(posted first)" = 1 ] && [ "$(posted second)" = 0 ] && status_is "$ID5" failed \
  && ok "the run fails before it, and the action says so" || ko "$code: $(record "$ID5")"

echo "── a DELETE that the system takes and closes on is sent once"
ID8=$(act flow_drop '{}' | get action)
code=$(approve "$ID8" "$(record "$ID8" change sha256)")
sent=$(grep -cx 'DELETE /drop/1' "$S/calls")
[ "$code" = 200 ] && [ "$sent" = 1 ] && ok "the system takes it once" || ko "$code, taken $sent times"
[ "$(record "$ID8" outcome call went)" = "no answer" ] && status_is "$ID8" unknown && ok "and its outcome is unknown" \
  || ko "$(record "$ID8")"

echo "── a 500 that the tool catches"
ID9=$(act flow_caught '{}' | get action)
code=$(approve "$ID9" "$(record "$ID9" change sha256)")
[ "$code" = 200 ] && [ "$(posted fail-1)" = 1 ] && [ "$(record "$ID9" outcome call status)" = 500 ] \
  && [ "$(record "$ID9" outcome call went)" = "unclear" ] && status_is "$ID9" unknown \
  && ok "the action reads unknown, with the 500 of the system" || ko "$code: $(record "$ID9")"
stop

echo "── an expired action is announced at its time, and never runs"
start "${governed[@]}" VEJAS_ACTION_TTL_SECS=30
got=$(act flow_close '{"ticket":"T6"}'); ID6=$(echo "$got" | get action); DUE=$(echo "$got" | get expires_at)
SHA6=$(record "$ID6" change sha256)
expired(){ grep -F "\"$ID6\"" "$S/events" | matches -F '"expired"'; }
# nothing lists the queue while it waits: the runtime expires it by itself
for _ in $(seq 1 600); do expired && break; sleep 0.1; done
late=$(( $(date +%s) - DUE ))
expired && [ "$late" -le 5 ] && ok "announced within 5 s of its time" || ko "announced $late s after its time: $(grep -F "$ID6" "$S/events")"
code=$(approve "$ID6" "$SHA6")
[ "$code" != 200 ] && status_is "$ID6" expired && [ "$(posted T6)" = 0 ] && ok "an approval after it is refused ($code)" || ko "$code"
stop

echo "── a runtime killed during the act: the outcome is unknown, and nothing runs it again"
nats -s $URL stream rm KV_VEJAS_PROPOSALS -f > /dev/null 2>&1
start "${governed[@]}" VEJAS_PROPOSALS_MAX_AGE_SECS=20
ID7=$(act flow_close '{"ticket":"hold-7"}' | get action)
approve "$ID7" "$(record "$ID7" change sha256)" > /dev/null & A7=$!
until_ok grep -qx 'POST /close/hold-7' "$S/calls" || ko "the act was not made"
kept "$ID7" | matches -F '"status":"running"' && ok "it is running as the act is out" || ko "$(kept "$ID7" | cut -c1-200)"
kill -9 $RT; wait $RT $A7 2>/dev/null; RT=""; touch "$S/go"
start "${governed[@]}" VEJAS_PROPOSALS_MAX_AGE_SECS=20
# read on the bus: an agent's calls are counted (VEJAS_AGENT_RATE)
for _ in $(seq 1 300); do kept "$ID7" | matches -F '"status":"unknown"' && break; sleep 0.1; done
status_is "$ID7" unknown && ok "it ends as unknown" || ko "$(record "$ID7" status)"
[ "$(posted hold-7)" = 1 ] && ok "the system was asked once" || ko "asked $(posted hold-7) times"
[ "$(audited "$ID7" proposal-running)" = 1 ] && [ "$(audited "$ID7" proposal-unknown)" = 1 ] \
  && ok "the audit holds the approval, and that the outcome is unknown" || ko "$(grep -F "$ID7" "$S/audit" | cut -c1-200)"
stop

[ $fail -eq 0 ] && echo "TOOL ACTIONS HOLD" || echo "TOOL ACTIONS REGRESSION — do not ship"
exit $fail
