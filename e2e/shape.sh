#!/bin/bash
# A flow says the shape of what it takes (`EVENT`, ADR-0061). A message of
# another shape is a dead letter at its first delivery, whose error holds every
# reason and no value; its replay is checked by the model as it is then. An api
# request is answered 400 with the reasons, a tool's call is a failed call, and
# a tool that acts is refused before anything waits for a person. The shown
# runs refuse the same: preview, vejas_run_flow, a replayed literal, time
# travel, a canary and a golden case. tools/list and OpenAPI say the shape.
#   e2e/shape.sh                                 (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; SUB=""
trap 'kill $RT $NP $SUB 2>/dev/null; wait $RT $NP $SUB 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

PORT=4318; URL=nats://127.0.0.1:$PORT; HP=8796; H="http://127.0.0.1:$HP"
ports_free "$PORT" "$HP" || exit 1

mkdir -p "$R/flows/fixtures" "$R/tests" "$R/services"
cat > "$R/flows/order.vjs" <<'V'
# flow: order
source "vx.sh.in"
EVENT = {id: "string", qty: "integer", note?: "string", lines: [{sku: "string"}]}
PREFIX = "o-"
emit "vx.sh.out", {id: PREFIX + id, qty: qty}
V
cat > "$R/flows/fixtures/order.json" <<'J'
{"id": "a", "qty": "s3cr3t-7421", "lines": []}
J
cat > "$R/flows/raw.vjs" <<'V'
# flow: raw
source "vx.sh.raw"
EVENT = {id: "string"}
if unreadable:
  emit "vx.sh.unread", {text: unreadable.text}
else:
  emit "vx.sh.read", {id: id}
end
V
cat > "$R/flows/post.vjs" <<'V'
# flow: post
api "POST /sh/orders"
EVENT = {id: "string", qty: "integer", note?: "string", lines: [{sku: "string"}]}
API_RESPONSE = {id: "string", at?: "instant", lines: [{sku: "string"}]}
respond 200, {id: id, lines: lines}
V
cat > "$R/flows/quote.vjs" <<'V'
# flow: quote
tool "Says what an order would be"
EVENT = {id: "string", qty: "integer", note?: "string"}
respond 200, {id: id, qty: qty}
V
cat > "$R/flows/close.vjs" <<'V'
# flow: close
tool "Closes an order"
EVENT = {id: "string", qty: "integer"}
emit "vx.sh.closed", {id: id}
respond 200, {closed: id}
V
cat > "$R/services/price.vjs" <<'V'
EVENT = {qty: "integer"}
cost = qty * 2
V
cat > "$R/flows/priced.vjs" <<'V'
# flow: priced
source "vx.sh.price"
try:
  invoke price(qty: qty)
  emit "vx.sh.priced", {cost: cost}
catch e:
  emit "vx.sh.unpriced", {why: e.error}
end
V
cat > "$R/tests/refused.json" <<J
{"flow": "$R/flows/order.vjs", "input": {"id": 1}, "expect_error": "id: a number, and a text is expected; qty: missing; lines: missing"}
J

nats-server -js -sd "$S/js" -a 127.0.0.1 -p $PORT >/dev/null 2>&1 & NP=$!
wait_for 20 nats -s $URL account info || { echo "no nats-server" >&2; exit 1; }
env NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$HP VEJAS_APPROVAL_TOKEN=appr-$$ \
  "$BIN" > "$S/rt.log" 2>&1 & RT=$!
wait_for 30 curl -sf -o /dev/null "$H/readyz" || { tail -5 "$S/rt.log"; exit 1; }
nats -s $URL sub 'vx.sh.>' --raw > "$S/out" 2>/dev/null & SUB=$!
sees(){ nats -s $URL pub vx.sh.probe '{"probe":true}' > /dev/null 2>&1; grep -q probe "$S/out"; }
wait_for 20 sees || ko "no subscriber on the flows' subjects"
pub(){ nats -s $URL pub "$1" "$2" > /dev/null 2>&1; }

# get KEY...: one value of the JSON on stdin
get(){ python3 -c '
import json, sys
v = json.load(sys.stdin)
for key in sys.argv[1:]:
    v = v[int(key)] if isinstance(v, list) else v[key]
print(v if isinstance(v, str) else json.dumps(v))' "$@" 2>/dev/null; }
# mcp TOOL ARGUMENTS: the text of the result, then `error` when it is one
mcp(){ curl -s -m 30 -H 'Content-Type: application/json' -H "Authorization: Bearer appr-$$" -H "X-Approval-Token: appr-$$" \
  -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"$1\",\"arguments\":$2}}" "$H/mcp" \
  | python3 -c '
import json, sys
r = json.load(sys.stdin)["result"]
print(r["content"][0]["text"])
if r.get("isError"): print("error")'; }
letters(){ curl -s -m 5 "$H/dlq"; }
dead(){ letters | grep -q "$1"; }

echo "-- a message"
pub vx.sh.in '{"id":"a1","qty":2,"lines":[{"sku":"x"}],"more":true}'
wait_for 20 grep -q '"id":"o-a1"' "$S/out" && ok "what has the shape is run, a name more passes" || ko "the good message gave nothing"
pub vx.sh.in '{"id":"a2","qty":"s3cr3t-7421","lines":[{"sku":"x"},{"skuu":"y"}]}'
wait_for 20 dead 'lines\[1\].sku' && ok "what has not the shape is a dead letter" || ko "no dead letter: $(letters)"
WHY="qty: a text, and an integer is expected; lines[1].sku: missing (the document has skuu)"
letters | matches -F "what came is not what this flow takes: $WHY" && ok "its error holds every reason" || ko "its error: $(letters)"
[ "$(letters | get dead_letters 0 attempts)" = 1 ] && ok "at its first delivery" || ko "attempts: $(letters)"
! grep -q s3cr3t "$S/rt.log" && ! letters | get dead_letters 0 error | matches -F s3cr3t && ok "no reason holds a value" || ko "a value is said"
! grep -q '"id":"o-a2"' "$S/out" && ok "and no statement of it ran" || ko "the refused message was run"

echo "-- a service"
pub vx.sh.price '{"qty":"7421"}'
wait_for 20 grep -q '"why":"invoke price: qty: a text, and an integer is expected"' "$S/out" \
  && ok "checks its arguments, and a catch takes the failure" || ko "the service: $(grep price "$S/out")"

echo "-- what does not load"
# refused FLOW SENTENCE: `check` refuses the project that holds FLOW alone
refused(){
  mkdir -p "$S/bad/flows"; printf '%b\n' "$1" > "$S/bad/flows/bad.vjs"
  ! VEJAS_ROOT="$S/bad" "$BIN" check "$S/bad" > "$S/check" 2>&1 && matches -F "$2" < "$S/check"
}
refused 'source "vx.sh.no"\nemit "vx.sh.out", {note?: 1}' '`note?:` says that a name may be missing, which only a model says' \
  && ok "name?: outside a model" || ko "$(cat "$S/check")"
refused 'api "GET /sh/none"\nEVENT = {id: "string"}\nrespond 200, {}' 'EVENT is the shape of a body, and a GET has none' \
  && ok "EVENT on a GET" || ko "$(cat "$S/check")"

echo "-- what is not JSON"
pub vx.sh.raw 'id=42'
wait_for 20 grep -q '"text":"id=42"' "$S/out" && ok "is given unchecked to a flow that reads unreadable" || ko "the text was not taken"
pub vx.sh.raw '{"unreadable":{"error":"e","text":"t","base64":null}}'
wait_for 20 dead 'flow:raw' && ok "a document of that form is JSON, and checked" || ko "the forged document passed: $(cat "$S/out")"

echo "-- an api request"
post(){ curl -s -m 10 -o "$S/answer" -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d "$1" "$H/api/sh/orders"; }
[ "$(post '{"id":"a","qty":1.0,"lines":[]}')" = 200 ] && ok "the shape is answered 200" || ko "$(cat "$S/answer")"
[ "$(post '{"id":"a","qty":1.5,"lines":[{"sku":7421}]}')" = 400 ] && ok "another is answered 400" || ko "$(cat "$S/answer")"
[ "$(get error < "$S/answer")" = "the body is not what this flow takes" ] \
  && [ "$(get problems 0 at < "$S/answer")" = qty ] && [ "$(get problems 1 at < "$S/answer")" = 'lines[0].sku' ] \
  && [ "$(get problems 1 why < "$S/answer")" = "a number, and a text is expected" ] \
  && ok "with each reason and its place" || ko "$(cat "$S/answer")"
[ "$(post '')" = 400 ] && ok "no body is no document" || ko "$(cat "$S/answer")"

echo "-- a tool"
got=$(mcp flow_quote '{"id":"a","qty":3}')
echo "$got" | matches -F '"qty":3' && ! echo "$got" | matches -x error && ok "the shape is answered" || ko "$got"
got=$(mcp flow_quote '{"qty":"3"}')
echo "$got" | matches -F 'id: missing; qty: a text, and an integer is expected' && echo "$got" | matches -x error \
  && ok "another is a failed call with the reasons" || ko "$got"
got=$(mcp flow_close '{"id":"a"}')
echo "$got" | matches -F 'qty: missing' && echo "$got" | matches -x error && ok "a tool that acts refuses it too" || ko "$got"
queued(){ curl -s -H "Authorization: Bearer appr-$$" "$H/proposals" | get proposals | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))'; }
[ "$(queued)" = 0 ] && ok "and nothing waits for a person" || ko "queued: $(queued)"
got=$(mcp flow_close '{"id":"a","qty":1}')
[ "$(queued)" = 1 ] && ok "while the shape waits" || ko "$got"

echo "-- the shown runs"
REASON='qty: a text, and an integer is expected'
BAD='{"id":"b","qty":"7421","lines":[]}'
mcp vejas_run_flow "{\"file\":\"flows/order.vjs\",\"input\":$BAD}" | matches -F "$REASON" && ok "vejas_run_flow" || ko "vejas_run_flow"
mcp vejas_preview '{"file":"flows/order.vjs"}' | matches -F "$REASON" && ok "preview of the fixture" || ko "preview"
VEJAS_ROOT="$R" "$BIN" vjs-test "$R/tests" > "$S/golden" 2>&1 && ok "a golden case" || ko "$(cat "$S/golden")"
got=$(mcp vejas_replay_literal '{"file":"flows/order.vjs","name":"PREFIX","value":"p-"}')
echo "$got" | matches -F 'lines[1].sku: missing' && echo "$got" | matches -F 'p-a1' && ok "a replayed literal" || ko "$got"
STRICT=$(sed 's/note?: "string"/note: "string"/' "$R/flows/order.vjs" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')
got=$(mcp vejas_time_travel "{\"file\":\"flows/order.vjs\",\"candidate\":$STRICT}")
echo "$got" | matches -F 'note: missing' && echo "$got" | matches -F 'lines[1].sku: missing' && ok "time travel, both sides" || ko "$got"
mcp vejas_canary_start "{\"file\":\"flows/order.vjs\",\"candidate\":$STRICT}" > "$S/canary"
seen(){ pub vx.sh.in '{"id":"c","qty":1,"lines":[]}'; mcp vejas_canary_status '{"file":"flows/order.vjs"}' | grep -q 'note: missing'; }
wait_for 30 seen && ok "a canary" || ko "$(cat "$S/canary") $(mcp vejas_canary_status '{"file":"flows/order.vjs"}')"
mcp vejas_canary_stop '{"file":"flows/order.vjs"}' > /dev/null

echo "-- what is generated"
curl -s -m 10 -H "Authorization: Bearer appr-$$" "$H/api/openapi.json" > "$S/openapi"
schema(){ get paths /sh/orders post "$@" < "$S/openapi"; }
[ "$(schema requestBody content application/json schema required)" = '["id", "qty", "lines"]' ] \
  && [ "$(schema requestBody content application/json schema properties qty type)" = integer ] \
  && [ "$(schema requestBody content application/json schema properties note nullable)" = true ] \
  && ok "OpenAPI: the request" || ko "$(schema requestBody)"
[ "$(schema responses 200 content application/json schema properties lines items properties sku type)" = string ] \
  && [ "$(schema responses 200 content application/json schema properties at format)" = date-time ] \
  && ok "OpenAPI: the answer, in full" || ko "$(schema responses 200)"
curl -s -m 10 -H 'Content-Type: application/json' -H "Authorization: Bearer appr-$$" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' "$H/mcp" > "$S/tools"
python3 - "$S/tools" <<'PY' && ok "tools/list: the arguments" || ko "tools/list"
import json, sys
tools = {t["name"]: t["inputSchema"] for t in json.load(open(sys.argv[1]))["result"]["tools"]}
quote = tools["flow_quote"]
assert quote["type"] == "object" and quote["required"] == ["id", "qty"], quote
assert quote["properties"]["note"] == {"type": ["string", "null"]}, quote
PY

echo "-- a replay after the model was corrected"
sed -i 's/qty: "integer"/qty: "any"/; s/lines: \[{sku: "string"}\]/lines: [{sku?: "string"}]/' "$R/flows/order.vjs"
curl -s -m 10 -X POST -H "Authorization: Bearer appr-$$" -H "X-Approval-Token: appr-$$" "$H/reload" > /dev/null
curl -s -m 10 -X POST -H "Authorization: Bearer appr-$$" -H "X-Approval-Token: appr-$$" -d '{"unit":"flow:order"}' "$H/dlq/replay" > "$S/replay"
wait_for 30 grep -q '"id":"o-a2"' "$S/out" && ok "the letter is run by the model as it is now" || ko "$(cat "$S/replay") $(letters)"

[ $fail = 0 ] && echo "shape: all passed" || { echo "shape: FAILED"; tail -20 "$S/rt.log"; }
exit $fail
