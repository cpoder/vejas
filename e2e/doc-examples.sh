#!/bin/bash
# The documented API surface, executed against master (ADR-0029 R7: a guide
# whose commands silently diverge from the code is trust erosion in slow
# motion). Each block below guards a docs page — the assertion mirrors what
# the page SHOWS, so a behavior change that invalidates the docs fails CI
# with the page named. Not a feature test suite: the feature suites live in
# e2e/transport, e2e/admission, core tests. This checks the CONTRACT the
# docs promise.
#   e2e/doc-examples.sh            (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="$PWD/core/target/release/vejas-runtime"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
ports_free 4270 8740 8742 8787 8789 8790 || exit 1
S=$(mktemp -d); R=$(mktemp -d)
SYS=""
trap 'kill $RT $NP $SYS 2>/dev/null; wait $RT $NP $SYS 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
say() { echo "── $1"; }
ko() { echo "  ✗ $1 (docs page: $2)"; fail=1; }
ok() { echo "  ✓ $1"; }

mkdir -p "$R/flows" "$R/connectors" "$R/tests/vjs" "$R/detects"
# the detect examples and the batch flow, taken from concepts/detects.md as they are
python3 - docs/book/src/concepts/detects.md "$R" <<'PY'
import re, sys, textwrap
book = open(sys.argv[1]).read()
for lang, block in re.findall(r"^  ```(vpl|vjs)\n(.*?)^  ```", book, re.M | re.S):
    block = textwrap.dedent(block)
    name = re.match(r"# (?:flow: (\w+)|(detects/\w+\.vpl))", block)
    path = name.group(2) or f"flows/{name.group(1)}.vjs"
    open(f"{sys.argv[2]}/{path}", "w").write(block)
PY
# the first-flow example, verbatim from getting-started/first-flow.md
cat > "$R/flows/helpdesk_ticket_alerts.vjs" << 'VJS'
# flow: helpdesk_ticket_alerts
source "vx.helpdesk.tickets"

SEVERITY_CODES = {"critique": "P1", "haute": "P2"}
ALERT_LEVELS = ["P1", "P2"]

code = SEVERITY_CODES[priority] ?? "P3"
email = lower(requester?.email)

if code in ALERT_LEVELS:
    emit "vx.slack.out", {text: f"[{code}] {subject} — {email}"}
end
VJS
# the sync API example, from guides/expose-an-api.md
cat > "$R/flows/order_status.vjs" << 'VJS'
# flow: order_status
api "GET /orders/{id}"
API_RESPONSE = {id: "string", status: "string"}

respond 200, {id: id, status: "shipped"}
VJS
# a body with a shape, from guides/expose-an-api.md
cat > "$R/flows/order_checked.vjs" << 'VJS'
# flow: order_checked
api "POST /checked-orders"
EVENT = {customer: "string", total: "number", note?: "string"}

respond 201, {customer: customer, total: total}
VJS
# what a flow takes, from concepts/flows.md
cat > "$R/flows/order_in.vjs" << 'VJS'
# flow: order_in
source "vx.orders.in"
EVENT = {id: "string", qty: "integer", note?: "string", lines: [{sku: "string"}]}

emit "vx.orders.checked", {id: id, qty: qty}
VJS
# the async ingestion example, from guides/expose-an-api.md
printf '# connector: orders_webhook\ndriver "http-in"\nPORT = 8787\n' > "$R/connectors/orders_webhook.vjs"
# service composition example, from concepts/composition.md
mkdir -p "$R/services"
printf '# service: format_alert\nalert_text = f"[{sev}] {subj} - {lower(email)}"\n' > "$R/services/format_alert.vjs"
cat > "$R/flows/compose_demo.vjs" << 'VJS'
# flow: compose_demo
source "vx.compose.in"
code = "P1"
invoke format_alert(sev: code, subj: subject, email: requester.email)
emit "vx.compose.out", {text: alert_text}
VJS

# the examples of guides/files-and-documents.md that reach a system, as the
# page writes them but for the system's address: this one takes what the sink
# posts, and answers the service in ISO-8859-1
mkdir -p "$R/services"
python3 - docs/book/src/guides/files-and-documents.md "$R" <<'PY'
import re, sys
book = open(sys.argv[1], encoding="utf-8").read()
for block in re.findall(r"^```(?:vjs)?\n(# (?:flow|connector|service): .*?)^```", book, re.M | re.S):
    kind, name = re.match(r"# (\w+): (\w+)", block).groups()
    block = block.replace("https://erp.example", "http://127.0.0.1:8790")
    open(f"{sys.argv[2]}/{kind}s/{name}.vjs", "w", encoding="utf-8").write(block)
PY
cat > "$S/erp.py" <<'PY'
import hmac, http.server, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/signed":
            # the partner of "Signing a request": the signature of what came
            want = hmac.new(b"k3y-of-the-example", body, "sha256").hexdigest()
            got = self.headers.get("X-Signature", "")
            open(sys.argv[2], "w").write("checked" if hmac.compare_digest(got, want) else f"refused {got!r} for {body!r}")
            return self.answer(b"", "text/plain")
        open(sys.argv[1], "wb").write(self.headers["Content-Type"].encode() + b"|" + body)
        self.answer(b"", "text/plain")
    def do_GET(self):
        self.answer("<invoice><customer>Éléonore</customer></invoice>".encode("latin-1"), "text/xml; charset=ISO-8859-1")
    def answer(self, body, kind):
        self.send_response(200); self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", 8790), H).serve_forever()
PY
python3 "$S/erp.py" "$S/posted" "$S/signed" & SYS=$!

nats-server -js -sd "$S" -a 127.0.0.1 -p 4270 > /dev/null 2>&1 &
NP=$!
sleep 0.5
# a root written from the folder it starts in, as getting-started/install.md does
cd "$(dirname "$R")" || exit 1
NATS_URL=nats://127.0.0.1:4270 VEJAS_ROOT="./$(basename "$R")" \
  VEJAS_HTTP_ADDR=127.0.0.1:8740 "$BIN" > "$S/rt.log" 2>&1 &
RT=$!
cd "$OLDPWD" || exit 1
until curl -sf -o /dev/null http://127.0.0.1:8740/healthz; do sleep 0.1; done
# the http-in connector binds its port AFTER the runtime is healthy — poll the
# webhook itself, not just healthz (a 202 warmup proves it is listening)
for _ in $(seq 100); do
  [ "$(curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:8787/ingest/__warmup -d '{}')" = "202" ] && break
  sleep 0.1
done

say "guides/expose-an-api — sync API flow"
BODY=$(curl -sf http://127.0.0.1:8740/api/orders/42)
echo "$BODY" | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["id"]=="42" and d["status"]=="shipped", d' \
  && ok "GET /api/orders/{id} answers the flow's respond" \
  || ko "sync api flow response" "guides/expose-an-api.md"
curl -sf http://127.0.0.1:8740/api/openapi.json | matches '"/orders/{id}"' \
  && ok "route present in openapi.json" \
  || ko "openapi.json misses the documented route" "guides/expose-an-api.md"

say "guides/expose-an-api — a body with a shape"
BODY=$(curl -s -w ' %{http_code}' -X POST -d '{"total":"12"}' http://127.0.0.1:8740/api/checked-orders)
[ "$BODY" = '{"error":"the body is not what this flow takes","problems":[{"at":"customer","why":"missing"},{"at":"total","why":"a text, and a number is expected"}]} 400' ] \
  && ok "a body of another shape gets 400 with each reason, as the guide shows" \
  || ko "shape of a body ($BODY)" "guides/expose-an-api.md"

say "concepts/flows — what a flow takes"
nats -s nats://127.0.0.1:4270 pub vx.orders.in '{"id":"a","qty":"2"}' > /dev/null 2>&1
WHY='what came is not what this flow takes: qty: a text, and an integer is expected; lines: missing'
for _ in $(seq 100); do curl -s http://127.0.0.1:8740/dlq | matches 'what came' && break; sleep 0.1; done
curl -s http://127.0.0.1:8740/dlq | matches -F "$WHY" \
  && ok "a message of another shape is a dead letter with the sentence of the page" \
  || ko "dead letter of a shape ($(curl -s http://127.0.0.1:8740/dlq))" "concepts/flows.md"

say "guides/expose-an-api — async ingestion (202 after pub-ack)"
( timeout 10 nats -s nats://127.0.0.1:4270 sub vx.helpdesk.tickets --count=1 --raw > "$S/ing" 2>/dev/null ) &
CAP=$!
sleep 0.5
CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://127.0.0.1:8787/ingest/helpdesk.tickets \
  -d '{"priority":"inconnue","subject":"SAP down","requester":{"email":"Jane@ACME.com"}}')
wait $CAP 2>/dev/null
[ "$CODE" = "202" ] && [ -s "$S/ing" ] \
  && ok "POST /ingest → 202 and the event is on the bus" \
  || ko "ingest contract (got HTTP $CODE)" "guides/expose-an-api.md + getting-started/first-flow.md"

say "getting-started/first-flow — the flow transforms as documented"
# match by CONTENT, not by position — other emits may share the subject
( timeout 10 nats -s nats://127.0.0.1:4270 sub vx.slack.out --count=5 --raw > "$S/alert" 2>/dev/null ) &
CAP=$!
sleep 0.5
curl -sf -o /dev/null -X POST http://127.0.0.1:8787/ingest/helpdesk.tickets \
  -d '{"priority":"haute","subject":"Printer on fire","requester":{"email":"Bob@ACME.com"}}'
for _ in $(seq 40); do grep -q 'Printer on fire' "$S/alert" 2>/dev/null && break; sleep 0.25; done
kill $CAP 2>/dev/null
grep -q '\[P2\] Printer on fire — bob@acme.com' "$S/alert" \
  && ok "transcoding + lower() + f-string emit as shown" \
  || ko "first-flow emit differs from the docs ($(cat "$S/alert" 2>/dev/null))" "getting-started/first-flow.md"

say "concepts/detects — an alert's event_type, a source's own, and a batch"
( timeout 10 nats -s nats://127.0.0.1:4270 sub vx.pages --count=1 --raw > "$S/pages" 2>/dev/null ) &
PCAP=$!
( timeout 10 nats -s nats://127.0.0.1:4270 sub vx.ids --count=1 --raw > "$S/ids" 2>/dev/null ) &
ICAP=$!
( timeout 10 nats -s nats://127.0.0.1:4270 sub vx.sysmon.proc --count=2 --raw > "$S/each" 2>/dev/null ) &
ECAP=$!
sleep 0.5
for _ in 1 2; do nats -s nats://127.0.0.1:4270 pub vx.auth '{"host":"h1","status":"failure"}' > /dev/null 2>&1; done
nats -s nats://127.0.0.1:4270 pub vx.suricata '{"event_type":"alert","src_ip":"10.0.0.9"}' > /dev/null 2>&1
nats -s nats://127.0.0.1:4270 pub vx.forwarder '[{"host":"h2"},{"host":"h3"}]' > /dev/null 2>&1
wait $PCAP $ICAP $ECAP 2>/dev/null
matches '"rule":"page"' < "$S/pages" \
  && ok "a rule on another rule's alerts sees them under the stream's name" \
  || ko "a detect of a detect" "concepts/detects.md"
matches '"rule":"ids"' < "$S/ids" \
  && ok "an event that carries its own event_type is read under that name" \
  || ko "a source's event_type" "concepts/detects.md"
[ "$(grep -c '"host"' "$S/each")" = "2" ] \
  && ok "the batch flow emits one message an event" \
  || ko "the batch flow" "concepts/detects.md"

say "getting-started/install — a relative VEJAS_ROOT"
SHOWN=$(curl -sf http://127.0.0.1:8740/surface | python3 -c '
import json,sys
def walk(v):
    if isinstance(v, dict): v = list(v.values())
    if isinstance(v, list): return next(filter(None, map(walk, v)), None)
    return v if isinstance(v, str) and v.endswith("helpdesk_ticket_alerts.vjs") else None
print(walk(json.load(sys.stdin)))')
curl -sf -o /dev/null -X POST http://127.0.0.1:8740/surface/set -H 'content-type: application/json' \
  -d "{\"file\":\"$SHOWN\",\"name\":\"ALERT_LEVELS\",\"key\":\"-\",\"value\":[\"P1\",\"P2\"]}" \
  && ok "the path /surface shows is one /surface/set takes ($SHOWN)" \
  || ko "a shown path is refused ($SHOWN)" "getting-started/install.md"

say "guides/rules-view — /surface and /rules shapes"
curl -sf "http://127.0.0.1:8740/surface" | python3 -c '
import json,sys; d=json.load(sys.stdin); s=json.dumps(d)
assert "SEVERITY_CODES" in s and "critique" in s, "documented literal missing"' \
  && ok "/surface lists the editable table" \
  || ko "/surface shape" "guides/rules-view.md"
curl -sf "http://127.0.0.1:8740/rules?file=flows/helpdesk_ticket_alerts.vjs" | python3 -c '
import json,sys; d=json.load(sys.stdin)
rs=d.get("rules",[]); assert rs, "no rules projected"
assert any("ALERT_LEVELS" in json.dumps(r) for r in rs), rs' \
  && ok "/rules projects the documented condition" \
  || ko "/rules shape" "guides/rules-view.md"

say "concepts/composition — invoke merges the service output into the caller"
( timeout 10 nats -s nats://127.0.0.1:4270 sub vx.compose.out --count=1 --raw 2>/dev/null > "$S/compose" ) &
CCAP=$!
sleep 0.5
nats -s nats://127.0.0.1:4270 pub vx.compose.in '{"subject":"SAP down","requester":{"email":"Jane@ACME.com"}}' > /dev/null 2>&1
wait $CCAP 2>/dev/null
grep -q '\[P1\] SAP down - jane@acme.com' "$S/compose" \
  && ok "invoke merged the service's alert_text into the caller's emit" \
  || ko "service composition (got: $(cat "$S/compose" 2>/dev/null))" "concepts/composition.md"

say "guides/change-safely — /surface/set edits one literal"
curl -sf -o /dev/null -X POST http://127.0.0.1:8740/surface/set -H 'content-type: application/json' \
  -d '{"file":"flows/helpdesk_ticket_alerts.vjs","name":"SEVERITY_CODES","key":"haute","value":"P1"}' \
  && grep -q '"haute": "P1"' "$R/flows/helpdesk_ticket_alerts.vjs" \
  && ok "editing an existing key lands span-exact in the file" \
  || ko "/surface/set edit" "guides/change-safely.md + concepts/business-surface.md"
# Adding a NEW key to an existing table is a data extension (N1) — the demo
# gesture ("bloquante" → P1), no agent needed. It inserts span-exact and parses.
curl -sf -o /dev/null -X POST http://127.0.0.1:8740/surface/set -H 'content-type: application/json' \
  -d '{"file":"flows/helpdesk_ticket_alerts.vjs","name":"SEVERITY_CODES","key":"bloquante","value":"P1"}' \
  && grep -q '"bloquante": "P1"' "$R/flows/helpdesk_ticket_alerts.vjs" \
  && ok "adding a new table row lands span-exact in the file" \
  || ko "/surface/set add-key" "guides/rules-view.md + concepts/business-surface.md"

say "guides/observability — /metrics, /events, /healthz"
M=$(curl -sf http://127.0.0.1:8740/metrics)
echo "$M" | matches '^vejas_up 1' && echo "$M" | matches 'vejas_units' \
  && ok "/metrics carries the documented gauges" \
  || ko "/metrics lines" "guides/observability.md"
curl -sf http://127.0.0.1:8740/events | python3 -c 'import json,sys; json.load(sys.stdin)' \
  && ok "/events answers JSON" || ko "/events" "guides/observability.md"

say "guides/expose-an-api — ALLOW locks the ingest port (ADR-0029 F2)"
# a scoped http-in on its own port: in-list 202, out-of-list 403
cat > "$R/connectors/scoped_in.vjs" << 'VJS'
driver "http-in"
PORT = 8789
ALLOW = ["orders"]
VJS
curl -sf -o /dev/null -X POST http://127.0.0.1:8740/reload 2>/dev/null || true
for _ in $(seq 60); do
  IN=$(curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:8789/ingest/orders.created -d '{}')
  [ "$IN" = "202" ] && break; sleep 0.2
done
OUT=$(curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:8789/ingest/slack.out -d '{}')
{ [ "$IN" = "202" ] && [ "$OUT" = "403" ]; } \
  && ok "ALLOW: in-list 202, out-of-list 403" \
  || ko "ALLOW gate (in=$IN out=$OUT)" "guides/expose-an-api.md"

say "guides/dlq-replay — the DLQ surface answers"
curl -sf http://127.0.0.1:8740/dlq | python3 -c 'import json,sys; json.load(sys.stdin)' \
  && ok "GET /dlq answers JSON" || ko "GET /dlq" "guides/dlq-replay.md"

say "guides/governed-mode — refusal, propose, 401, approve (fresh runtime)"
kill $RT 2>/dev/null; wait $RT 2>/dev/null
NATS_URL=nats://127.0.0.1:4270 VEJAS_ROOT="$R" VEJAS_REQUIRE_APPROVAL=1 VEJAS_TOKEN=operatoronly \
  VEJAS_APPROVAL_TOKEN=humansonly VEJAS_AGENT_TOKEN=agentonly VEJAS_HTTP_ADDR=127.0.0.1:8742 \
  VEJAS_SECRET_PARTNER_SIGNING_KEY=k3y-of-the-example "$BIN" > "$S/rt2.log" 2>&1 &
RT=$!
until curl -sf -o /dev/null http://127.0.0.1:8742/healthz; do sleep 0.1; done
sleep 1
R1=$(curl -s -X POST http://127.0.0.1:8742/surface/set -H 'content-type: application/json' -H 'Authorization: Bearer operatoronly' \
  -d '{"file":"flows/helpdesk_ticket_alerts.vjs","name":"SEVERITY_CODES","key":"critique","value":"P0"}')
echo "$R1" | matches "approval required" \
  && ok "direct write refused didactically" \
  || ko "governed refusal wording ($R1)" "guides/governed-mode.md"
CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST http://127.0.0.1:8742/surface/set -H 'content-type: application/json' \
  -H 'Authorization: Bearer agentonly' -d '{}')
[ "$CODE" = "403" ] && ok "the agent's credential opens /mcp only → 403" || ko "the agent's credential on a write → $CODE" "guides/governed-mode.md"
PROP=$(curl -s -X POST http://127.0.0.1:8742/mcp -H 'content-type: application/json' -H 'Authorization: Bearer agentonly' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"vejas_propose","arguments":{"kind":"set_literal","payload":{"file":"flows/helpdesk_ticket_alerts.vjs","name":"SEVERITY_CODES","key":"critique","value":"P0"}}}}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["result"]["content"][0]["text"])')
PID=$(printf '%s' "$PROP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
[ -n "$PID" ] && ok "vejas_propose returns a pending proposal" || ko "vejas_propose" "guides/governed-mode.md"
# the queue is read with a credential in governed mode; the proposal shows the
# change it makes, and the approval names it by its SHA-256
CODE=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:8742/proposals)
[ "$CODE" = "401" ] && ok "GET /proposals without a credential → 401" || ko "GET /proposals without a credential → $CODE" "guides/governed-mode.md"
SHA=$(curl -s -H "X-Approval-Token: humansonly" http://127.0.0.1:8742/proposals | python3 -c 'import json,sys
p = next(p for p in json.load(sys.stdin)["proposals"] if p["id"] == sys.argv[1])
print(p["change"]["sha256"] if any(l[0] == "+" and "P0" in "".join(x or "" for x in l[1]) for l in p["change"]["lines"]) else "")' "$PID")
[ -n "$SHA" ] && ok "GET /proposals shows the change, with its SHA-256" || ko "the proposal's change" "guides/governed-mode.md"
CODE=$(curl -s -o /dev/null -w "%{http_code}" -X POST "http://127.0.0.1:8742/proposals/$PID/approve")
[ "$CODE" = "401" ] && ok "approve without token → 401" || ko "approve sans token → $CODE" "guides/governed-mode.md"
curl -sf -o /dev/null -X POST "http://127.0.0.1:8742/proposals/$PID/approve" -H "X-Approval-Token: humansonly" \
  -H 'content-type: application/json' -d "{\"diff_sha256\":\"$SHA\"}" \
  && sleep 1 && grep -q '"critique": "P0"' "$R/flows/helpdesk_ticket_alerts.vjs" \
  && ok "approve with X-Approval-Token and the change's SHA-256 applies the change" \
  || ko "approve+apply" "guides/governed-mode.md"

say "guides/dates-and-amounts — each recipe prints what the page shows"
# a recipe is an event, a flow and what vjs-run prints for the two
NATS_URL=nats://127.0.0.1:4270 timeout 60 python3 - docs/book/src/guides/dates-and-amounts.md "$BIN" "$S" <<'PY' \
  && ok "the recipes' flows print what the page shows" \
  || ko "a recipe differs from what it prints" "guides/dates-and-amounts.md"
import re, subprocess, sys
page, binary, at = sys.argv[1], sys.argv[2], sys.argv[3]
book = open(page, encoding="utf-8").read()
recipes = re.findall(r"^```json\n(.*?)^```\n\n```vjs\n(.*?)^```\n\n```text\n(.*?)^```", book, re.M | re.S)
wrong = 0 if recipes and len(recipes) == book.count("```vjs\n") else 1
# the instant the page says its recipes that read received() were run with
came = re.search(r"read `received\(\)` were run with\s+`([^`]+)`", book)
for event, flow, shown in recipes:
    for name, text in (("recipe.vjs", flow), ("recipe.json", event)):
        open(f"{at}/{name}", "w", encoding="utf-8").write(text)
    instant = [came.group(1)] if came and "received()" in flow else []
    run = subprocess.run([binary, "vjs-run", f"{at}/recipe.vjs", f"{at}/recipe.json", *instant],
                         capture_output=True, encoding="utf-8", timeout=20)
    if run.stdout != shown:
        print(flow.splitlines()[0], "printed", run.stdout or run.stderr)
        wrong = 1
sys.exit(wrong)
PY

say "guides/files-and-documents — each example does what the page shows"
NATS_URL=nats://127.0.0.1:4270 timeout 60 python3 - docs/book/src/guides/files-and-documents.md "$BIN" "$S" <<'PY' \
  && ok "the flows on the page print what it shows" \
  || ko "an example differs from what it prints" "guides/files-and-documents.md"
import os, re, subprocess, sys
page, binary, at = sys.argv[1], sys.argv[2], sys.argv[3]
book = open(page, encoding="utf-8").read()
shown = re.findall(r"^```json\n(.*?)^```\n\n```vjs\n(.*?)^```\n\n```text\n(.*?)^```", book, re.M | re.S)
# seven flows that print, and the manifest of a sink
wrong = 0 if len(shown) == 7 and book.count("```vjs\n") == 8 else 1
key = dict(os.environ, VEJAS_SECRET_PARTNER_SIGNING_KEY="k3y-of-the-example")
for event, flow, printed in shown:
    for name, text in (("shown.vjs", flow), ("shown.json", event)):
        open(f"{at}/{name}", "w", encoding="utf-8").write(text)
    run = subprocess.run([binary, "vjs-run", f"{at}/shown.vjs", f"{at}/shown.json"], capture_output=True, encoding="utf-8", timeout=20, env=key)
    if run.stdout != printed:
        print(flow.splitlines()[0], "printed", run.stdout or run.stderr)
        wrong = 1
sys.exit(wrong)
PY
curl -sf -o /dev/null -X POST http://127.0.0.1:8742/reload -H 'Authorization: Bearer operatoronly' 2>/dev/null || true
for _ in $(seq 40); do
  nats -s nats://127.0.0.1:4270 pub vx.shop.orders '{"orders":[{"id":"A-1","customer":"Éléonore","total":12}]}' > /dev/null 2>&1
  sleep 0.5; [ -s "$S/posted" ] && break
done
printf 'text/csv; charset=windows-1252|id;customer;total\r\nA-1;\xc9l\xe9onore;12.00 \x80\r\n' | cmp -s - "$S/posted" \
  && ok "the sink posts the bytes in windows-1252 under its type" \
  || ko "the file that the sink posted: $(od -c "$S/posted" 2>/dev/null)" "guides/files-and-documents.md"
curl -s -D "$S/head" -o "$S/csv" -H 'Authorization: Bearer operatoronly' http://127.0.0.1:8742/api/invoices/7/csv
{ matches -i '^content-type: text/csv; charset=utf-8' < "$S/head" && printf 'id;customer\r\n7;Éléonore\r\n' | cmp -s - "$S/csv"; } \
  && ok "the api flow answers the CSV made from the Latin-1 XML" \
  || ko "the CSV answered: $(cat "$S/head" "$S/csv")" "guides/files-and-documents.md"
for _ in $(seq 40); do
  nats -s nats://127.0.0.1:4270 pub vx.shop.signed '{"id":"A-1","total":12.5}' > /dev/null 2>&1
  sleep 0.5; [ -s "$S/signed" ] && break
done
[ "$(cat "$S/signed" 2>/dev/null)" = "checked" ] \
  && ok "the partner finds the signature of the body it received" \
  || ko "the signed request: $(cat "$S/signed" 2>/dev/null)" "guides/files-and-documents.md"

[ $fail -eq 0 ] && echo "ALL DOCUMENTED CONTRACTS HOLD" || echo "DOC/CODE DIVERGENCE — fix the docs or the code WITH the change"
exit $fail
