#!/bin/bash
# What a message carries beside its body (ADR-0042, ADR-0043), where it could
# leak or be lost, end to end through NATS:
#   - a dead letter shows what it carried masked, on GET /dlq and in
#     vejas_dlq, and a public runtime shows none of its headers; the trace
#     record masks a header by its name;
#   - http-out takes no credential header from a message unless its manifest
#     names it, a URL's user and password are its Authorization, and a value
#     HTTP cannot carry is a dead letter at once;
#   - the load check reads a service's emits and a sink's default subject, an
#     `api` flow it refuses answers 503, and an empty headers doc sets nothing;
#   - a shown run lists each emit's options and reads the envelope it is
#     given, never an event field of that name;
#   - http-in's request headers are the request's: a relay sends what it sent
#     before they went on the bus, they give way to a body that needs the
#     room, and a body too large alone is answered 413.
#   e2e/emit-carriage.sh                      (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; HOOKP=""
trap 'kill $RT $NP $HOOKP 2>/dev/null; wait $RT $NP $HOOKP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

PORT=4296; URL=nats://127.0.0.1:$PORT; H="http://127.0.0.1:8766"
HOOK=18801; IN=18802
ports_free "$PORT" 8766 "$HOOK" "$IN" || exit 1
mkdir -p "$R/flows/fixtures" "$R/connectors" "$R/services"

# a webhook that keeps what it got, one JSON line a request
python3 -c '
import http.server, json, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        with open(sys.argv[2], "a") as f:
            f.write(json.dumps({"path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()}, "body": body.decode()}) + "\n")
        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()
    def log_message(self, *a): pass
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
' $HOOK "$S/hook.jsonl" & HOOKP=$!

nats_start(){ # extra nats-server arguments
  nats-server -js -sd "$S/n" -a 127.0.0.1 -p $PORT "$@" > "$S/nats.log" 2>&1 & NP=$!
  for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && return 0; sleep 0.1; done
  return 1
}
start(){ # env assignments
  env NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:8766 "$@" "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 1 200); do curl -sf -o /dev/null "$H/healthz" && return 0; sleep 0.1; done
  return 1
}
stop(){ kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""; }
stored(){ nats -s $URL stream subjects VEJAS --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin).get(sys.argv[1], 0))' "$1"; }
running(){ # unit name: its status is running
  for _ in $(seq 1 100); do
    curl -s "$H/topology" | python3 -c 'import json,sys; t=json.load(sys.stdin); u={x["name"]:x for x in t["flows"]+t.get("connectors",[])}; sys.exit(0 if str(u.get(sys.argv[1],{}).get("status")).startswith("running") else 1)' "$1" 2>/dev/null && return 0
    sleep 0.1
  done; return 1
}
letters(){ # how many dead letters GET /dlq lists
  curl -s "$H/dlq" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["dead_letters"]))' 2>/dev/null || echo 0
}
mcp(){ # tool, arguments: the tool's answer, as the JSON it holds
  curl -s -H 'Content-Type: application/json' \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"$1\",\"arguments\":$2}}" "$H/mcp" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["result"]["content"][0]["text"])'
}

# ── the project
cat > "$R/flows/strict.vjs" <<'VJS'
# flow: strict
source "vx.ec.strict"
emit "vx.ec.strict.out", {id: id}
VJS
cat > "$R/flows/call.vjs" <<'VJS'
# flow: call
source "vx.ec.call"
tok = secret("api/token")
emit "vx.ec.api", {id: id}, {key: "cust-1", headers: {Authorization: f"Bearer {tok}", Cookie: f"sid={session_token}", "X-Session-Id": session_token, xApiKey: client_secret, "x-correlation-id": "c-1"}}
VJS
# a command that refuses the message 1 and takes the others
cat > "$R/connectors/failing.vjs" <<'VJS'
# connector: failing
driver "exec-sink"
SUBJECT = "vx.ec.api"
CMD = "! grep -qx '{\"id\":1}'"
DELAY_MS = 100
OPTIONS = "key,headers"
VJS
cat > "$R/flows/relay.vjs" <<'VJS'
# flow: relay
source "vx.ec.in"
emit "vx.ec.out", {id: id}, {headers: envelope.headers}
emit "vx.ec.fwd", {id: id}, {headers: envelope.headers}
VJS
printf '# connector: api\ndriver "http-out"\nSUBJECT = "vx.ec.out"\nURL = "http://svc:manifest-pass@127.0.0.1:%s/plain"\n' $HOOK > "$R/connectors/api.vjs"
printf '# connector: fwd\ndriver "http-out"\nSUBJECT = "vx.ec.fwd"\nURL = "http://127.0.0.1:%s/fwd"\nFORWARD_HEADERS = "Authorization"\n' $HOOK > "$R/connectors/fwd.vjs"
printf '# connector: chat\ndriver "slack-out"\nSUBJECT = "vx.ec.chat"\nWEBHOOK_URL = "http://127.0.0.1:%s/chat"\n' $HOOK > "$R/connectors/chat.vjs"
# no SUBJECT: it reads its driver's, vx.slack.out
printf '# connector: chat2\ndriver "slack-out"\n' > "$R/connectors/chat2.vjs"
printf '# flow: ask\napi "POST /ask"\nemit "vx.ec.chat", {text: "hi"}, {key: id}\nrespond 200, {ok: true}\n' > "$R/flows/ask.vjs"
printf 'emit "vx.ec.chat", {text: "from a service"}, {key: k}\n' > "$R/services/tell.vjs"
printf '# flow: viasvc\nsource "vx.ec.in2"\ninvoke tell(k: id)\n' > "$R/flows/viasvc.vjs"
printf '# flow: dflt\nsource "vx.ec.in5"\nemit "vx.slack.out", {text: "x"}, {key: id}\n' > "$R/flows/dflt.vjs"
printf '# flow: empty\nsource "vx.ec.in3"\nemit "vx.ec.chat", {text: "x"}, {headers: {}}\n' > "$R/flows/empty.vjs"
printf '# flow: show\nsource "vx.ec.in4"\nemit "vx.ec.other", {id: id, k: envelope.key, corr: envelope.headers["x-correlation-id"]}, {key: id, headers: {eventType: "t"}}\n' > "$R/flows/show.vjs"
echo '{"id": "f-1", "envelope": {"key": "from-the-event"}}' > "$R/flows/fixtures/show.json"

nats_start || { echo "nats did not start"; exit 1; }
start VEJAS_SECRET_API_TOKEN=VAULT-TOKEN-XYZ987 VEJAS_ACK_WAIT_SECS=1 || { echo "runtime did not start"; tail -20 "$S/rt.log"; exit 1; }
for unit in flow:strict flow:call flow:relay flow:empty connector:failing connector:api connector:fwd; do
  running $unit || ko "$unit is not running"
done
sleep 1

echo "── a dead letter shows what it carried masked"
TID=4bf92f3577b34da6a3ce929d0e0e4801
nats -s $URL pub vx.ec.strict 'not json at all' -H 'Authorization:Bearer HEADER-S3CRET-111' -H 'x-api-key:APIKEY-222' \
  -H 'x-correlation-id:c-0' > /dev/null 2>&1
nats -s $URL pub vx.ec.call '{"id":1,"session_token":"sess-abc123def","client_secret":"camel-K3Y-555"}' -H "traceparent:00-$TID-00f067aa0ba902b7-01" > /dev/null 2>&1
# the message after the refused one passes: the refused one is a dead letter (ADR-0040)
nats -s $URL pub vx.ec.call '{"id":2,"session_token":"sess-2-abc","client_secret":"camel-2-K3Y"}' > /dev/null 2>&1
for _ in $(seq 1 600); do [ "$(letters)" -ge 2 ] && break; sleep 0.1; done
curl -s "$H/dlq" > "$S/dlq.json"
mcp vejas_dlq '{}' > "$S/mcp-dlq.json"
SECRETS="HEADER-S3CRET-111 APIKEY-222 VAULT-TOKEN-XYZ987 sess-abc123def camel-K3Y-555"
python3 - "$S/dlq.json" "$S/mcp-dlq.json" $SECRETS <<'PY' && ok "GET /dlq and vejas_dlq mask a vault secret, credential names and a camelCase one; the rest stays" || ko "dlq: $(cut -c1-900 "$S/dlq.json")"
import json, sys
dlq, mcp, secrets = open(sys.argv[1]).read(), open(sys.argv[2]).read(), sys.argv[3:]
for text in (dlq, mcp):
    for s in secrets:
        assert s not in text, f"{s} shown"
letters = {l["unit"]: l for l in json.loads(dlq)["dead_letters"]}
assert set(letters) >= {"flow:strict", "connector:failing"}, letters.keys()
strict = letters["flow:strict"]["carried"]["headers"]
assert strict["Authorization"] == "<masked>" and strict["x-api-key"] == "<masked>" and strict["x-correlation-id"] == "c-0", strict
assert letters["connector:failing"]["carried"]["key"] == "cust-1", letters["connector:failing"]
sink = letters["connector:failing"]["carried"]["headers"]
assert sink["x-correlation-id"] == "c-1" and sink["Cookie"] == "<masked>" and sink["X-Session-Id"] == "<masked>", sink
PY
curl -s "$H/traces/$TID" > "$S/trace.json"
python3 - "$S/trace.json" $SECRETS <<'PY' && ok "the trace record masks them by name too: Cookie, X-Session-Id, xApiKey" || ko "trace: $(cut -c1-900 "$S/trace.json")"
import json, sys
text, secrets = open(sys.argv[1]).read(), sys.argv[2:]
for s in secrets:
    assert s not in text, f"{s} in the record"
call = next(h for h in json.loads(text)["hops"] if h["unit"] == "flow:call")
headers = call["emit_options"][0]["headers"]
for name in ("Authorization", "Cookie", "X-Session-Id", "xApiKey"):
    assert headers[name] == "<masked>", (name, headers)
assert headers["x-correlation-id"] == "c-1", headers
PY

echo "── http-out sends a message's headers, never its credentials unless asked"
nats -s $URL pub vx.ec.in '{"id":"a"}' -H 'Authorization:Bearer FORGED-BY-UPSTREAM' \
  -H 'Proxy-Authorization:Basic cHJveHk6cHc=' -H 'Cookie:session=STOLEN' -H 'x-correlation-id:c-2' > /dev/null 2>&1
for _ in $(seq 1 100); do [ "$(grep -c '"path": "/plain"\|"path": "/fwd"' "$S/hook.jsonl" 2>/dev/null)" -ge 2 ] && break; sleep 0.1; done
python3 - "$S/hook.jsonl" <<'PY' && ok "the URL's user and password win, Proxy-Authorization and Cookie stay out, FORWARD_HEADERS lets Authorization through" || ko "hook: $(cat "$S/hook.jsonl" | cut -c1-900)"
import json, sys
got = {r["path"]: r["headers"] for r in map(json.loads, open(sys.argv[1]))}
plain, fwd = got["/plain"], got["/fwd"]
assert plain["authorization"] == "Basic c3ZjOm1hbmlmZXN0LXBhc3M=", plain
assert "proxy-authorization" not in plain and "cookie" not in plain and plain["x-correlation-id"] == "c-2", plain
assert fwd["authorization"] == "Bearer FORGED-BY-UPSTREAM", fwd
assert "proxy-authorization" not in fwd and "cookie" not in fwd and fwd["x-correlation-id"] == "c-2", fwd
PY
for _ in $(seq 1 50); do grep -q 'the header Cookie of the messages on vx.ec.fwd is not sent' "$S/rt.log" && break; sleep 0.1; done
grep -q 'the header Proxy-Authorization of the messages on vx.ec.out is not sent: its name reads as a credential' "$S/rt.log" \
  && grep -q 'the header Authorization of the messages on vx.ec.out is not sent: the sink sets it' "$S/rt.log" \
  && grep -q 'the header Cookie of the messages on vx.ec.fwd is not sent' "$S/rt.log" \
  && ok "each header a sink leaves out is named on the log, with the reason" || ko "log: $(grep 'is not sent' "$S/rt.log" | head -5)"
curl -s "$H/events" > "$S/events.json"
python3 - "$S/events.json" <<'PY' && ok "and on the hop, in /events" || ko "events: $(cut -c1-900 "$S/events.json")"
import json, sys
ev = json.load(open(sys.argv[1]))
ev = ev if isinstance(ev, list) else ev.get("events", [])
said = [e.get("response") or "" for e in ev if e.get("flow") == "connector:api"]
assert any("header Proxy-Authorization" in s and "header Cookie" in s and "header Authorization" in s for s in said), said
PY
BEFORE=$(letters); CALLS=$(wc -l < "$S/hook.jsonl")
nats -s $URL pub vx.ec.in '{"id":"b"}' -H 'X-Customer-Name:Zoé Müller' > /dev/null 2>&1
for _ in $(seq 1 100); do [ "$(letters)" -ge $((BEFORE + 2)) ] && break; sleep 0.1; done
curl -s "$H/dlq" > "$S/dlq2.json"
python3 - "$S/dlq2.json" <<'PY' && ok "a header value HTTP cannot carry is a dead letter at once, with the reason" || ko "dlq: $(cut -c1-900 "$S/dlq2.json")"
import json, sys
letters = [l for l in json.load(open(sys.argv[1]))["dead_letters"] if l["unit"] in ("connector:api", "connector:fwd")]
assert len(letters) == 2, letters
for l in letters:
    assert l["attempts"] == 1 and "not ASCII" in l["last_error"], l
PY
[ "$(wc -l < "$S/hook.jsonl")" = "$CALLS" ] && ok "and the API was never called with it" || ko "hook calls: $(wc -l < "$S/hook.jsonl"), were $CALLS"

echo "── the load check reads services and default subjects; an api flow it refuses answers 503"
"$BIN" vjs-check "$R/flows/viasvc.vjs" > "$S/check" 2>&1
grep -q 'service default:tell, line 1: this emit sets the key of vx.ec.chat, which connector:chat (slack-out) reads and has no place for' "$S/check" \
  && ok "vjs-check reads the emit of a service the flow invokes" || ko "vjs-check viasvc: $(cat "$S/check")"
"$BIN" vjs-check "$R/flows/dflt.vjs" > "$S/check" 2>&1
grep -q 'the key of vx.slack.out, which connector:chat2 (slack-out)' "$S/check" \
  && ok "and a sink on its driver's default subject" || ko "vjs-check dflt: $(cat "$S/check")"
"$BIN" vjs-check "$R/flows/empty.vjs" > "$S/check" 2>&1 && ok "an empty headers doc sets nothing" || ko "vjs-check empty: $(cat "$S/check")"
printf '# flow: litcookie\nsource "vx.ec.in6"\nemit "vx.ec.out", {id: id}, {headers: {Cookie: "sid=1", eventType: "e"}}\n' > "$S/litcookie.vjs"
cp "$S/litcookie.vjs" "$R/flows/litcookie.vjs"
"$BIN" vjs-check "$R/flows/litcookie.vjs" > "$S/check" 2>&1
grep -q 'line 3: this emit sets the header Cookie of vx.ec.out, which connector:api (http-out) reads and does not send: its name reads as a credential' "$S/check" \
  && ! grep -q eventType "$S/check" && ok "a credential header set by name, toward a sink that does not forward it, is refused at load" || ko "vjs-check litcookie: $(cat "$S/check")"
rm -f "$R/flows/litcookie.vjs"
python3 - "$H" <<'PY' && ok "the runtime refuses both flows, and says why" || ko "topology: $(curl -s "$H/topology" | cut -c1-900)"
import json, sys, time, urllib.request
for _ in range(100):
    flows = {f["name"]: f for f in json.load(urllib.request.urlopen(sys.argv[1] + "/topology"))["flows"]}
    viasvc, dflt = flows["flow:viasvc"], flows["flow:dflt"]
    if "service default:tell" in (viasvc["last_error"] or "") and "vx.slack.out" in (dflt["last_error"] or ""):
        assert viasvc["status"] != "running" and dflt["status"] != "running", (viasvc, dflt)
        sys.exit(0)
    time.sleep(0.1)
sys.exit(1)
PY
code=$(curl -s -o "$S/ask" -w '%{http_code}' -H 'Content-Type: application/json' -d '{"id":"k-1"}' "$H/api/ask")
[ "$code" = 503 ] && grep -q 'does not start' "$S/ask" && grep -q 'the key of vx.ec.chat' "$S/ask" \
  && ok "POST /api/ask answers 503 with the reason" || ko "POST /api/ask: $code $(cat "$S/ask")"
[ "$(stored vx.ec.chat)" = 0 ] && ok "and emits nothing" || ko "vx.ec.chat holds $(stored vx.ec.chat)"

echo "── a shown run lists the options, and reads the envelope it is given"
EV='{"id":"f-1","envelope":{"key":"from-the-event","headers":{"x-correlation-id":"event-field"}}}'
mcp vejas_run_flow "{\"file\":\"flows/show.vjs\",\"input\":$EV}" > "$S/run1.json"
mcp vejas_run_flow "{\"file\":\"flows/show.vjs\",\"input\":$EV,\"envelope\":{\"key\":\"given\",\"headers\":{\"x-correlation-id\":\"c-9\"}}}" > "$S/run2.json"
mcp vejas_preview '{"file":"flows/show.vjs"}' > "$S/preview.json"
python3 - "$S/run1.json" "$S/run2.json" "$S/preview.json" <<'PY' && ok "vejas_run_flow and vejas_preview list options, and never read the event's envelope field" || ko "shown: $(cat "$S/run1.json" "$S/run2.json" "$S/preview.json" | cut -c1-900)"
import json, sys
run1, run2, preview = (json.load(open(p)) for p in sys.argv[1:4])
options = {"key": "f-1", "headers": {"eventType": "t"}}
e = run1["emits"][0]
assert e["options"] == options and e["payload"]["k"] is None and e["payload"]["corr"] is None, e
e = run2["emits"][0]
assert e["payload"]["k"] == "given" and e["payload"]["corr"] == "c-9", e
e = preview["emits"][0]
assert e["options"] == options and e["payload"]["k"] is None, e
PY
stop

echo "── a public runtime shows a dead letter without its headers and its key"
start VEJAS_PUBLIC=1 || { echo "runtime did not start"; exit 1; }
curl -s "$H/dlq" > "$S/dlq-public.json"
python3 - "$S/dlq-public.json" $SECRETS <<'PY' && ok "no header and no key of what a letter carried, no secret" || ko "public dlq: $(cut -c1-900 "$S/dlq-public.json")"
import json, sys
text, secrets = open(sys.argv[1]).read(), sys.argv[2:]
for s in secrets:
    assert s not in text, f"{s} shown"
letters = json.loads(text)["dead_letters"]
assert letters, "no letter"
for l in letters:
    assert "headers" not in (l.get("carried") or {}) and "key" not in (l.get("carried") or {}), l
PY
stop; kill $NP; wait $NP 2>/dev/null; NP=""

echo "── http-in: a relay sends what it sent before, and headers give way to the body"
LIMIT=65536
rm -rf "$S/n" "$R/flows"/* "$R/connectors"/* "$R/services"/*
: > "$S/hook.jsonl"; : > "$S/rt.log"
printf 'port: %s\nlisten: 127.0.0.1:%s\nmax_payload: %s\njetstream { store_dir: "%s" }\n' $PORT $PORT $LIMIT "$S/n" > "$S/nats.conf"
nats-server -c "$S/nats.conf" > "$S/nats.log" 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
printf '# connector: hook_in\ndriver "http-in"\nPORT = %s\n' $IN > "$R/connectors/hook_in.vjs"
printf '# connector: out\ndriver "http-out"\nSUBJECT = "vx.ec4.out"\nURL = "http://127.0.0.1:%s/relay"\n' $HOOK > "$R/connectors/out.vjs"
start || { echo "runtime did not start"; tail -20 "$S/rt.log"; exit 1; }
running connector:out || ko "connector:out is not running"
for _ in $(seq 1 100); do curl -s -o /dev/null "http://127.0.0.1:$IN/" && break; sleep 0.1; done
code=$(curl -s -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' -H 'X-Correlation-Id: corr-in' \
  -H 'User-Agent: probe/1' -d '{"text":"hello"}' "http://127.0.0.1:$IN/ingest/ec4.out")
for _ in $(seq 1 100); do [ -s "$S/hook.jsonl" ] && break; sleep 0.1; done
python3 - "$S/hook.jsonl" <<'PY' && [ "$code" = 202 ] && ok "a bare http-in to http-out relay sends none of the request's headers" || ko "relay: $code $(cut -c1-600 "$S/hook.jsonl")"
import json, sys
r = json.loads(open(sys.argv[1]).readline())
h = r["headers"]
assert r["body"] == '{"text":"hello"}', r
assert "x-correlation-id" not in h and h.get("user-agent") != "probe/1" and "vejas-implicit" not in h, h
PY
grep -q 'not sent' "$S/rt.log" && ko "the relay says a part was not sent: $(grep -m1 'not sent' "$S/rt.log")" || ok "and says nothing was left out, as nothing was"
for gap in 200 40 0; do
  python3 -c 'import sys; n=int(sys.argv[1]); sys.stdout.write("{\"pad\":\"" + "x"*(n-len("{\"pad\":\"\"}")) + "\"}")' $((LIMIT - gap)) > "$S/body.json"
  code=$(curl -s -o "$S/answer" -w '%{http_code}' -H 'Content-Type: application/json' -H 'X-Correlation-Id: corr-big' \
    --data-binary @"$S/body.json" "http://127.0.0.1:$IN/ingest/ec4.big")
  [ "$code" = 202 ] && ok "a body of $((LIMIT - gap)) bytes on a bus of $LIMIT: 202" || ko "a body of $((LIMIT - gap)) bytes: $code $(cut -c1-200 "$S/answer")"
done
[ "$(stored vx.ec4.big)" = 3 ] && ok "all three are on the bus" || ko "vx.ec4.big holds $(stored vx.ec4.big)"
[ "$(grep -c 'did not fit on the bus with its body' "$S/rt.log")" = 1 ] && ok "the log says once that the headers gave way" || ko "log: $(grep 'did not fit' "$S/rt.log" | head -3)"
python3 -c 'import sys; sys.stdout.write("{\"pad\":\"" + "x"*int(sys.argv[1]) + "\"}")' $((LIMIT + 100)) > "$S/body.json"
code=$(curl -s -o "$S/answer" -w '%{http_code}' -H 'Content-Type: application/json' --data-binary @"$S/body.json" "http://127.0.0.1:$IN/ingest/ec4.big")
[ "$code" = 413 ] && ok "a body too large alone is answered 413, not 503" || ko "too large: $code $(cut -c1-200 "$S/answer")"

[ $fail = 0 ] && echo "emit carriage: all checks pass" || { echo "--- runtime log"; tail -30 "$S/rt.log"; }
exit $fail
