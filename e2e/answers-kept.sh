#!/bin/bash
# A service that only reads keeps its answers for `CACHE_SECS`. Two flows that
# ask the same make one call of its system; the age that passes, `/reload` and
# a renewed secret each bring another. The trace of a run, `/metrics` and
# `/topology` say where the answers came from.
#   e2e/answers-kept.sh                          (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; SUB=""; SYS=""
trap 'kill $RT $NP $SUB $SYS 2>/dev/null; wait $RT $NP $SUB $SYS 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

PORT="${PORT:-4322}"; HP="${HP:-8803}"; FP="${FP:-8804}"
URL=nats://127.0.0.1:$PORT; H="http://127.0.0.1:$HP"
ports_free "$PORT" "$HP" "$FP" || exit 1

# a rate service that counts: each call is a line of its journal, with the key
# it was shown, and is answered with its number
cat > "$S/rates.py" <<'PY'
import http.server, sys
journal, calls = sys.argv[2], []
class Rates(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        calls.append(self.path)
        with open(journal, "a") as out:
            print(self.path, self.headers.get("X-Key"), file=out)
        body = b'{"rate": %d}' % len(calls)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), Rates).serve_forever()
PY
: > "$S/calls"
python3 -I "$S/rates.py" "$FP" "$S/calls" & SYS=$!

mkdir -p "$R/flows" "$R/services"
service(){ # the age, in seconds
  cat > "$R/services/rate.vjs" <<V
driver "http-rpc"
URL = "http://127.0.0.1:$FP/rates/{currency}"
METHOD = "GET"
HEADERS = {"X-Key": secret("rates/key")}
READS = true
CACHE_SECS = $1
V
}
service 600
for flow in orders invoices; do
  cat > "$R/flows/$flow.vjs" <<V
# flow: $flow
source "vx.ak.$flow"
r = invoke rate(currency: currency)
emit "vx.ak.out", {id: id, rate: r.body.rate}
V
done

nats-server -js -sd "$S/n" -a 127.0.0.1 -p "$PORT" > /dev/null 2>&1 & NP=$!
wait_for 10 nats -s "$URL" account info || { ko "no bus"; exit 1; }
NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$HP VEJAS_SECRETS_FILE="$S/secrets.json" \
  "$BIN" > "$S/rt.log" 2>&1 & RT=$!
wait_for 30 curl -sf -m 1 "$H/readyz" || { ko "the runtime is not ready"; cat "$S/rt.log"; exit 1; }
nats -s "$URL" sub 'vx.ak.out' > "$S/out" 2>&1 & SUB=$!
wait_for 10 grep -q Subscribing "$S/out"

secret(){ curl -sf -m 5 -o /dev/null -H 'Content-Type: application/json' -d "{\"ref\":\"rates/key\",\"value\":\"$1\"}" "$H/secrets/set"; }
reload(){ curl -sf -m 10 -o /dev/null -X POST "$H/reload"; }
calls(){ wc -l < "$S/calls" | tr -d ' '; }
metrics(){ curl -s -m 5 "$H/metrics"; }
metric(){ metrics | matches -F -x "$1"; }
SENT=0
send(){ # flow, then more arguments of nats pub
  local flow=$1; shift
  SENT=$((SENT + 1))
  nats -s "$URL" pub "$@" "vx.ak.$flow" "{\"id\": $SENT, \"currency\": \"CHF\"}" > /dev/null 2>&1
}
# the answer that came out for the message `id` was that of the call `n`
gave(){ # id, n
  wait_for 15 grep -q -F "{\"id\":$1,\"rate\":$2}" "$S/out"
}
is(){ # what, the calls that the system has had
  [ "$(calls)" = "$2" ] && ok "$1: $2 call(s) in all" || ko "$1: $(calls) calls, not $2"
}
kept_of(){ # a trace id: the ages of the kept answers that its steps name
  curl -s -m 5 "$H/traces/$1" | python3 -I -c '
import json, sys
for hop in json.load(sys.stdin).get("hops", []):
    for step in hop.get("steps", []):
        if "version" in step:
            print("kept" if "age_ms" in step.get("kept", {}) else "called")'
}
says_of(){ # a trace id, called or kept
  kept_of "$1" | matches -x "$2"
}

secret first-key || ko "the secret is not set"

echo "── twenty messages of two flows make one call"
FIRST=$(printf '%032x' 161); SECOND=$(printf '%032x' 162)
send orders -H "traceparent:00-$FIRST-00000000000000a1-01"
gave 1 1 || ko "no answer for the first message"
send orders -H "traceparent:00-$SECOND-00000000000000a2-01"
for i in $(seq 1 18); do
  [ $((i % 2)) = 0 ] && send orders || send invoices
done
all=yes
for id in $(seq 1 $SENT); do gave "$id" 1 || { all=no; break; }; done
[ $all = yes ] && ok "the twenty have the answer of the first call" || ko "a message lacks that answer: $(cat "$S/out")"
is "twenty messages" 1

echo "── the run says where its answer came from"
wait_for 15 says_of "$FIRST" called && ok "the first run called" || ko "the first run: $(kept_of "$FIRST")"
wait_for 15 says_of "$SECOND" kept && ok "the second took what was kept" || ko "the second run: $(kept_of "$SECOND")"

echo "── /metrics and /topology count them"
for line in 'vejas_service_answers_total{service="default:rate",from="system"} 1' \
  'vejas_service_answers_total{service="default:rate",from="kept"} 19'; do
  wait_for 5 metric "$line" && ok "$line" || ko "no line $line: $(metrics | grep '^vejas_service')"
done
metrics | matches -E '^vejas_service_kept_bytes [1-9][0-9]*$' && ok "the kept answer takes bytes" || ko "no bytes are kept"
SAID=$(curl -s -m 5 "$H/topology" | python3 -I -c '
import json, sys
for s in json.load(sys.stdin)["services"]:
    print(s.get("reads"), s.get("keeps_secs"), s.get("from_system"), s.get("from_kept"))')
[ "$SAID" = "True 600 1 19" ] && ok "/topology: kept 600 s, 1 from the system, 19 from what is kept" || ko "/topology says: $SAID"

echo "── the age that passes"
service 2
# a flow reads its services again after a second, and an edit of the file asks
# another question by itself
sleep 1.5
send orders
gave $SENT 2 || ko "the edited service did not call"
sleep 2.5
send orders
gave $SENT 3 && ok "the answer of another call" || ko "the answer is still the former one"
is "past its age" 3

echo "── /reload"
# not 600 again: the answer to that question is still kept
service 900
# both flows read it before what follows
sleep 1.5
send orders
gave $SENT 4 || ko "the edited service did not call"
send invoices
gave $SENT 4 && ok "what the call gave is kept" || ko "the answer was not kept"
reload
send orders
gave $SENT 5 && ok "after /reload, a call" || ko "no call after /reload"
is "a reload" 5

echo "── a secret set again"
send invoices
gave $SENT 5 || ko "the answer was not kept before the secret moved"
secret second-key || ko "the secret is not set again"
sleep 1.5
send orders
gave $SENT 6 && ok "a call with the new secret" || ko "no call after the secret was set again"
is "a renewed secret" 6
tail -n 1 "$S/calls" | matches -x -F '/rates/CHF second-key' && ok "it showed the new secret" || ko "the last call did not show the new secret"
grep -q -F -e first-key -e second-key "$S/rt.log" && ko "the log holds a secret" || ok "the log holds no secret"

[ $fail -eq 0 ] && echo "ANSWERS ARE KEPT" || { echo "ANSWERS KEPT REGRESSION — do not ship"; cat "$S/rt.log"; }
exit $fail
