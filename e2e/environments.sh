#!/bin/bash
# One project on two machines: the values that differ are `config("…")`, read
# from `environments/<name>.json`. The same files are started under two names
# and call two addresses. A reload starts again the unit whose value changed
# and no other, and keeps what runs when the file does not read. `check` names
# the environment that lacks a value.
#   e2e/environments.sh                          (needs the nats CLI)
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

PORT="${PORT:-4323}"; HP="${HP:-8805}"; FP="${FP:-8806}"
URL=nats://127.0.0.1:$PORT; H="http://127.0.0.1:$HP"
ports_free "$PORT" "$HP" "$FP" || exit 1

# the system that the two environments name at two addresses: each call is a
# line of its journal
cat > "$S/erp.py" <<'PY'
import http.server, sys
journal = sys.argv[2]
class Erp(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with open(journal, "a") as out:
            print(self.path, file=out)
        body = b"{}"
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), Erp).serve_forever()
PY
: > "$S/calls"
python3 -I "$S/erp.py" "$FP" "$S/calls" & SYS=$!

mkdir -p "$R/flows" "$R/services" "$R/environments"
environment(){ # name, path of the address, prefix
  printf '{"erp": {"url": "http://127.0.0.1:%s/%s", "prefix": "%s"}}\n' "$FP" "$2" "$3" > "$R/environments/$1.json"
}
environment test test T
environment prod prod P
cat > "$R/services/erp.vjs" <<'V'
driver "http-rpc"
URL = config("erp/url")
METHOD = "GET"
V
cat > "$R/flows/orders.vjs" <<'V'
# flow: orders
source "vx.en.orders"
o = invoke erp()
emit "vx.en.out", {id: id, status: o.status}
V
cat > "$R/flows/labels.vjs" <<'V'
# flow: labels
PREFIX = config("erp/prefix")
source "vx.en.labels"
emit "vx.en.out", {id: id, label: f"{PREFIX}-{id}"}
V

nats-server -js -sd "$S/n" -a 127.0.0.1 -p "$PORT" > /dev/null 2>&1 & NP=$!
wait_for 10 nats -s "$URL" account info || { ko "no bus"; exit 1; }
nats -s "$URL" sub 'vx.en.out' > "$S/out" 2>&1 & SUB=$!
wait_for 10 grep -q Subscribing "$S/out"

start(){ # the environment
  NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$HP VEJAS_ENVIRONMENT=$1 "$BIN" > "$S/rt.log" 2>&1 & RT=$!
  wait_for 30 curl -sf -m 1 "$H/readyz" || { ko "the runtime is not ready"; cat "$S/rt.log"; exit 1; }
}
stop(){ kill "$RT"; wait "$RT" 2>/dev/null; RT=""; }
send(){ nats -s "$URL" pub "vx.en.$1" "{\"id\": $2}" > /dev/null 2>&1; }
came(){ wait_for 15 grep -q -F "$1" "$S/out"; }
last_call(){ tail -n 1 "$S/calls"; }
reload(){ curl -s -m 20 -X POST "$H/reload"; }
# a field of an answer, by the path of its keys
field(){ python3 -I -c 'import json,sys
v = json.load(sys.stdin)
for k in sys.argv[1].split("."):
    v = v.get(k) if isinstance(v, dict) else None
print(json.dumps(v))' "$1"; }
digest(){ curl -s -m 5 "$H/metrics" | grep '^vejas_environment_info{'; }
# where the values of the constant `name` come from, as /surface says
from(){ curl -s -m 5 "$H/surface" | python3 -I -c 'import json,sys
for card in json.load(sys.stdin):
    if card.get("name") == sys.argv[1]:
        print(json.dumps(card.get("value")), json.dumps(card.get("from"), sort_keys=True))' "$1"; }
says(){ # what, want, got
  if [ "$2" = "$3" ]; then ok "$1"; else ko "$1: $3, not $2"; fi
}

echo "the same files under two names"
start test
send orders 1; came '"id":1,"status":200' || ko "no answer for 1"
says "test calls its address" /test "$(last_call)"
send labels 2; came '"label":"T-2"' && ok "and takes its prefix" || ko "no label of test"
matches -F 'environment test: 2 values, environments/test.json' < "$S/rt.log" && ok "the start says which environment" || ko "the start says nothing"
says "a value shown says its name and its file" \
  '"T" [{"at": "", "file": "environments/test.json", "name": "erp/prefix"}]' "$(from PREFIX)"
curl -s -m 5 "$H/topology" | field environment.name | matches -x '"test"' && ok "/topology names it" || ko "/topology names no environment"
of_test=$(digest)
stop

start prod
send orders 3; came '"id":3,"status":200' || ko "no answer for 3"
says "prod calls its own" /prod "$(last_call)"
send labels 4; came '"label":"P-4"' && ok "and takes its own prefix" || ko "no label of prod"
of_prod=$(digest)
[ -n "$of_test" ] && [ -n "$of_prod" ] && [ "${of_test##*digest=}" != "${of_prod##*digest=}" ] \
  && ok "the metric tells the two apart" || ko "the metric: $of_test / $of_prod"

echo "a value that changed"
environment prod prod2 Q
said=$(reload)
says "one unit is started again" 1 "$(field started <<<"$said")"
says "and no other is stopped" 1 "$(field stopped <<<"$said")"
says "the answer has nothing against the file" null "$(field environment <<<"$said")"
# a flow keeps a service that it loaded for a second, as after an edit of one
sleep 1.2
send orders 5; came '"id":5,"status":200' || ko "no answer for 5"
says "the next call takes the new address" /prod2 "$(last_call)"
send labels 6; came '"label":"Q-6"' && ok "and the flow its new prefix" || ko "the flow kept its prefix"

echo "a file that does not read"
printf '{"erp": {\n' > "$R/environments/prod.json"
said=$(reload)
says "no unit is started" 0 "$(field started <<<"$said")"
says "no unit is stopped" 0 "$(field stopped <<<"$said")"
field environment.error <<<"$said" | matches -F 'environments/prod.json' && ok "the answer says why" || ko "the answer: $said"
curl -s -m 5 "$H/topology" | field environment.error | matches -F 'environments/prod.json' \
  && ok "and /topology too" || ko "/topology has no error"
send orders 7; came '"id":7,"status":200' || ko "no answer for 7"
says "everything goes on with the values that ran" /prod2 "$(last_call)"
send labels 8; came '"label":"Q-8"' && ok "the flow too" || ko "the flow stopped"
environment prod prod2 Q
says "the file written again is taken" null "$(reload | field environment)"
stop

echo "a variable gives a value in place of the file"
export VEJAS_CONFIG_ERP_URL="http://127.0.0.1:$FP/given"
start prod
send orders 9; came '"id":9,"status":200' || ko "no answer for 9"
says "it is the address called" /given "$(last_call)"
says "shown with the variable's name" \
  "\"$VEJAS_CONFIG_ERP_URL\" [{\"at\": \"\", \"name\": \"erp/url\", \"variables\": [\"VEJAS_CONFIG_ERP_URL\"]}]" "$(from URL)"
stop
unset VEJAS_CONFIG_ERP_URL

echo "check"
"$BIN" check "$R" > "$S/check" 2>&1; says "both environments give every value" 0 $?
printf '{"erp": {"url": "http://127.0.0.1:%s/test"}}\n' "$FP" > "$R/environments/test.json"
# neither the environment of the process nor a variable of it stands in for a file
VEJAS_ENVIRONMENT=prod VEJAS_CONFIG_ERP_PREFIX=X "$BIN" check "$R" > "$S/check" 2>&1; code=$?
[ "$code" != 0 ] && ok "a value that one of them lacks fails it" || ko "check passes: $(cat "$S/check")"
matches -F 'flows/labels.vjs:2: in environments/test.json: config("erp/prefix") has no value' < "$S/check" \
  && ok "and names the environment, the file and the line" || ko "check says: $(cat "$S/check")"

[ "$fail" = 0 ] && echo "environments: ok" || echo "environments: FAILED"
exit "$fail"
