#!/bin/bash
# The Salesforce connector against a stand-in (e2e/mock-salesforce.mjs): there is
# no org here. The binary alone for what it asks again, what it does with the
# rows that are refused, its statuses and the values it exports; the real runtime
# for a dead letter that holds the refused rows alone, its replay, and typed rows
# in a flow. It takes about two minutes, one of them for an org that stays mute.
#   e2e/salesforce.sh        (needs node, curl, nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime SF_BIN=path/to/vejas-salesforce e2e/salesforce.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-${VEJAS_BIN:-$PWD/core/target/release/vejas-runtime}}"
SF="${SF_BIN:-$PWD/connectors/salesforce/target/release/vejas-salesforce}"
[ -x "$BIN" ] && [ -x "$SF" ] || { echo "build first" >&2; exit 1; }

NPORT=${NATS_PORT:-4360}; PORT=${HTTP_PORT:-8860}; SPORT=${SF_PORT:-8861}
ports_free "$NPORT" "$PORT" "$SPORT" || exit 1
URL="nats://127.0.0.1:$NPORT"; ORG="http://127.0.0.1:$SPORT"

S=$(mktemp -d)
NP=""; RT=""; MP=""
trap '{ [ -n "$RT" ] && kill "$RT" && wait "$RT"; [ -n "$NP" ] && kill "$NP"; [ -n "$MP" ] && kill "$MP"; wait; } 2>/dev/null; rm -rf "$S"' EXIT
FAILED=0
ok() { echo "  ok: $*"; }
ko() { echo "  FAIL: $*"; FAILED=1; }

PORT=$SPORT node e2e/mock-salesforce.mjs > "$S/mock.out" 2>&1 & MP=$!
for _ in $(seq 100); do curl -sf --max-time 2 -o /dev/null "$ORG/control" && break; sleep 0.1; done

# the org starts again, as the text says
org() { curl -sf --max-time 5 -o /dev/null "$ORG/control" -d "${1:-{\}}" || ko "the stand-in did not take $1"; }
# what the stand-in has, read by a Python expression on `o`
has() { curl -sf --max-time 5 "$ORG/control" | python3 -c 'import json, sys; o = json.load(sys.stdin); print(eval(sys.argv[1]))' "$1"; }

export SF_LOGIN_URL="$ORG" SF_GRANT_TYPE=client_credentials SF_CLIENT_ID=id SF_CLIENT_SECRET=secret
# run VAR=value... [ingest]: the binary; its status in CODE, its output in out and err
sf() {
  local vars=()
  while [[ ${1-} == *=* ]]; do vars+=("$1"); shift; done
  env "${vars[@]}" timeout 200 "$SF" "$@" > "$S/out" 2> "$S/err"
  CODE=$?
}
ingest() { # body VAR=value...
  local body=$1; shift
  printf '%s' "$body" > "$S/body"
  sf SF_OPERATION=insert "$@" ingest < "$S/body"
}
export_() { sf SF_QUERY="SELECT Id, Name, Email FROM Contact" "$@"; }
last() { tail -n 1 "$S/err"; }
# expect status, text of the last line of the standard error, what is checked
expect() {
  if [ "$CODE" = "$1" ] && last | matches -F -- "$2"; then ok "$3"; else ko "$3: status $CODE, $(last)"; fi
}
same() { if [ "$1" = "$2" ]; then ok "$3"; else ko "$3: $1, not $2"; fi; }

FIVE='{"rows":[{"Name":"Dupont"},{"Name":"Acme"},{"row":{"Name":"Martin"}},{"Name":"Globex"},{"Name":"Initech"}],"from":"erp"}'
THREE='[{"Name":"a"},{"Name":"b"},{"Name":"c"}]'
NAMES='sorted(r["Name"] for r in o["records"].values())'
JOBS='[j["state"] for j in o["jobs"].values()]'

echo "== what is asked again"
org '{"faults":{"state":[503],"create":[429]}}'
ingest "$THREE"
same "$CODE $(has "$NAMES")" "0 ['a', 'b', 'c']" "a poll answered 503 and a creation answered 429: asked again, the rows once"
org '{"faults":{"create":[403]}}'
ingest "$THREE"
same "$CODE $(has 'len(o["jobs"])')" "0 1" "a 403 that is the org's request limit: asked again"
org '{"total":250,"faults":{"page":[null,null,null,503],"state":[503]}}'
export_ SF_MAX_RECORDS=50
same "$CODE $(wc -l < "$S/out") $(sort -u "$S/out" | wc -l)" "0 250 250" "a page answered 503: asked again with its locator, each row once"
org '{"faults":{"create":[503,503,503,503]}}'
ingest "$THREE"
expect 75 "answered 503" "no job after four tries: 75"
same "$(has 'len(o["jobs"])')" 0 "and nothing was sent"
org '{"faults":{"token":[503,503,503,503]}}'
ingest "$THREE"
expect 75 "the login answered 503" "no login after four tries: 75"
sf SF_OPERATION=insert SF_LOGIN_URL=http://127.0.0.1:1 ingest < "$S/body"
expect 75 "curl:" "an org that is not reached: 75"
org '{"login":"invalid_grant"}'
ingest "$THREE"
expect 77 "invalid_grant" "a refused login: 77"
org '{"faults":{"create":[401]}}'
ingest "$THREE"
same "$CODE $(has 'o["logins"]')" "0 2" "a 401: one new login, then it goes on"
org '{"faults":{"create":[401,401]}}'
ingest "$THREE"
expect 77 "answered 401" "a second 401: 77"
org '{"faults":{"create":[401]}}'
ingest "$THREE" SF_ACCESS_TOKEN=fixed-token SF_INSTANCE_URL="$ORG"
expect 77 "answered 401" "with SF_ACCESS_TOKEN a 401 is the end: 77"
same "$(has 'o["logins"]')" 0 "and no login is made"
org '{"faults":{"upload":["lost-after"]}}'
ingest "$THREE"
same "$CODE $(has "$JOBS") $(has "$NAMES")" "0 ['Aborted', 'JobComplete'] ['a', 'b', 'c']" "an upload whose answer is lost: the job is aborted, another made, the rows once"
CLOSES='sum(1 for s in o["seen"] if s.startswith("PATCH"))'
org '{"jobSecs":2,"faults":{"close":["lost-after"]}}'
ingest "$THREE"
same "$CODE $(has "$CLOSES") $(has "$NAMES")" "0 1 ['a', 'b', 'c']" "a closing that was done and not answered: not closed again"
org '{"faults":{"close":[503]}}'
ingest "$THREE"
same "$CODE $(has "$CLOSES") $(has "$NAMES")" "0 2 ['a', 'b', 'c']" "a closing answered 503: the job was open, it is closed again"
org '{"jobSecs":60}'
ingest "$THREE" SF_JOB_TIMEOUT_SECS=3
expect 1 "had not ended after 3 s" "a job that does not end: aborted, and the run fails with its state"
same "$(has "$JOBS")" "['Aborted']" "the job is aborted in the org"
export_ SF_JOB_TIMEOUT_SECS=3
expect 1 "it was InProgress; it is aborted" "an export that does not end: the same"

echo "== the rows that the org refuses"
org '{"refuse":["Dupont","Martin"]}'
ingest "$FIVE"
expect 65 "2 of 5 rows refused: REQUIRED_FIELD_MISSING:Required fields are missing: [BillingCountry]:-- (2)" "a part refused: 65, the reasons counted"
same "$(python3 -c 'import json,sys; r = json.load(open(sys.argv[1])); print(list(r), r["rest"]["rows"], len(r["rest"]["errors"]))' "$S/out")" \
  "['rest'] [{'Name': 'Dupont'}, {'row': {'Name': 'Martin'}}] 2" "standard output holds the refused rows as the message had them, and nothing else"
org '{"refuse":["a","b","c"]}'
ingest "$THREE"
expect 1 "every row is refused: REQUIRED_FIELD_MISSING" "every row refused: 1, with the reason"
same "$(wc -c < "$S/out")" 0 "and no rest"
org '{"endsAs":"Failed","doneRows":2,"refuse":["a"]}'
ingest "$THREE"
expect 65 "2 of 3 rows refused" "a job that failed half way: the refused and the unprocessed rows are given back"
same "$(python3 -c 'import json,sys; r = json.load(open(sys.argv[1]))["rest"]; print([x["Name"] for x in r["rows"]], r["errors"][1][:13])' "$S/out")" \
  "['a', 'c'] not processed" "each with its reason"
org '{"endsAs":"Failed","doneRows":0}'
ingest "$THREE"
expect 1 "no row was taken" "a job that failed with no row taken: 1"
org '{"refuse":["a"],"faults":{"list":[404]}}'
ingest "$THREE"
expect 65 "see job 750" "a list that does not come: 65, naming the job"
same "$(wc -c < "$S/out")" 0 "and no rest"
org '{"refuse":["a"],"faults":{"list":[503]}}'
ingest "$THREE"
expect 65 "1 of 3 rows refused" "a list answered 503: asked again"

echo "== the body"
org
for case in '{"rows":[{"Name":"a"}|the body is not JSON' '{"rows":["a"]}|row 1: a text where an object is wanted' \
  '{"rows":{"Name":"a"}}|rows is an object where a list is wanted' '[{"Name":"a"},{"Name":"#N/A"}]|row 2: Name is the text #N/A'; do
  ingest "${case%|*}"
  expect 65 "${case#*|}" "refused with its place: ${case#*|}"
done
ingest '{"rows":[]}'
same "$CODE $(has 'len(o["seen"])')" "0 0" "an empty list: 0, and nothing is sent, as for the refused bodies"

echo "== null"
org
ingest '[{"Id":"001","Name":"Acme","Phone":"+33 1","Fax":"f"}]' SF_OPERATION=upsert SF_EXTERNAL_ID=Id
ingest '[{"Id":"001","Phone":null},{"Id":"002","Fax":"g"}]' SF_OPERATION=update
same "$CODE $(has 'sorted(o["records"]["001"].items())')" "0 [('Fax', 'f'), ('Id', '001'), ('Name', 'Acme'), ('Phone', None)]" "in an update a null clears the field, a key that the row does not have leaves it"
org
ingest '[{"Name":"a","Phone":null}]'
same "$CODE $(has 'list(o["records"].values())')" "0 [{'Name': 'a'}]" "in an insert a null is an empty cell"

echo "== the values of an exported row"
ROWS='{"rows":[{"Id":"003","Name":"007","IsActive__c":"false","Score__c":"90.50","Account.NumberOfEmployees":"12","Note__c":"","total":"4"}]}'
TYPED='{"Account.NumberOfEmployees":12,"Id":"003","IsActive__c":false,"Name":"007","Note__c":null,"Score__c":90.50,"total":"4"}'
row() { python3 -c 'import sys; print(open(sys.argv[1]).read().split("\"row\":", 1)[1].split(",\"source\"")[0])' "$S/out"; }
org "$ROWS"
export_
same "$CODE $(row)" "0 $TYPED" "typed by the describe, a number with its digits, an empty cell null, a path followed"
same "$(grep -c "being no field of Contact: total" "$S/err")" 1 "a column that is no field stays text, named once"
org "${ROWS%\}},\"faults\":{\"describe\":[404]}}"
export_
same "$CODE $(row | matches -F '"IsActive__c":"false"' && echo text) $(grep -c "every column is left as text" "$S/err")" "0 text 1" "a describe that is refused: every column text, said once"

echo "== the program"
org '{"total":2000}'
env SF_QUERY="SELECT Id FROM Contact" timeout 60 "$SF" 2> "$S/err" | head -n 1 > /dev/null
CODE=${PIPESTATUS[0]}
expect 1 "the standard output cannot be written" "an export whose output is not read any more ends"
org
CURL_HOME="$S" http_proxy="$ORG" sh -c 'printf "proxytunnel\n" > "$CURL_HOME/.curlrc"'
sf CURL_HOME="$S" http_proxy="$ORG" SF_QUERY="SELECT Id FROM Contact"
same "$CODE $(has 'any(s.startswith("CONNECT") for s in o["seen"])')" "0 True" "through a proxy's tunnel"
org '{"jobSecs":30}'
mkdir "$S/tmp"
env TMPDIR="$S/tmp" SF_QUERY="SELECT Id FROM Contact" "$SF" > /dev/null 2>&1 & SFP=$!
for _ in $(seq 50); do [ "$(has 'len(o["seen"])')" -ge 3 ] && break; sleep 0.1; done
kill -9 "$SFP"; wait "$SFP" 2>/dev/null
same "$(ls "$S/tmp")" "" "killed: no file that holds the token stays"
org '{"faults":{"state":["mute"]}}'
began=$SECONDS
ingest "$THREE"
same "$CODE $((SECONDS - began >= 55 && SECONDS - began < 100))" "0 1" "an org that stays mute: given up after a minute, and asked again"

echo "== settings"
for case in 'SF_OPERATION=|SF_OPERATION is required' 'SF_OPERATION=merge|SF_OPERATION "merge"' 'SF_OPERATION=upsert|SF_EXTERNAL_ID is required' \
  'SF_JOB_TIMEOUT_SECS=1h|SF_JOB_TIMEOUT_SECS is a whole number' 'SF_API_VERSION=60|SF_API_VERSION is like v60.0'; do
  ingest "$THREE" "${case%|*}"
  expect 1 "${case#*|}" "refused: ${case%|*}"
done

echo "== under the runtime"
nats-server -js -sd "$S/nats" -a 127.0.0.1 -p "$NPORT" > "$S/nats.out" 2>&1 & NP=$!
for _ in $(seq 100); do nats -s "$URL" server check connection > /dev/null 2>&1 && break; sleep 0.1; done
C=$S/root/connectors; F=$S/root/flows
mkdir -p "$C" "$F"
org '{"refuse":["Dupont","Martin"]}'
printf 'driver "exec-sink"\nSUBJECT = "vx.sf.ingest"\nCMD = "%s ingest"\nENV = {SF_LOGIN_URL: "%s", SF_GRANT_TYPE: "client_credentials", SF_OPERATION: "insert"}\n' "$SF" "$ORG" > "$C/sf_ingest.vjs"
NATS_URL="$URL" VEJAS_ROOT="$S/root" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" "$BIN" > "$S/rt.log" 2>&1 & RT=$!
H="http://127.0.0.1:$PORT"
for _ in $(seq 150); do curl -sf --max-time 2 -o /dev/null "$H/healthz" && break; sleep 0.1; done
# until NAME command...: the command succeeds within 20 s
until_() { for _ in $(seq 200); do "$@" > /dev/null 2>&1 && return 0; sleep 0.1; done; return 1; }
letter() { curl -sf --max-time 10 "$H/dlq" | python3 -c 'import json, sys
for l in json.load(sys.stdin)["dead_letters"]:
    if l["unit"] == "connector:sf_ingest": print(l["payload"])'; }
nats -s "$URL" pub vx.sf.ingest "$FIVE" > /dev/null 2>&1
until_ sh -c "curl -sf --max-time 5 $H/dlq | grep -c sf_ingest" || ko "no dead letter: $(tail -3 "$S/rt.log")"
LETTER=$(letter)
if printf '%s' "$LETTER" | matches -F 'Dupont' && ! printf '%s' "$LETTER" | matches -F 'Globex'; then ok "the dead letter holds the refused rows alone"; else ko "letter: $LETTER"; fi
org
CODE=$(curl -s --max-time 10 -o "$S/replay" -w '%{http_code}' -X POST "$H/dlq/replay" -d '{"unit":"connector:sf_ingest"}')
until_ sh -c "curl -sf --max-time 5 $ORG/control | grep -c Martin" || ko "replay $CODE: nothing reached the org"
sleep 1
same "$CODE $(has "$NAMES")" "200 ['Dupont', 'Martin']" "its replay sends those rows alone"

org "$ROWS"
printf 'source "vx.sf.contacts"\nif row.IsActive__c:\n    emit "vx.sf.active", {id: row.Id}\nelse:\n    emit "vx.sf.inactive", {id: row.Id, total: row.Score__c + row["Account.NumberOfEmployees"]}\nend\n' > "$F/active.vjs"
printf 'driver "exec-source"\nSUBJECT = "vx.sf.contacts"\nCMD = "%s"\nINTERVAL_SECS = 3600\nENV = {SF_LOGIN_URL: "%s", SF_GRANT_TYPE: "client_credentials", SF_QUERY: "SELECT Id FROM Contact"}\n' "$SF" "$ORG" > "$C/sf_export.vjs"
nats -s "$URL" sub vx.sf.inactive --count=1 --wait=30s --raw > "$S/sub" 2>/dev/null & SUB=$!
curl -sf --max-time 10 -o /dev/null -X POST "$H/reload" || ko "POST /reload failed"
wait "$SUB"
same "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])))' "$S/sub" 2>&1)" "{'id': '003', 'total': 102.5}" "a flow reads a boolean as one, and adds two numbers"

if [ $FAILED -eq 0 ]; then echo "salesforce e2e: green"; else echo "salesforce e2e: RED"; exit 1; fi
