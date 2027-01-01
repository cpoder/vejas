#!/bin/bash
# The command line (docs/book/src/reference/command-line.md). With an argument,
# vejas-runtime runs the one command it names, or says what it did not
# understand, and ends by itself with its status. Each writing runs on a bus
# address where nothing listens: a runtime would wait there for its bus, and
# only the time limit would end it. The writing with no argument, which starts
# the runtime, is what every other script runs.
#   e2e/command-line.sh            (BIN=path/to/vejas-runtime for another build)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN=$(realpath "${BIN:-core/target/release/vejas-runtime}")
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
BUS=25110; HTTP=25111
ports_free $BUS $HTTP || exit 1
S=$(mktemp -d); P="$S/project"
trap 'rm -rf "$S"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

# a run of the binary in the project, 10 s at most
at() {
  (cd "$P" && NATS_URL=nats://127.0.0.1:$BUS VEJAS_HTTP_ADDR=127.0.0.1:$HTTP VEJAS_ROOT=. \
    timeout -k 5 10 "$BIN" "$@" < /dev/null)
}
# holds FILE TEXT: the file is empty when TEXT is, is what follows a leading =
# and nothing else, or else has TEXT in it
holds() {
  local got; got=$(cat "$1")
  case "$2" in
    "") [ -z "$got" ] ;;
    =*) [ "$got" = "${2#=}" ] ;;
    *) [[ "$got" == *"$2"* ]] ;;
  esac
}
# ends STATUS STDOUT STDERR ARGUMENT...: this writing ends by itself with
# STATUS, and its output holds what STDOUT and STDERR say
ends() {
  local want=$1 out=$2 err=$3 code writing; shift 3
  writing=$(printf ' %q' vejas-runtime "$@"); writing=${writing# }
  at "$@" > "$S/out" 2> "$S/err"; code=$?
  if [ $code = 124 ] || [ $code = 137 ]; then
    ko "$writing: did not end by itself, $(grep -c supervising "$S/err") runtime started"
  elif [ $code != "$want" ]; then
    ko "$writing: status $code, not $want: $(head -c 300 "$S/err")"
  elif ! holds "$S/out" "$out"; then
    ko "$writing: stdout: $(head -c 400 "$S/out")"
  elif ! holds "$S/err" "$err"; then
    ko "$writing: stderr: $(head -c 400 "$S/err")"
  else
    ok "$writing: $code"
  fi
}
# named FILES: each line the last writing left on stderr begins with the name of
# one of FILES, and each of them is there
named() {
  [ "$(sed 's/: .*//' "$S/err" | sort -u | xargs)" = "$1" ] \
    && ok "each line on stderr begins with its file's name: $1" || ko "stderr, not $1: $(cat "$S/err")"
}
# refused LINE ARGUMENT...: status 2, LINE then the usage on stderr, no stdout
refused() { local line=$1; shift; ends 2 "" "=$line"$'\n\n'"$USAGE" "$@"; }

mkdir -p "$P"/{flows,detects,tests/vjs,cases,empty}
printf 'source "vx.in"\nemit "vx.out", {by: who}\n' > "$P/flows/good.vjs"
printf 'source "vx.in"\nemit "vx.out", {by: \n' > "$P/flows/bad.vjs"
printf 'event A:\n    k: int\n\nstream S = A\n    .window(1m)\n    .aggregate(n: count())\n    .emit(n: n)\n' > "$P/detects/good.vpl"
# taken, with a warning of two lines
printf 'event A:\n    k: int\n\nstream S = A\n    .window(1m)\n    .partition_by(k)\n    .aggregate(n: count())\n    .emit(n: n)\n' > "$P/detects/warned.vpl"
printf 'event A:\n    k: int\n\nstream S = A\n    .filter(k == 1)\n    .emit(k: k)\n' > "$P/detects/bad.vpl"
echo '{"who": "ada"}' > "$P/in.json"
echo 'who: ada' > "$P/words.txt"
EMITS='"expect_emits": [{"subject": "vx.out", "payload": {"by": "ada"}}]'
echo '{"flow": "flows/good.vjs", "input": {"who": "ada"}, '"$EMITS}" | tee "$P/tests/vjs/ada.json" > "$P/cases/1_holds.json"
echo 'who: ada' > "$P/cases/2_words.json"
echo '{"input": {"who": "ada"}, "expect_emits": []}' > "$P/cases/3_no_flow.json"
echo '{"flow": "flows/good.vjs", "input_file": "none.json", "expect_error": "none.json"}' > "$P/cases/4_no_input.json"
echo '{"flow": "flows/good.vjs", "input_file": "in.json", "expect_emits": []}' > "$P/cases/5_other_emits.json"
echo '{"flow": "flows/good.vjs", "input_file": "in.json", '"$EMITS}" > "$P/cases/6_holds.json"
printf 'source "vx.in"\nemit "vx.out", {at: received()}\n' > "$P/flows/at.vjs"
echo '{"flow": "flows/at.vjs", "input": {}, "expect_emits": []}' > "$P/cases/7_no_instant.json"
echo "no case" > "$P/empty/readme.txt"

echo "── the usage and the version, on stdout"
USAGE=$(at --help 2>/dev/null)
for words in "With no argument, vejas-runtime starts the runtime." docs/book/src/reference/env-vars.md \
  "check [<dir>]" "vjs-check <file>..." "vpl-check <file>..." "vjs-run <file> <input.json> [<instant>]" "vjs-test [<dir>]" \
  secret-pattern "--version, -V, version" "--help, -h, help"; do
  [[ "$USAGE" == *"$words"* ]] && ok "the usage says: $words" || ko "the usage does not say: $words"
done
for writing in --help -h help; do ends 0 "=$USAGE" "" $writing; done
VERSION="vejas-runtime $(grep -m1 '^version' core/Cargo.toml | cut -d'"' -f2)"
for writing in --version -V version; do ends 0 "=$VERSION" "" $writing; done

echo "── a check of one file says ok, or the error; of several, each line after the file's name"
ends 0 "=ok" "" vjs-check flows/good.vjs
ends 1 "" "line 3: " vjs-check flows/bad.vjs
ends 1 "" "=No such file or directory (os error 2)" vjs-check flows/none.vjs
ends 0 $'=flows/good.vjs: ok\nflows/good.vjs: ok' "" vjs-check flows/good.vjs flows/good.vjs
ends 1 $'=flows/good.vjs: ok\nflows/good.vjs: ok' "flows/none.vjs: No such file" vjs-check flows/good.vjs flows/bad.vjs flows/none.vjs flows/good.vjs
named "flows/bad.vjs flows/none.vjs"
ends 0 "=ok" "" vpl-check detects/good.vpl
ends 0 "=ok" "warning[W002]" vpl-check detects/warned.vpl
ends 1 "" "filter" vpl-check detects/bad.vpl
ends 1 $'=detects/good.vpl: ok\ndetects/warned.vpl: ok' "warning[W002]" vpl-check detects/good.vpl detects/bad.vpl detects/warned.vpl
named "detects/bad.vpl detects/warned.vpl"

echo "── a run prints its emits, or says which file it cannot take"
ends 0 '=emit vx.out {"by":"ada"}' "" vjs-run flows/good.vjs in.json
ends 1 "" "flows/none.vjs cannot be read: " vjs-run flows/none.vjs in.json
ends 1 "" "flows/bad.vjs: " vjs-run flows/bad.vjs in.json
ends 1 "" "none.json cannot be read: " vjs-run flows/good.vjs none.json
ends 1 "" "words.txt is not JSON: " vjs-run flows/good.vjs words.txt

echo "── a run of an api flow prints what it answers, after its emits"
mkdir -p "$P/api" "$P/answers"
cat > "$P/api/order.vjs" <<'VJS'
api "POST /orders"
respond 201, {id: event.who}
emit "vx.out", {by: event.who}
VJS
cat > "$P/api/table.vjs" <<'VJS'
api "GET /table"
respond 200, "id;by\r\n1;" + event.who + "\r\n", {type: "text/csv"}
VJS
ends 0 $'=emit vx.out {"by":"ada"}\nrespond 201 {"id":"ada"}' "" vjs-run api/order.vjs in.json
ends 0 '=respond 200 "id;by\r\n1;ada\r\n" {"type":"text/csv; charset=utf-8"}' "" vjs-run api/table.vjs in.json

echo "── a golden case of an answer holds, or shows the two"
answer='{"status": 201, "body": {"id": "ada"}}'
emits='[{"subject": "vx.out", "payload": {"by": "ada"}}]'
echo "{\"flow\": \"api/order.vjs\", \"input\": {\"who\": \"ada\"}, \"expect_emits\": $emits, \"expect_respond\": $answer}" > "$P/answers/1_holds.json"
echo "{\"flow\": \"api/order.vjs\", \"input\": {\"who\": \"bob\"}, \"expect_emits\": [{\"subject\": \"vx.out\", \"payload\": {\"by\": \"bob\"}}], \"expect_respond\": $answer}" > "$P/answers/2_other.json"
echo "{\"flow\": \"api/order.vjs\", \"input\": {\"who\": \"ada\"}, \"expect_emits\": $emits, \"expect_respond\": null}" > "$P/answers/3_none.json"
ends 1 "1 passed, 2 failed" "" vjs-test answers
for line in "  ✓ 1_holds" $'  ✗ 2_other: answer mismatch\n     got:  {"body":{"id":"bob"},"status":201}\n     want: {"body":{"id":"ada"},"status":201}' \
  $'  ✗ 3_none: answer mismatch\n     got:  {"body":{"id":"ada"},"status":201}\n     want: null'; do
  holds "$S/out" "$line" && ok "it says: $line" || ko "it does not say: $line"
done

echo "── a run reads a CSV by a model, refuses it with its line, and writes one"
printf 'source "vx.in"\nROW = {id: "string", qty: "integer"}\nemit "vx.out", {rows: read_csv(text, ROW)}\n' > "$P/flows/csv_in.vjs"
printf 'source "vx.in"\nROW = {id: "string", qty: "integer"}\nemit "vx.out", write_csv(rows, ROW)\n' > "$P/flows/csv_out.vjs"
printf '%s\n' '{"text": "qty,id,note\r\n2,\"a,b\",x\r\n"}' > "$P/csv.json"
printf '%s\n' '{"text": "id,qty\na,1\nb,2,3\n"}' > "$P/wide.json"
printf '%s\n' '{"rows": [{"id": "a,b", "qty": 2}]}' > "$P/rows.json"
ends 0 '=emit vx.out {"rows":[{"id":"a,b","qty":2}]}' "" vjs-run flows/csv_in.vjs csv.json
ends 1 "" "line 3: read_csv: line 3 has 3 fields, and line 1 has 2" vjs-run flows/csv_in.vjs wide.json
ends 0 '=emit vx.out "id,qty\r\n\"a,b\",2\r\n"' "" vjs-run flows/csv_out.vjs rows.json

echo "── a run reads an XML by a model, refuses it with its line and its path, and writes one"
model='O = {o: {"@id": "string", line: [{qty: "integer"}]}}'
printf 'source "vx.in"\n%s\nemit "vx.out", read_xml(text, O)\n' "$model" > "$P/flows/xml_in.vjs"
printf 'source "vx.in"\n%s\nemit "vx.out", write_xml(doc, O)\n' "$model" > "$P/flows/xml_out.vjs"
printf '%s\n' '{"text": "<o id=\"A-1\"><note/><line><qty> 2 </qty></line></o>"}' > "$P/xml.json"
printf '%s\n' '{"text": "<o>\n<line><qty>two</qty></line>\n</o>"}' > "$P/two.json"
printf '%s\n' '{"doc": {"o": {"@id": "a&b", "line": [{"qty": 2}, null]}}}' > "$P/doc.json"
ends 0 '=emit vx.out {"o":{"@id":"A-1","line":[{"qty":2}]}}' "" vjs-run flows/xml_in.vjs xml.json
ends 1 "" 'line 3: read_xml: line 2, `o.line.qty`: a text of 3 characters is not a whole number' vjs-run flows/xml_in.vjs two.json
ends 0 '=emit vx.out "<?xml version=\"1.0\" encoding=\"UTF-8\"?><o id=\"a&amp;b\"><line><qty>2</qty></line></o>"' "" vjs-run flows/xml_out.vjs doc.json

echo "── the model of a sample is printed for a flow, and what to look at in it is said beside"
printf '%s' '<o:order xmlns:o="http://example.com/orders" id="7"><line/><customer>Ada</customer><line/></o:order>' > "$P/order.xml"
printf 'id;name;amount\n1;Ada;9,50\n2;Bo;3\n' > "$P/stock.csv"
printf '<a>\n  <b></a>\n' > "$P/open.xml"
ends 0 '=MODEL = {
  "o:order": {
    "@xmlns:o": "http://example.com/orders",
    "@id": "string",
    line: ["string"],
    customer: "string"
  }
}' '  o:order.customer' model order.xml
ends 0 '=MODEL = {
  id: "string",
  name: "string",
  amount: "string"
}' 'Read it with: read_csv(text, MODEL, {separator: ";"})' model stock.csv
ends 1 "" 'open.xml: line 2: </`a`> closes `b`' model open.xml

echo "── a run's received() is its third argument, or the moment, which is then said"
ends 0 '=emit vx.out {"at":"2027-01-01T09:30:00.000Z"}' "" vjs-run flows/at.vjs in.json 2027-01-01T10:30:00+01:00
ends 1 "" 'the instant "yesterday": ' vjs-run flows/at.vjs in.json yesterday
before=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)
at vjs-run flows/at.vjs in.json > "$S/out" 2> "$S/err"
after=$(date -u -d '+1 second' +%Y-%m-%dT%H:%M:%S.000Z)
said=$(sed -n 's/^received() is //p' "$S/err")
[ -n "$said" ] && [ "$(cat "$S/out")" = "emit vx.out {\"at\":\"$said\"}" ] && [[ ! "$said" < "$before" && "$said" < "$after" ]] \
  && ok "without it, the moment, said on the standard error: $said" || ko "printed $(cat "$S/out"), said $(cat "$S/err")"

echo "── the golden cases of a folder, tests/vjs when none is given"
ends 0 $'=  ✓ ada\n1 passed, 0 failed' "" vjs-test
ends 0 $'=  ✓ ada\n1 passed, 0 failed' "" vjs-test tests/vjs
ends 1 "2 passed, 5 failed" "" vjs-test cases
for line in "  ✓ 1_holds" "  ✗ 2_words: cases/2_words.json is not JSON: " '  ✗ 3_no_flow: the case names no "flow"' \
  '  ✗ 4_no_input: its "input_file": none.json cannot be read: ' "  ✗ 5_other_emits: emits mismatch" "  ✓ 6_holds" \
  '  ✗ 7_no_instant: the flow reads `received()`: say when its message arrived, "received": '; do
  grep -qF -- "$line" "$S/out" && ok "it says: $line" || ko "it does not say: $line"
done
ends 1 "" "no golden case in empty" vjs-test empty
ends 1 "" "none cannot be read: " vjs-test none

echo "── the pattern of credential names"
ends 0 "api[_-]?key" "" secret-pattern

echo "── what is not understood is named, with the usage, on stderr"
refused 'an argument is missing: the command is `vejas-runtime vjs-check <file>...`' vjs-check
refused 'an argument is missing: the command is `vejas-runtime vpl-check <file>...`' vpl-check
refused 'an argument is missing: the command is `vejas-runtime vjs-run <file> <input.json> [<instant>]`' vjs-run
refused 'an argument is missing: the command is `vejas-runtime vjs-run <file> <input.json> [<instant>]`' vjs-run flows/good.vjs
refused '`more` is one argument too many: the command is `vejas-runtime vjs-run <file> <input.json> [<instant>]`' vjs-run flows/good.vjs in.json 2027-01-01T09:30:00Z more
refused '`more` is one argument too many: the command is `vejas-runtime vjs-test [<dir>]`' vjs-test tests/vjs more
refused '`more` is one argument too many: the command is `vejas-runtime secret-pattern`' secret-pattern more
refused '`more` is one argument too many: the command is `vejas-runtime --version`' --version more
refused '`vjs-test` is one argument too many: the command is `vejas-runtime help`' help vjs-test
refused '`--help` is no option of `vjs-test`: the command is `vejas-runtime vjs-test [<dir>]`' vjs-test --help
refused '`vjs-tset` is no command of vejas-runtime; did you mean `vjs-test`?' vjs-tset tests/vjs
refused '`--verison` is no option of vejas-runtime; did you mean `--version`?' --verison
refused '`serve` is no command of vejas-runtime' serve
refused '`--port` is no option of vejas-runtime' --port 8686
refused 'argument 1 of vejas-runtime is empty' ""
refused 'argument 2 of vejas-runtime is empty' vjs-check ""

# an address that no later try gives ends the start, before the bus is asked
(cd "$P" && NATS_URL=nats://127.0.0.1:$BUS VEJAS_HTTP_ADDR=127.0.0.1 VEJAS_ROOT=. timeout -k 5 10 "$BIN") > "$S/out" 2> "$S/err"
code=$?
[ $code = 1 ] && holds "$S/err" 'cannot listen on 127.0.0.1: ' && ok "an address with no port: 1" \
  || ko "an address with no port: status $code: $(head -c 300 "$S/err")"

[ $fail -eq 0 ] && echo "THE COMMAND LINE DOES WHAT IT IS TOLD, OR SAYS WHAT IT DID NOT UNDERSTAND" || echo "THE COMMAND LINE IS WRONG: do not ship"
exit $fail
