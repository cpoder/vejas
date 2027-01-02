#!/bin/bash
# Files in a folder: file-poll and file-out, as docs/book/src/guides/files.md
# says, with a real bus.
#
#   BIN=path/to/vejas-runtime e2e/files.sh     (core/target/release by default)
#
# It needs nats-server, the nats CLI, curl and python3, and binds NATS_PORT
# (28421) and HTTP_PORT (28422). What it shows:
#   - the connectors and the flows of the guide, read from the page, take its
#     CSV file, publish what the page prints and write what it says;
#   - a file put back is a new message, which the flow that remembers leaves
#     out; a file that cannot be published goes to failed and is said; a file
#     with a ready file waits for it;
#   - a file that came while the bus was stopped is published once, and forty
#     files through a kill -9 of the runtime are forty messages;
#   - file-out writes the file, refuses a name, keeps or replaces a file that
#     is there, and holds its message while the folder is away;
#   - a file of 3 MB goes in three parts, as the guide declares it, and the log
#     has two lines of it;
#   - a copy from a folder to another needs no flow;
#   - the connector test answers as the page says.
set -euo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NP_PORT="${NATS_PORT:-28421}"; HP="${HTTP_PORT:-28422}"
NURL=nats://127.0.0.1:$NP_PORT; H=http://127.0.0.1:$HP
PAGE=docs/book/src/guides/files.md
ports_free "$NP_PORT" "$HP" || exit 1

S=$(mktemp -d); R=$S/root; D=$S/data
mkdir -p "$R/flows" "$R/connectors" "$S/bus" "$S/page" \
  "$D"/{in,scans,out,rep,latin,stock,copy-from,copy-to}
RT=""; NP=""; SUBS=""; fail=0
ok(){ echo "✓ $1"; }
ko(){ echo "✗ $1"; fail=1; }
cleanup(){
  kill $RT $NP $SUBS 2>/dev/null || true
  wait $RT $NP $SUBS 2>/dev/null || true
  chmod -R u+w "$S" 2>/dev/null || true
  rm -rf "$S"
}
trap cleanup EXIT

# wait_for SECONDS CMD...: until CMD succeeds, or SECONDS have passed
wait_for(){
  local until=$(($(now_ms) + $1 * 1000)); shift
  while ! "$@" > /dev/null 2>&1; do
    [ "$(now_ms)" -lt "$until" ] || return 1
    sleep 0.2
  done
}
# what is on the stream: how many messages of a subject, and the last one
count(){ nats -s $NURL stream subjects VEJAS --json 2>/dev/null \
  | python3 -c 'import json,sys; print((json.load(sys.stdin) or {}).get(sys.argv[1], 0))' "$1"; }
last(){ nats -s $NURL stream get VEJAS --last-for "$1" --json \
  | python3 -c 'import base64,json,sys; print(base64.b64decode(json.load(sys.stdin)["data"]).decode())'; }
counts(){ [ "$(count "$1")" = "$2" ]; }
field(){ python3 -c 'import json,sys; print(json.loads(sys.argv[1])[sys.argv[2]], end="")' "$1" "$2"; }
there(){ [ -e "$1" ]; }
gone(){ [ ! -e "$1" ]; }
logged(){ matches -F -- "$1" < "$S/rt.log"; }
# the page prints TEXT, and the runtime logs it (with its folders for /data)
said(){
  matches -F -- "$1" < "$PAGE" || { ko "the page does not say: $1"; return; }
  wait_for 20 logged "${1//\/data\//$D/}" && ok "said: $1" || ko "not in the log: $1"
}
letters(){ curl -s -m 5 $H/dlq | python3 -c 'import json,sys
for d in json.load(sys.stdin)["dead_letters"]: print(d["last_error"])'; }
is_letter(){ letters | matches -F -x -- "$1"; }
pub(){ nats -s $NURL pub "$1" "$2" > /dev/null 2>&1; }
# put FILE FOLDER NAME: written aside, then renamed into place
put(){ cp "$1" "$S/aside" && mv "$S/aside" "$2/$3"; }

# ---- the declarations, read from the page -------------------------------

# each block that begins with "# connector: name" or "# flow: name" is a file;
# the second flow of one name gets the suffix .second; ```csv and ```json too
python3 - "$PAGE" "$S/page" <<'EOF'
import re, sys
page, out = open(sys.argv[1]).read(), sys.argv[2]
seen = set()
for lang, block in re.findall(r'^```(\w*)\n(.*?)^```$', page, re.M | re.S):
    head = re.match(r'# (connector|flow): (\w+)\n', block)
    if head:
        name = f'{head[1]}.{head[2]}'
        if name in seen:
            name += '.second'
        seen.add(name)
    elif lang in ('csv', 'json'):
        name = lang
    else:
        continue
    open(f'{out}/{name}', 'w').write(block)
EOF
declare_connector(){ sed "s#file:///data/#file://$D/#" "$S/page/connector.$1" > "$R/connectors/$1.vjs"; }
declare_connector orders_in; declare_connector scans_in; declare_connector slips_out
declare_connector stock_in
printf 'INTERVAL_SECS = 1\nSETTLE_SECS = 0\n' >> "$R/connectors/stock_in.vjs"
cp "$S/page/flow.stock" "$R/flows/stock.vjs"
printf 'INTERVAL_SECS = 1\nSETTLE_SECS = 1\n' >> "$R/connectors/orders_in.vjs"
printf 'INTERVAL_SECS = 1\n' >> "$R/connectors/scans_in.vjs"
cp "$S/page/flow.orders" "$R/flows/orders.vjs"
cp "$S/page/flow.order_slips" "$R/flows/order_slips.vjs"

# connectors of this script's own: what the page says in words
connector(){ # NAME DRIVER FOLDER SUBJECT [LINE...]
  local name=$1 driver=$2 folder=$3 subject=$4; shift 4
  { printf 'driver "%s"\nURL = "file://%s"\nSUBJECT = "%s"\n' "$driver" "$folder" "$subject"
    [ $# = 0 ] || printf '%s\n' "$@"; } > "$R/connectors/$name.vjs"
}
quick=('INTERVAL_SECS = 1' 'SETTLE_SECS = 0' 'AFTER = "done"')
connector reports_in file-poll "$D/rep" vx.reports.file 'BODY = "json"' "${quick[@]}"
connector latin_in file-poll "$D/latin" vx.latin.file 'BODY = "text"' 'CHARSET = "windows-1252"' "${quick[@]}"
connector kept_out file-out "$D/out" vx.kept 'BODY = "text"' 'CHARSET = "windows-1252"' 'EXISTS = "refuse"'
connector copy_in file-poll "$D/copy-from" vx.copy 'BODY = "base64"' "${quick[@]}"
connector copy_out file-out "$D/copy-to" vx.copy 'BODY = "base64"'

# ---- the bus and the runtime --------------------------------------------

bus(){
  nats-server -js -sd "$S/bus" -a 127.0.0.1 -p "$NP_PORT" >> "$S/nats.log" 2>&1 & NP=$!
  wait_for 20 nats -s $NURL server check connection || { echo "no bus" >&2; exit 1; }
}
healthy(){ curl -sf -o /dev/null -m 2 $H/healthz; }
start(){
  NATS_URL=$NURL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$HP \
    "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  wait_for 30 healthy || { echo "✗ the runtime does not start"; tail -30 "$S/rt.log"; exit 1; }
}
consumes(){ wait_for 30 logged "$1" || { echo "✗ not started: $1"; tail -30 "$S/rt.log"; exit 1; }; }
bus
nats -s $NURL sub vx.orders --raw > "$S/orders" 2>/dev/null & SUBS=$!
start
consumes '[connector:orders_in] taking'
consumes '[connector:stock_in] taking'
consumes 'flow:stock (vjs, native) consuming'
consumes '[connector:slips_out] consuming'
consumes '[connector:kept_out] consuming'
consumes '[connector:copy_out] consuming'
consumes 'flow:orders (vjs, native) consuming'
consumes 'flow:order_slips (vjs, native) consuming'

echo "── the connector test, on empty folders"
for name in orders_in slips_out; do
  got=$(curl -s -m 20 -w '\n%{http_code}' -H 'Content-Type: application/json' \
    -d "{\"file\": \"connectors/$name.vjs\"}" $H/connectors/test)
  got="${got##*$'\n'} ${got%$'\n'*}"
  matches -F -x -- "$got" < "$PAGE" && ok "$name: $got" || ko "$name answered: $got"
done

echo "── the CSV file of the page"
put "$S/page/csv" "$D/in" orders-17.csv
wait_for 20 there "$D/in/done/orders-17.csv" && wait_for 20 counts vx.orders 2 \
  || ko "the file was not taken"
PRINTED=$(sed -n 's/^vx\.orders\.file //p' "$PAGE")
python3 -c 'import json,sys
a, b = (json.loads(x) for x in sys.argv[1:])
a.pop("modified"), b.pop("modified")
sys.exit(a != b)' "$(last vx.orders.file)" "$PRINTED" \
  && ok "the file's message is the page's, its time aside" || ko "published: $(last vx.orders.file)"
for seq in 1 2; do
  want=$(sed -n 's/^vx\.orders //p' "$PAGE" | sed -n "${seq}p")
  wait_for 10 grep -x -F -- "$want" "$S/orders" && ok "sent: $want" || ko "not sent: $want"
done
wait_for 20 there "$D/out/order-A-2.json" || ko "no slip"
[ "$(cat "$D/out/order-A-1.json")" = "$(cat "$S/page/json")" ] && ok "order-A-1.json holds what the page prints" \
  || ko "order-A-1.json: $(cat "$D/out/order-A-1.json" 2>&1)"

mv "$D/in/done/orders-17.csv" "$D/in/"
wait_for 20 counts vx.orders.file 2 && wait_for 20 counts vx.orders 4 \
  && ok "the file put back is a new message" || ko "put back: $(count vx.orders.file) messages"

echo "── what cannot be published"
printf 'id,amount\nZo\xe9,1\n' > "$S/latin"
put "$S/latin" "$D/in" latin.csv
wait_for 20 there "$D/in/failed/latin.csv" && ok "a file that is no UTF-8 is under failed" || ko "latin.csv"
said '"latin.csv" goes to "failed": these bytes are no utf-8 from byte 13'
curl -s -m 5 "$H/events?limit=50" | matches -F 'these bytes are no utf-8 from byte 13' \
  && ok "the failure is among the events" || ko "the failure is not among the events"
printf 'not json' > "$S/bad"; put "$S/bad" "$D/rep" bad.json
{ printf '"'; head -c 1200000 /dev/zero | tr '\0' a; printf '"'; } > "$S/big"; put "$S/big" "$D/rep" big.json
said '"bad.json" goes to "failed": BODY is "json", and the file is no JSON: expected ident at line 1 column 2'
said '"big.json" goes to "failed": more than a message of the bus takes: 1200002 bytes, 1048491 at most'
printf 'Zo\xe9' > "$S/zoe"; put "$S/zoe" "$D/latin" zoe.txt
wait_for 20 counts vx.latin.file 1 && [ "$(field "$(last vx.latin.file)" body)" = 'Zoé' ] \
  && ok "CHARSET reads windows-1252" || ko "the windows-1252 file"

echo "── a file with a ready file"
printf '%%PDF-1.4 x\n' > "$S/pdf"; put "$S/pdf" "$D/scans" a.pdf
sleep 3
[ -e "$D/scans/a.pdf" ] && [ "$(count vx.scans.file)" = 0 ] && ok "without its ready file it waits" \
  || ko "taken without its ready file"
: > "$D/scans/a.pdf.done"
wait_for 20 counts vx.scans.file 1 && wait_for 20 gone "$D/scans/a.pdf" && wait_for 20 gone "$D/scans/a.pdf.done" \
  && [ "$(field "$(last vx.scans.file)" body)" = JVBERi0xLjQgeAo= ] \
  && ok "with it, published as base64 and both removed" || ko "the ready file"

echo "── the flow that remembers"
cp "$S/page/flow.orders.second" "$R/flows/orders.vjs"
curl -s -m 20 -o /dev/null -X POST $H/reload
restarted(){ [ "$(grep -c 'flow:orders (vjs, native) consuming' "$S/rt.log")" -ge 2 ]; }
wait_for 20 restarted || ko "the flow did not start again"
put "$S/page/csv" "$D/in" orders-19.csv
wait_for 20 counts vx.orders 6 && ok "a new file: two orders" || ko "new file: $(count vx.orders) orders"
wait_for 20 there "$D/in/done/orders-19.csv"
mv "$D/in/done/orders-19.csv" "$D/in/"
wait_for 20 counts vx.orders.file 4 && wait_for 20 there "$D/in/done/orders-19.csv" || ko "put back"
sleep 2
[ "$(count vx.orders)" = 6 ] && ok "put back: published, and the flow sends nothing" \
  || ko "put back: $(count vx.orders) orders"

echo "── the bus stopped while a file is there"
kill "$NP"; wait "$NP" 2>/dev/null || true
put "$S/page/csv" "$D/in" orders-20.csv
sleep 3
[ -e "$D/in/orders-20.csv" ] && ok "the file stays while the bus is away" || ko "the file left"
bus
wait_for 60 there "$D/in/done/orders-20.csv" && wait_for 30 counts vx.orders 8 || ko "not taken after the bus came back"
sleep 3
[ "$(count vx.orders.file)" = 5 ] && ok "published once" || ko "published: $(count vx.orders.file) for 5"

echo "── forty files through a kill -9"
kill -9 "$RT"; wait "$RT" 2>/dev/null || true
for i in $(seq 1 40); do printf '{"n": %s}\n' "$i" > "$D/rep/k$i.json"; done
done_files(){ find "$D/rep/done" -name 'k*.json*' 2>/dev/null | wc -l; }
some_done(){ [ "$(done_files)" -ge 3 ]; }
before=$(count vx.reports.file)
start
wait_for 60 some_done || ko "nothing was taken"
kill -9 "$RT"; wait "$RT" 2>/dev/null || true
echo "  killed with $(done_files) of 40 put away"
start
all_done(){ [ "$(done_files)" = 40 ]; }
wait_for 90 all_done || ko "files left: $(ls "$D/rep")"
wait_for 20 counts vx.reports.file $((before + 40)) && ok "forty files, forty messages, every file under done" \
  || ko "$(($(count vx.reports.file) - before)) messages for 40 files"

echo "── file-out"
pub vx.slips '{"name": "x.json", "body": 1}'; wait_for 20 there "$D/out/x.json"
pub vx.slips '{"name": "x.json", "body": {"v": 2}}'
holds(){ [ "$(cat "$1")" = "$2" ]; }
wait_for 20 holds "$D/out/x.json" '{"v": 2}' && ok "EXISTS = replace writes over the file" || ko "replace"
pub vx.kept '{"name": "note.txt", "body": "Café"}'; wait_for 20 there "$D/out/note.txt"
[ "$(od -An -tx1 "$D/out/note.txt" | tr -d ' \n')" = 436166e9 ] && ok "CHARSET writes windows-1252" || ko "note.txt"
pub vx.kept '{"name": "note.txt", "body": "Café"}'
pub vx.kept '{"name": "note.txt", "body": "other"}'
pub vx.slips '{"name": "../x.json", "body": 1}'
for line in '"note.txt" is there with another content, and EXISTS is "refuse"' \
  '"../x.json" is no name of a file: it holds a / or a \'; do
  matches -F -- "$line" < "$PAGE" && wait_for 20 is_letter "$line" && ok "a dead letter: $line" || ko "no letter: $line"
done
[ "$(letters | wc -l)" = 2 ] && ok "the same content again is done: two letters in all" || ko "letters: $(letters)"

mv "$D/out" "$D/out.away"
pub vx.slips '{"name": "held.json", "body": 1}'
said 'held while its system is down: "held.json" cannot be written: No such file or directory (os error 2)'
mv "$D/out.away" "$D/out"
wait_for 60 there "$D/out/held.json" && ok "the folder back, the file is written" || ko "held.json"

echo "── a folder that is away, and one that keeps its files"
mv "$D/in" "$D/in.away"
said 'the folder /data/in cannot be read: No such file or directory'
mv "$D/in.away" "$D/in"
if [ "$(id -u)" = 0 ]; then
  echo "  (as root a folder refuses nothing: not played)"
else
  # written first, then the folder lets nothing move
  printf 'id,amount\n' > "$S/r"; put "$S/r" "$D/in" r.csv; chmod a-w "$D/in"
  want='"r.csv" is published, and it cannot be put away: Permission denied (os error 13). The other files wait until it can'
  matches -F -- '"r.csv" is published, and it cannot be put away:' < "$PAGE" || ko "the page does not say r.csv"
  wait_for 20 logged "$want" && ok "said: $want" || ko "not said: $want"
  chmod u+w "$D/in"
  wait_for 20 there "$D/in/done/r.csv" && ok "moved once the folder lets it" || ko "r.csv"
fi

echo "── a file larger than a message"
# 3,000 records of 1,000 bytes: three parts of 1,000
python3 -c 'print("id,amount"); [print(f"{n:0>997},1") for n in range(1, 3001)]' > "$S/stock"
put "$S/stock" "$D/stock" stock.csv
wait_for 60 there "$D/stock/done/stock.csv" || ko "the large file was not taken"
said '"stock.csv" is cut in 3 parts: 3000010 bytes'
said '"stock.csv": its last part, 3, is stored'
[ "$(grep -c '"stock.csv"' "$S/rt.log")" = 2 ] && ok "two lines of it" || ko "lines: $(grep -c '"stock.csv"' "$S/rt.log")"
wait_for 60 counts vx.stock.item 3000 && wait_for 20 counts vx.stock.done 1 && counts vx.stock.file 3 \
  && ok "three parts, 3,000 items, one end" \
  || ko "parts $(count vx.stock.file), items $(count vx.stock.item), ends $(count vx.stock.done)"
last vx.stock.file | python3 -c 'import json,sys
e = json.load(sys.stdin)
assert (e["part"], e["last"], e["first_record"], e["size"]) == (3, True, 2001, 3000010), e.keys()
assert e["body"].startswith("id,amount\n" + "0" * 993 + "2001,1\n") and e["body"].count("\n") == 1001' \
  && ok "the third is the last one, with the header" || ko "the third part"
[ "$(last vx.stock.done)" = '{"name":"stock.csv","parts":3}' ] && ok "the end says three parts" || ko "$(last vx.stock.done)"

echo "── a copy from a folder to another, with no flow"
head -c 4096 /dev/urandom > "$S/bytes"; put "$S/bytes" "$D/copy-from" blob.bin
wait_for 20 there "$D/copy-to/blob.bin" && cmp -s "$S/bytes" "$D/copy-to/blob.bin" \
  && ok "the same bytes" || ko "the copy"

if [ $fail = 0 ]; then
  echo "FILES ARE TAKEN AND WRITTEN AS THE GUIDE SAYS"
else
  tail -40 "$S/rt.log"
  echo "FILES REGRESSION — do not ship"
fi
exit $fail
