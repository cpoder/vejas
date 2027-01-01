#!/bin/bash
# Wait for several messages, as docs/book/src/guides/wait-for-several.md says,
# with a real bus.
#
#   BIN=path/to/vejas-runtime e2e/wait-for-several.sh     (core/target/release by default)
#
# It needs nats-server, the nats CLI, curl and python3, and binds NATS_PORT
# (28431) and HTTP_PORT (28432). The units and the flow are read from the page.
# What it shows:
#   - three messages of an order, the order last, give what the page prints;
#   - the three in another order, and a second payment, give one message;
#   - an order sent twice, or all three sent again, ships once;
#   - what came before a kill -9 still waits after it;
#   - a key that one source writes otherwise is renamed and converted;
#   - each order gives ready or late: late when a message is missing, or when
#     the first and the last are too far apart;
#   - the lines of an order are waited for by their number.
set -euo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NP_PORT="${NATS_PORT:-28431}"; HP="${HTTP_PORT:-28432}"
NURL=nats://127.0.0.1:$NP_PORT; H=http://127.0.0.1:$HP
PAGE=docs/book/src/guides/wait-for-several.md
ports_free "$NP_PORT" "$HP" || exit 1

S=$(mktemp -d); R=$S/root
mkdir -p "$R/flows" "$R/detects" "$S/bus"
RT=""; NP=""; SUBS=""; fail=0
ok(){ echo "✓ $1"; }
ko(){ echo "✗ $1"; fail=1; }
cleanup(){
  kill $RT $NP $SUBS 2>/dev/null || true
  wait $RT $NP $SUBS 2>/dev/null || true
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

# ---- the units and the flow, read from the page --------------------------

# ready.vpl as the page gives it, in two parts; short.vpl, the same with 3
# seconds in place of the hour; bank.vpl, with the payments of the page's
# BankLine; and lines.vpl, from the sentence on the lines of an order
python3 - "$PAGE" "$S" <<'EOF'
import re, sys
page, out = open(sys.argv[1]).read(), sys.argv[2]
blocks = re.findall(r'^```(\w*)\n(.*?)^```$', page, re.M | re.S)
vpl = [text for lang, text in blocks if lang == 'vpl']
ready = next(text for text in vpl if text.startswith('# detect: ready'))
late = next(text for text in vpl if 'NOT Ready' in text)
bank = next(text for text in vpl if 'event BankLine' in text)
unit = ready + '\n' + late
def write(name, text):
    open(f'{out}/root/detects/{name}.vpl', 'w').write(text)
write('ready', unit)
assert unit.count('within 1h') == 2
write('short', unit.replace('within 1h', 'within 3s').replace('vx.shop.', 'vx.short.'))
event, stream = bank.split('\n\n', 1)
payment = re.compile(r'event Payment:\n(?:    .*\n)+')
payments = re.compile(r'stream Payments = Payment\n(?:    .*\n)+')
assert payment.search(unit) and payments.search(unit)
renamed = payments.sub(lambda _: stream, payment.sub(lambda _: event + '\n', unit))
write('bank', renamed.replace('vx.shop.', 'vx.bank.'))
said = re.search(r'write `(Order as o -> all Line\s+as\s+l)`\s+and\s+`(\.where\(count\(l\)\s+==\s+o\.lines\))`', page)
assert said, 'the sentence on the lines of an order'
write('lines', f'''connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)
event Order:
    order_id: str
    lines: int
event Line:
    order_id: str
    sku: str
stream Orders = Order.from(Bus, topic: "vx.lines.order")
stream Lines = Line.from(Bus, topic: "vx.lines.line")
pattern Whole =
    {" ".join(said[1].split())}
    within 1h
    partition by order_id
stream Done = Whole
    {" ".join(said[2].split())}
    .emit(order_id: o.order_id, lines: count(l))
    .to(Bus, topic: "vx.lines.done")
''')
flow = next(text for lang, text in blocks if text.startswith('# flow: ship'))
open(f'{out}/root/flows/ship.vjs', 'w').write(flow)
# the messages that the page prints, one file for what is sent and one for what comes
texts = [text for lang, text in blocks if lang == 'text']
open(f'{out}/sent', 'w').write(texts[0])
open(f'{out}/comes', 'w').write(texts[1] + texts[2])
EOF

# ---- the bus and the runtime --------------------------------------------

bus(){
  nats-server -js -sd "$S/bus" -a 127.0.0.1 -p "$NP_PORT" >> "$S/nats.log" 2>&1 & NP=$!
  wait_for 20 nats -s $NURL server check connection || { echo "no bus" >&2; exit 1; }
}
running(){ curl -sf -m 2 $H/topology | python3 -c 'import json,sys
units = json.load(sys.stdin)["detects"]
sys.exit(not (len(units) == 4 and all(u["status"] == "running" for u in units)))'; }
start(){
  NATS_URL=$NURL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$HP VEJAS_IDLE_CLOSE_SECS=1 \
    "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  wait_for 60 running || { echo "✗ the units do not run"; tail -30 "$S/rt.log"; exit 1; }
}
pub(){ nats -s $NURL pub "$1" "$2" > /dev/null 2>&1; }
# ORDER [VALUE], on vx.shop unless ON says another
order(){ pub "${ON:-vx.shop}.order" "{\"order_id\":\"$1\",\"total\":40}"; }
payment(){ pub "${ON:-vx.shop}.payment" "{\"order_id\":\"$1\",\"amount\":${2:-40}}"; }
stock(){ pub "${ON:-vx.shop}.stock" "{\"order_id\":\"$1\",\"shelf\":\"K7\"}"; }
# what comes on a subject, one message a line
listen(){ nats -s $NURL sub "$1" --raw > "$S/$1" 2>/dev/null & SUBS="$SUBS $!"; }
number(){ awk -v text="$2" 'index($0, text) { n++ } END { print n + 0 }' "$S/$1"; }
numbers(){ [ "$(number "$1" "$2")" = "$3" ]; }
# SUBJECT ORDER N WHAT: N messages of SUBJECT say this order, and no more come
gives(){
  if wait_for 20 numbers "$1" "\"order_id\":\"$2\"" "$3" && sleep 0.5 && numbers "$1" "\"order_id\":\"$2\"" "$3"
  then ok "$4"; else ko "$4: $(number "$1" "\"order_id\":\"$2\"") of $3 on $1"; fi
}
timeless(){ sed -E 's/"timestamp":"[^"]*"/"timestamp":""/'; }
# SUBJECT [WHERE]: the page prints a message of SUBJECT, and it came on WHERE
printed(){
  local line; line="$(awk -v s="$1" '$1 == s { sub(/^[^ ]* /, ""); print }' "$S/comes" | timeless)"
  [ -n "$line" ] && timeless < "$S/${2:-$1}" | matches -F -x -- "$line" \
    && ok "as the page prints it: $1" || ko "${2:-$1} says $(cat "$S/${2:-$1}"), the page $line"
}

bus
for subject in vx.shop.{ready,ship} vx.short.{ready,late} vx.bank.ready vx.lines.done; do listen $subject; done
start

# ---- one message once all are there --------------------------------------

while read -r subject payload; do pub "$subject" "$payload"; done < "$S/sent"
gives vx.shop.ready A-1 1 "the three messages of the page give one"
gives vx.shop.ship A-1 1 "the flow ships the order"
printed vx.shop.ready; printed vx.shop.ship

stock A-3; order A-3; payment A-3 10; payment A-3 30
order A-4; payment A-4; payment A-4 41; stock A-4
payment A-5; order A-5; payment A-5 41; stock A-5
gives vx.shop.ready A-3 1 "the payment last, then a second one: one message"
gives vx.shop.ready A-4 1 "two payments before the stock's answer: one message"
gives vx.shop.ready A-5 1 "a payment before the order and one after: one message"

order A-6; order A-6; payment A-6; stock A-6
gives vx.shop.ship A-6 1 "an order sent twice ships once"
order A-1; payment A-1; stock A-1
gives vx.shop.ready A-1 2 "all three sent again: another message"
gives vx.shop.ship A-1 1 "the flow leaves it out"

# ---- across a kill -9 ----------------------------------------------------

order A-7; payment A-7
sleep 1; kill -9 $RT; wait $RT 2>/dev/null || true
start
stock A-7
gives vx.shop.ready A-7 1 "what came before a kill -9 still waits after it"

# ---- a key that one source writes otherwise ------------------------------

ON=vx.bank; order 17; pub vx.bank.payment '{"ref":17,"amount":40}'; stock 17
gives vx.bank.ready 17 1 "the bank's number is the order's"

# ---- ready, or late --------------------------------------------------------

ON=vx.short
order A-2; stock A-2
order B-1; order B-1; payment B-1; stock B-1
stock B-2; sleep 2; order B-2; sleep 2; payment B-2
gives vx.short.late A-2 1 "an order that is not paid is late"
printed vx.shop.late vx.short.late
gives vx.short.late B-2 1 "one whose first and last messages are too far apart is late"
numbers vx.short.ready A-2 0 && numbers vx.short.ready B-2 0 && ok "neither was ready" || ko "$(cat "$S/vx.short.ready")"
numbers vx.short.late B-1 0 && ok "one that was ready is not late, sent twice or not" || ko "$(cat "$S/vx.short.late")"

# ---- as many lines as the order says -------------------------------------

pub vx.lines.order '{"order_id":"L-1","lines":3}'
for sku in a b; do pub vx.lines.line "{\"order_id\":\"L-1\",\"sku\":\"$sku\"}"; done
sleep 1; numbers vx.lines.done '"order_id":"L-1"' 0 && ok "two lines of three: nothing yet" || ko "$(cat "$S/vx.lines.done")"
pub vx.lines.line '{"order_id":"L-1","sku":"c"}'
gives vx.lines.done L-1 1 "the third line completes the order"

[ $fail = 0 ] && echo "✓ all passed" || { tail -20 "$S/rt.log"; exit 1; }
