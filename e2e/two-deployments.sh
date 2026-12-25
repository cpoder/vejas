#!/bin/bash
# Two deployments on one bus keep their own leases, state and letters: a
# deployment is its stream and its subject root.
#
#   T1  two runtimes, two streams, two roots, the same package in both: a rule
#       with state, a flow that remembers, a promoted literal, a dead letter in
#       each, and a purge in one that leaves the other its own
#   T2  a deployment with another stream name, which ran before on the VEJAS_
#       buckets, takes what they hold; a new one beside the default deployment
#       takes nothing
#   T3  a copy stopped by kill -9 half way is made again, whole
#   T4  with OLD_BIN, the release before: what a runtime of VEJAS_STREAM=OLD
#       left, this one goes on with. For a release before whose detect snapshots
#       name their stream: those of 0.8.0 do not, and are not copied
#
#   e2e/two-deployments.sh     (after cargo build --release --manifest-path core/Cargo.toml)
#   VEJAS_BIN=path e2e/two-deployments.sh      another build of the runtime
#   OLD_BIN=path e2e/two-deployments.sh        with T4
#   PORT_BASE=26300 e2e/two-deployments.sh     ports from there, else free ones
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
BIN="${VEJAS_BIN:-$BIN}"
NATSD="${NATSD:-$(command -v nats-server || echo "$HOME/.local/bin/nats-server")}"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path core/Cargo.toml" >&2; exit 1; }
[ -x "$NATSD" ] && [ -x "$NATS" ] || { echo "need nats-server and the nats CLI" >&2; exit 1; }

WORK="$(mktemp -d)"
declare -A PID HTTP
NP=""; URL=""
fail=0
ok()  { echo "  ✓ $1"; }
bad() { echo "  ✗ $1"; fail=1; }
cleanup() {
  for p in "${PID[@]}" "$NP"; do [ -n "$p" ] && kill -9 "$p" 2>/dev/null; done
  wait 2>/dev/null
  rm -rf "$WORK"
}
trap cleanup EXIT

NEXT_PORT="${PORT_BASE:-}"
port() { # sets P: the next port from PORT_BASE, or a free one
  if [ -n "$NEXT_PORT" ]; then
    P=$NEXT_PORT; NEXT_PORT=$((NEXT_PORT + 1))
    ports_free "$P" || exit 1
  else
    P=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
  fi
}
n() { "$NATS" -s "$URL" "$@" 2>/dev/null; }
bus() { # a new, empty bus
  if [ -n "$NP" ]; then kill "$NP" 2>/dev/null; wait "$NP" 2>/dev/null; fi
  port; URL="nats://127.0.0.1:$P"
  "$NATSD" -js -sd "$(mktemp -d "$WORK/nats.XXXXXX")" -a 127.0.0.1 -p "$P" > "$WORK/nats.log" 2>&1 & NP=$!
  for _ in $(seq 100); do n account info > /dev/null && return 0; sleep 0.1; done
  echo "nats-server did not start" >&2; exit 1
}
# start NAME STREAM ROOT WORKSPACE [BINARY] [NAME=VALUE...]
start() {
  local name=$1 stream=$2 root=$3 ws=$4 bin=${5:-$BIN}
  shift 4; [ $# -gt 0 ] && shift
  port; HTTP[$name]="http://127.0.0.1:$P"
  env NATS_URL="$URL" VEJAS_STREAM="$stream" VEJAS_SUBJECT_ROOT="$root" VEJAS_ROOT="$ws" \
    VEJAS_HTTP_ADDR="127.0.0.1:$P" VEJAS_CLUSTER=1 VEJAS_INSTANCE="$name" VEJAS_SNAPSHOT_SECS=1 \
    VEJAS_LEASE_TTL_SECS=10 "$@" "$bin" >> "$WORK/$name.log" 2>&1 & PID[$name]=$!
}
stop() { kill "${PID[$1]}" 2>/dev/null; wait "${PID[$1]}" 2>/dev/null; PID[$1]=""; }
# until SECONDS COMMAND...: the command, again until it succeeds
until_ok() {
  local end=$((SECONDS + $1)); shift
  while ! "$@" > /dev/null 2>&1; do [ $SECONDS -lt $end ] || return 1; sleep 0.2; done
}
workspace() { # DIR ROOT: the same package, on that root
  mkdir -p "$1/packages/shop/flows" "$1/packages/shop/detects"
  cat > "$1/packages/shop/flows/mark.vjs" <<VJS
# flow: mark
LEVEL = 1
source "$2.mark"
if seen(event.key):
    emit "$2.out", {key: event.key, level: LEVEL, dup: true}
else:
    emit "$2.out", {key: event.key, level: LEVEL, dup: false}
    remember event.key for "1h"
end
VJS
  cat > "$1/packages/shop/detects/pair.vpl" <<VPL
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Opened:
    id: str
event Closed:
    id: str

stream Opens = Opened
    .from(Bus, topic: "$2.opened")

stream Closes = Closed
    .from(Bus, topic: "$2.closed")

stream Pair = Opened as o
    -> Closed where id == o.id as c
    .within(10m)
    .emit(id: c.id)
VPL
}
# the body of the last message of STREAM on SUBJECT
last() {
  n req "\$JS.API.STREAM.MSG.GET.$1" "{\"last_by_subj\":\"$2\"}" --raw |
    python3 -c 'import base64, json, sys; print(base64.b64decode(json.load(sys.stdin)["message"]["data"]).decode())' 2>/dev/null
}
count() { n stream info "$1" -j | python3 -c 'import json, sys; print(json.load(sys.stdin)["state"]["messages"])' 2>/dev/null; }
status() { curl -s -m 5 "${HTTP[$1]}/topology" | python3 -c 'import json, sys
for u in [u for kind in json.load(sys.stdin).values() if isinstance(kind, list) for u in kind]:
    if u["name"] == sys.argv[1]: print(u["status"], u.get("held_by", "-"))' "$2"; }
is() { status "$1" "$2" | matches "^$3"; }
up() { # NAME: its rule runs and its flow runs
  until_ok 60 is "$1" detect:shop:pair running && until_ok 60 is "$1" flow:shop:mark running
}
letters() { # NAME: how many, then the subject each died on
  curl -s -m 5 "${HTTP[$1]}/dlq" | python3 -c 'import json, sys
l = json.load(sys.stdin)["dead_letters"]
print(len(l), *[x["original_subject"] for x in l])'
}
has() { [ "$(letters "$1")" = "$2" ]; }
purge() { curl -s -m 5 -X POST -H 'Content-Type: application/json' -d '{"all":true}' "${HTTP[$1]}/dlq/purge" > /dev/null; }
promote() { curl -s -m 10 -X POST -H 'Content-Type: application/json' \
  -d '{"file":"packages/shop/flows/mark.vjs","name":"LEVEL","key":"-","value":2}' "${HTTP[$1]}/surface/set" | matches '"versioned":true'; }
# mark STREAM ROOT KEY: publish the key, and print what the flow said of it
mark() {
  local before; before=$(count "$1")
  n pub "$2.mark" "{\"key\":\"$3\"}" > /dev/null
  until_ok 30 said "$1" "$2" "$3" "${before:-0}" && last "$1" "$2.out"
}
said() { [ "$(count "$1")" -ge $(($4 + 2)) ] && last "$1" "$2.out" | matches "\"$3\""; }
alerted() { last "$1" "$2.detect.shop.pair.Pair" | matches "$3"; }
names() { { n kv ls --names; n stream ls -a --names; n object ls --names; } | tr -d ' '; }

echo "── T1 two deployments, the same package, one bus"
bus
workspace "$WORK/a" twa; workspace "$WORK/b" twb
start a TWA twa "$WORK/a"; start b TWB twb "$WORK/b"
up a && up b && ok "each runs its own rule and flow" || bad "a: $(status a detect:shop:pair) b: $(status b detect:shop:pair) $(tail -3 "$WORK/b.log")"
start a2 TWA twa "$WORK/a"
until_ok 30 is a2 detect:shop:pair 'standby a$' && ok "a second instance of one stands by, and says who holds the rule" \
  || bad "a2: $(status a2 detect:shop:pair)"
stop a2
for d in "TWA twa" "TWB twb"; do
  set -- $d
  n pub "$2.opened" '{"event_type":"Opened","id":"p1"}' > /dev/null
  n pub "$2.closed" '{"event_type":"Closed","id":"p1"}' > /dev/null
  until_ok 30 alerted "$1" "$2" p1 && ok "$1: its rule alerts on $2.detect.shop.pair.Pair" || bad "$1: no alert"
done
mark TWA twa k1 | matches '"dup":false' && mark TWB twb k1 | matches '"dup":false' && ok "each remembers its own keys" || bad "a key of one is known to the other"
promote a && until_ok 30 is a flow:shop:mark running || bad "no promote in a"
sleep 2
mark TWA twa k2 | matches '"level":2' && mark TWB twb k2 | matches '"level":1' && ok "a literal promoted in one stays there" || bad "the promoted literal: $(last TWA twa.out) $(last TWB twb.out)"
n pub twa.opened 'not json' > /dev/null; n pub twb.opened 'not json' > /dev/null
until_ok 30 has a '1 twa.opened' && until_ok 30 has b '1 twb.opened' && ok "each sees its own dead letter" || bad "letters: a $(letters a), b $(letters b)"
purge a
has a '0' && has b '1 twb.opened' && ok "a purge in one leaves the other its own" || bad "after the purge: a $(letters a), b $(letters b)"
names > "$WORK/names"
grep -q '^VEJAS' "$WORK/names" && bad "a name of the default: $(grep '^VEJAS' "$WORK/names" | tr '\n' ' ')" || ok "nothing is kept under a VEJAS name"

# what T2 fills the VEJAS_ buckets with: a's version and its remembered key
VKEY=$(n kv ls TWA_VERSIONS | tr -d ' ' | grep -v '^_' | head -1)
n kv get TWA_VERSIONS "$VKEY" --raw > "$WORK/version"
SEEN=$(n kv ls --names | tr -d ' ' | grep '^TWA_SEEN_')
SKEY=$(n kv ls "$SEEN" | tr -d ' ' | head -1)
n kv get "$SEEN" "$SKEY" --raw > "$WORK/seen"
stop a; stop b

echo "── T2 what a deployment of another stream name kept under the VEJAS_ names"
bus
# OLD ran: its stream holds a message, its buckets have the default names
n stream add OLD --subjects 'twa.>' --defaults > /dev/null; n pub twa.before x > /dev/null
n kv add VEJAS_VERSIONS --history 64 > /dev/null; n kv put VEJAS_VERSIONS "$VKEY" "$(cat "$WORK/version")" > /dev/null
n kv add "VEJAS_SEEN_${SEEN#TWA_SEEN_}" --ttl 1h > /dev/null; n kv put "VEJAS_SEEN_${SEEN#TWA_SEEN_}" "$SKEY" "$(cat "$WORK/seen")" > /dev/null
start old OLD twa "$WORK/a"
up old || bad "OLD does not run: $(tail -3 "$WORK/old.log")"
mark OLD twa k1 | matches '"level":2,"dup":true\|"dup":true,.*"level":2' && ok "the promoted literal runs and the key is known" || bad "OLD: $(last OLD twa.out)"
grep -q '1 keys of VEJAS_VERSIONS copied to OLD_VERSIONS' "$WORK/old.log" && ok "and the log says what was copied" || bad "no line: $(grep -i copied "$WORK/old.log")"
stop old
# a new deployment, beside one of the default name
workspace "$WORK/new" nw
n stream add VEJAS --subjects 'vx.>' --defaults > /dev/null
start new NEW nw "$WORK/new"
up new || bad "NEW does not run: $(tail -3 "$WORK/new.log")"
mark NEW nw k1 | matches '"dup":false' && last NEW nw.out | matches '"level":1' && ! grep -q 'copied to' "$WORK/new.log" \
  && ok "a new deployment beside the default one takes none of its versions" || bad "NEW: $(last NEW nw.out) $(grep copied "$WORK/new.log")"
stop new

echo "── T3 a copy killed half way is made again"
bus
n stream add OLD --subjects 'twa.>' --defaults > /dev/null; n pub twa.before x > /dev/null
n kv add VEJAS_PROPOSALS > /dev/null
n pub '$KV.VEJAS_PROPOSALS.k{{Count}}' x --count 20000 > /dev/null
start old OLD twa "$WORK/a"
some() { [ "$(count KV_OLD_PROPOSALS)" -gt 100 ] 2>/dev/null; }
end=$((SECONDS + 60)); while ! some && [ $SECONDS -lt $end ]; do sleep 0.02; done
kill -9 "${PID[old]}"; wait "${PID[old]}" 2>/dev/null
half=$(count KV_OLD_PROPOSALS)
[ "${half:-0}" -gt 0 ] && [ "$half" -lt 20000 ] && ok "killed with $half of 20000 keys copied" || bad "not killed half way: ${half:-none}"
n kv get OLD_PROPOSALS _copied > /dev/null && bad "a half copy is marked whole"
start old OLD twa "$WORK/a"
until_ok 120 n kv get OLD_PROPOSALS _copied && [ "$(count KV_OLD_PROPOSALS)" = 20001 ] \
  && ok "the next start copies the rest, and marks it" || bad "after the restart: $(count KV_OLD_PROPOSALS) keys"
stop old

if [ -n "${OLD_BIN:-}" ]; then
  echo "── T4 what the release before left"
  bus
  workspace "$WORK/c" vx
  start c OLD vx "$WORK/c" "$OLD_BIN"
  until_ok 60 is c flow:shop:mark running && until_ok 60 is c detect:shop:pair running || bad "the older runtime does not run"
  promote c; sleep 3
  mark OLD vx k1 | matches '"level":2' || bad "the older runtime: $(last OLD vx.out)"
  n pub vx.opened '{"event_type":"Opened","id":"p9"}' > /dev/null
  n pub vx.opened 'not json' > /dev/null
  until_ok 30 has c '1 vx.opened' || bad "no letter in the older runtime: $(letters c)"
  sleep 3; stop c
  start c OLD vx "$WORK/c"
  up c || bad "it does not run on: $(tail -5 "$WORK/c.log")"
  mark OLD vx k1 | matches '"dup":true' && last OLD vx.out | matches '"level":2' && ok "the promoted literal runs and the key is known" || bad "$(last OLD vx.out)"
  n pub vx.closed '{"event_type":"Closed","id":"p9"}' > /dev/null
  until_ok 30 alerted OLD vx p9 && ok "the sequence left open completes" || bad "no alert: $(grep -i 'pair' "$WORK/c.log" | tail -5)"
  has c '1 vx.opened' && ok "its older letter is shown" || bad "letters: $(letters c)"
  purge c; has c '0' && ok "and purged" || bad "after the purge: $(letters c)"
  stop c
fi

[ $fail = 0 ] && echo "two deployments: all passed" || echo "two deployments: FAILED"
exit $fail
