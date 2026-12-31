#!/bin/bash
# A rule with state keeps what it holds while its text is the same (ADR-0047).
#
#   R1 renamed  with a pair half made: one alert once the second event comes,
#               /topology gives the place, the log says where it goes on
#   R2 back     named as before: it goes on from where the other name stopped,
#               and no pair is raised twice
#   R3 comment  a comment and a blank line added keep the state
#   R4 swapped  two rules that change their names each keep their own
#   R5 copy     both names given: two rules, the second starts anew
#   R6 stopped  renamed while the runtime is stopped
#   R7 killed   renamed after a kill -9: the pair half made is kept
#   R8 edited   edited and renamed at once: a new rule
#   R9 alike    two sources whose names read alike to a lease: the log says once
#               that one waits; renamed, one starts at a place of its own
#   R10 again   renamed, and a new rule under the former name at once: the new
#               one raises nothing of before its load, each alert of both is
#               stored, and each has one consumer
#   R11 without the same, the new rule without state
#   R12 letter  a dead letter of a rule, replayed after a rename and a restart
#               with a new rule under the former name: the renamed one runs it
#   R13 without a rule edited to hold no state, then renamed: it raises nothing
#               again
#
# Throwaway nats(-js)+runtime on ports the system picks; teardown by PID.
#   e2e/detect-renamed.sh                   (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/detect-renamed.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-${VEJAS_BIN:-core/target/release/vejas-runtime}}"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path core/Cargo.toml" >&2; exit 1; }
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$NATSD" ] && [ -x "$NATS" ] || { echo "need nats-server and nats on PATH or in ~/.local/bin" >&2; exit 1; }

S=$(mktemp -d)
NP=""; RT=""; SUB=""
cleanup() {
  for pid in $RT $SUB $NP; do kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
  rm -rf "$S"
}
trap cleanup EXIT
FAILED=0
ok() { echo "  ok: $*"; }
ko() { echo "  FAIL: $*"; FAILED=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

"$NATSD" -js -sd "$S/nats" -a 127.0.0.1 -p -1 > "$S/nats.out" 2>&1 & NP=$!
for _ in $(seq 100); do
  NPORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats.out" | grep -o '[0-9]*$')
  [ -n "$NPORT" ] && break
  sleep 0.1
done
[ -n "${NPORT:-}" ] || { echo "nats-server never said its port"; exit 1; }
URL="nats://127.0.0.1:$NPORT"
N() { "$NATS" --server "$URL" "$@"; }

R="$S/root"; D="$R/detects"; LOG="$S/runtime.log"
mkdir -p "$D"
PORT=$(free_port)
API="http://127.0.0.1:$PORT"
start() {
  env NATS_URL="$URL" VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" \
    VEJAS_STREAM=TREN VEJAS_SUBJECT_ROOT=vxr VEJAS_TRACES=off \
    "$BIN" > /dev/null 2>> "$LOG" &
  RT=$!
  for _ in $(seq 150); do
    curl -sf --max-time 2 -o /dev/null "$API/healthz" && return 0
    sleep 0.1
  done
  echo "the runtime does not answer:"; cat "$LOG"; exit 1
}
stop() { kill "-${1:-TERM}" "$RT" 2>/dev/null; wait "$RT" 2>/dev/null; RT=""; }
# rule FILE TAG: a sequence of an A and a B of one key, both on subjects of TAG
rule() {
  cat > "$D/$1.vpl" <<VPL
connector Bus = nats (
    url: "x"
)

event A:
    k: int

event B:
    k: int

stream SA = A
    .from(Bus, topic: "vxr.in.$2.a")

stream SB = B
    .from(Bus, topic: "vxr.in.$2.b")

stream Out = A as a
    -> B where k == a.k as b
    .within(1h)
    .emit(rule: "$2", k: a.k)
    .to(Bus, topic: "vxr.out.$2")
VPL
}
# plain FILE TAG: a rule without state on the B of TAG
plain() {
  cat > "$D/$1.vpl" <<VPL
connector Bus = nats (
    url: "x"
)

event B:
    k: int

stream Out = B
    .from(Bus, topic: "vxr.in.$2.b")
    .emit(rule: "$2", k: k)
    .to(Bus, topic: "vxr.out.$2")
VPL
}
# field UNIT FIELD: what /topology says of the rule UNIT
field() {
  curl -sf --max-time 5 "$API/topology" | python3 -c '
import json, sys
print(next((u.get(sys.argv[2]) or "" for u in json.load(sys.stdin)["detects"] if u["name"] == "detect:" + sys.argv[1]), ""))' "$1" "$2"
}
running() {
  for unit in "$@"; do
    for _ in $(seq 200); do
      [ "$(field "$unit" status)" = running ] && continue 2
      sleep 0.1
    done
    ko "detect:$unit does not run: $(field "$unit" status) $(field "$unit" last_error)"
  done
}
reload() { curl -sf --max-time 30 -X POST "$API/reload" > /dev/null || ko "reload"; running "$@"; }
# A and B of a rule's subjects, with the key
a() { N pub "vxr.in.$1.a" "{\"k\":$2}" > /dev/null 2>&1 || ko "publish"; sleep 0.3; }
b() { N pub "vxr.in.$1.b" "{\"k\":$2}" > /dev/null 2>&1 || ko "publish"; sleep 0.3; }
# raised TAG KEY COUNT: the alerts of the pair, once they stopped coming
raised() {
  sleep 1.5
  local got
  got=$(grep -c "\"k\":$2,\"rule\":\"$1\"\|\"rule\":\"$1\",\"k\":$2[},]" "$S/out")
  [ "$got" = "$3" ] && ok "pair $2 of $1 raised $3 time(s)" || ko "pair $2 of $1 raised $got time(s), not $3"
}
said() { grep -qF -- "$1" "$LOG" && ok "the log says: $1" || ko "the log does not say: $1"; }

start
N sub 'vxr.out.>' --raw > "$S/out" 2>/dev/null & SUB=$!
rule r1 x; reload r1

echo "R1: renamed with a pair half made"
a x 1
mv "$D/r1.vpl" "$D/r9.vpl"; reload r9
b x 1; raised x 1 1
[ "$(field r9 place)" = detect:r1 ] && ok "its place is detect:r1" || ko "place: $(field r9 place)"
said "[detect:r9] goes on where detect:r1 stopped"

echo "R2: named as before"
a x 2
mv "$D/r9.vpl" "$D/r1.vpl"; reload r1
b x 2; raised x 2 1; raised x 1 1

echo "R3: a comment added"
a x 3
{ echo "# a word more"; echo; cat "$D/r1.vpl"; } > "$S/r1" && mv "$S/r1" "$D/r1.vpl"; reload r1
b x 3; raised x 3 1

echo "R4: two rules swap their names"
rule r2 y; reload r1 r2
a x 4; a y 4
mv "$D/r1.vpl" "$S/r1"; mv "$D/r2.vpl" "$D/r1.vpl"; mv "$S/r1" "$D/r2.vpl"; reload r1 r2
b x 4; b y 4; raised x 4 1; raised y 4 1
[ "$(field r1 place) $(field r2 place)" = "detect:r2 detect:r1" ] && ok "each has its place" || ko "places: $(field r1 place) $(field r2 place)"
rm "$D/r1.vpl"; reload r2

echo "R5: both names given"
a x 5
cp "$D/r2.vpl" "$D/r5.vpl"; reload r2 r5
b x 5; raised x 5 1
a x 6; b x 6; raised x 6 2
rm "$D/r5.vpl"; reload r2

echo "R6: renamed while the runtime is stopped"
a x 7
stop; mv "$D/r2.vpl" "$D/r6.vpl"; start; running r6
b x 7; raised x 7 1

echo "R7: renamed after a kill -9"
a x 8
stop KILL; mv "$D/r6.vpl" "$D/r7.vpl"; start; running r7
b x 8; raised x 8 1

echo "R8: edited and renamed at once"
a x 9
sed 's/within(1h)/within(2h)/' "$D/r7.vpl" > "$D/r8.vpl"; rm "$D/r7.vpl"; reload r8
b x 9; raised x 9 0
[ "$(field r8 place)" = detect:r8 ] && ok "a place of its own" || ko "place: $(field r8 place)"

echo "R9: two sources whose names read alike"
source_of() { printf 'driver "timer"\nSUBJECT = "vxr.tick.%s"\nINTERVAL_SECS = 1\n' "$2" > "$R/connectors/$1.vjs"; }
# of_source NAME FIELD: what /topology says of the connector NAME
of_source() {
  curl -sf --max-time 5 "$API/topology" | python3 -c '
import json, sys
print(next((u.get(sys.argv[2]) or "" for u in json.load(sys.stdin)["connectors"] if u["name"] == "connector:" + sys.argv[1]), ""))' "$1" "$2"
}
line="[connector:a-b] its name reads like connector:a_b where"
# as two files that ran before a record was: each has the place of its name
stop; N kv del TREN_OFFSETS places -f > /dev/null 2>&1 || ko "the record is not removed"
mkdir -p "$R/connectors"
source_of a-b one; source_of a_b two; start; running r8
sleep 5; reload r8
said "$line"
[ "$(grep -cF -- "its name reads like" "$LOG")" = 1 ] && ok "once" || ko "said $(grep -cF -- "its name reads like" "$LOG") times"
mv "$R/connectors/a_b.vjs" "$R/connectors/c.vjs"; reload r8
both() { case "$(of_source a-b status)/$(of_source c status)" in running*/running*) true ;; *) false ;; esac; }
for _ in $(seq 100); do [ "$(of_source c place)" = connector:c ] && both && break; sleep 0.1; done
[ "$(of_source c place)" = connector:c ] && ok "the renamed one has a place of its own" || ko "place: $(of_source c place)"
both && ok "both run" || ko "$(of_source a-b status) $(of_source c status)"
[ "$(grep -cF -- "its name reads like" "$LOG")" = 1 ] && ok "nothing more to say" || ko "said again"

# stored TAG COUNT: the alerts the stream holds of TAG, once they stopped coming
stored() {
  sleep 1.5
  local got
  got=$(N stream subjects TREN "vxr.out.$1" --json 2>/dev/null | python3 -c 'import json, sys; print(sum((json.load(sys.stdin) or {}).values()))')
  [ "$got" = "$2" ] && ok "$2 alert(s) of $1 stored" || ko "$got alert(s) of $1 stored, not $2"
}
# readers TAG COUNT: the consumers on the bus that read a subject of TAG
readers() {
  local got
  got=$(N req '$JS.API.CONSUMER.LIST.TREN' '{}' --raw 2>/dev/null | python3 -c '
import json, sys
all = json.load(sys.stdin)["consumers"]
reads = lambda c: c.get("filter_subjects") or [c.get("filter_subject", "")]
print(sum(any(f.startswith("vxr.in." + sys.argv[1] + ".") for f in reads(c["config"])) for c in all))' "$1")
  [ "$got" = "$2" ] && ok "$2 consumers read $1" || ko "$got consumers read $1, not $2"
}

echo "R10: a new rule under the former name"
rule g z; reload g
a z 21; b z 21; a z 20; stored z 1
mv "$D/g.vpl" "$D/h.vpl"; rule g z; sed -i 's/within(1h)/within(2h)/' "$D/g.vpl"; reload g h
stored z 1
b z 20; stored z 2
a z 22; b z 22; stored z 4
[ "$(field g place) $(field h place)" = "detect:g-2 detect:g" ] && ok "each has its place" || ko "places: $(field g place) $(field h place)"
readers z 2

echo "R11: a new rule without state under the former name"
rule i w; reload i
a w 31; b w 31; stored w 1
mv "$D/i.vpl" "$D/j.vpl"; reload j
# the renamed one reads this and keeps no snapshot of it yet
b w 30
plain i w; reload i j; stored w 1
a w 32; b w 32; stored w 3
[ "$(field i place)" = detect:i-2 ] && ok "a place of its own" || ko "place: $(field i place)"
readers w 2

# letters: the units of the dead letters, each as "seq unit"
letters() {
  curl -sf --max-time 5 "$API/dlq" | python3 -c '
import json, sys
for letter in json.load(sys.stdin)["dead_letters"]:
    print(letter["seq"], letter["unit"])'
}
# held UNIT: waits for one dead letter, of UNIT; says its seq
held() {
  for _ in $(seq 100); do
    letters | matches . && break
    sleep 0.1
  done
  sleep 1
  letters | awk -v unit="$1" 'NR == 1 && $2 == unit { seq = $1 } END { if (NR == 1) print seq }'
}

echo "R12: a letter of the former name, with a new rule under it"
rule k v; reload k
# an array is no event: a dead letter of the rule
N pub vxr.in.v.a '[1, 2]' > /dev/null 2>&1 || ko "publish"
[ -n "$(held detect:k)" ] && ok "a letter of detect:k" || ko "letters: $(letters)"
mv "$D/k.vpl" "$D/l.vpl"; reload l
rule k v; sed -i 's/within(1h)/within(2h)/' "$D/k.vpl"; reload k l
stop; start; running k l
seq=$(held detect:k)
curl -sf --max-time 30 -X POST "$API/dlq/replay" -d "{\"seq\": ${seq:-0}}" > /dev/null || ko "replay of seq $seq"
# the replay is no event either: who ran it says so in a letter of its own
for _ in $(seq 100); do
  letters | matches "detect:l" && break
  sleep 0.1
done
sleep 1
[ "$(letters | awk '{ print $2 }')" = detect:l ] && ok "detect:l runs it, detect:k does not" || ko "letters: $(letters)"

echo "R13: edited to hold no state, then renamed"
rule m u; reload m
a u 41; b u 41; stored u 1
plain m u; reload m
b u 42; b u 43; stored u 3
# an alert raised twice is stored twice, whatever its id
N stream edit TREN --dupe-window 500ms -f > /dev/null 2>&1 || ko "the duplicate window"
sleep 1
mv "$D/m.vpl" "$D/n.vpl"; reload n
stored u 3
b u 44; stored u 4
said "[vejas] detect:n goes on where detect:m stopped"

stop
[ "$FAILED" = 0 ] && echo "PASS" || { echo "--- runtime log:"; tail -40 "$LOG"; exit 1; }
