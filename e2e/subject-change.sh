#!/usr/bin/env bash
# Two versions of a unit run side by side, as in a rolling deploy, and the new
# one reads another subject: each reads its own, none is lost, none is taken
# twice (ADR-0020). A flow (vx.a, then vx.b), a sink (vx.s1, then vx.s2) and a
# rule without state (vx.fw, then vx.fw and vx.dns), on two instances A and B:
#
#   1  both run the first version
#   2  A runs the second, B still the first
#   3  both run the second, and A says what it keeps a place for
#   4  A goes back to the first, then B: each goes on from its place
#   5  both run the second again, the durable of a unit is removed by hand,
#      and it goes on without reading history again
#   6  the flow reads vx.in.a, then vx.in.*, with messages of vx.in.a stored
#      while both are down: none is lost, though another of its durables is
#      read to the end
#   7  a durable is given another subject under a running flow and sink, as an
#      earlier release beside them does: the message is given back, and each
#      starts again with a durable that reads its own
#
# Throwaway nats(-js)+runtimes on their own ports; teardown by captured PID.
#   VEJAS_BIN=core/target/debug/vejas-runtime e2e/subject-change.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${VEJAS_BIN:-core/target/debug/vejas-runtime}"
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$BIN" ] || { echo "build first: cargo build --manifest-path core/Cargo.toml" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
NATS_P=4353; declare -A HTTP=([A]=8801 [B]=8802)
ports_free "$NATS_P" "${HTTP[A]}" "${HTTP[B]}" || exit 1
URL="nats://127.0.0.1:$NATS_P"
WORK="$(mktemp -d)"
declare -A PID=()
NP=""; SUBS=""
fail=0
ok()  { echo "  ✓ $1"; }
bad() { echo "  ✗ $1"; fail=1; }
cleanup() {
  for p in ${PID[@]+"${PID[@]}"} $SUBS $NP; do kill "$p" 2>/dev/null; done
  wait 2>/dev/null
  [ "$fail" = 0 ] || tail -n 40 "$WORK"/*.log
  rm -rf "$WORK"
}
trap cleanup EXIT
n() { "$NATS" -s "$URL" "$@" 2>/dev/null; }

# version INSTANCE 1|2|3|4: the files of the instance's workspace. 3 and 4 are
# 2 with the flow on vx.in.a, then on vx.in.*.
version() {
  local ws="$WORK/$1" a=vx.a sink=vx.s1 from
  [ "$2" != 1 ] && { a=vx.b; sink=vx.s2; }
  [ "$2" = 3 ] && a=vx.in.a
  [ "$2" = 4 ] && a='vx.in.*'
  from=$a
  [ "$2" = 4 ] && from=vx.in.a
  mkdir -p "$ws/flows" "$ws/connectors" "$ws/detects"
  cat > "$ws/flows/route.vjs" <<VJS
source "$a"
emit "vx.out", {from: "$from", n: event.n}
VJS
  # one write a message: the two instances append to one file
  cat > "$ws/connectors/out.vjs" <<VJS
# connector: out
driver "exec-sink"
SUBJECT = "$sink"
CMD = "echo \"\$(cat)\" >> $WORK/sink.txt"
VJS
  { cat <<VPL
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Fw:
    n: int

stream Fws = Fw
    .from(Bus, topic: "vx.fw")

stream SeenFw = Fw
    .emit(src: "fw", n: n)
    .to(Bus, topic: "vx.seen")
VPL
    [ "$2" != 1 ] && cat <<VPL

event Dns:
    n: int

stream Dnss = Dns
    .from(Bus, topic: "vx.dns")

stream SeenDns = Dns
    .emit(src: "dns", n: n)
    .to(Bus, topic: "vx.seen")
VPL
    true
  } > "$ws/detects/seen.vpl"
}
# start INSTANCE, and wait for its three units
start() {
  env NATS_URL="$URL" VEJAS_ROOT="$WORK/$1" VEJAS_HTTP_ADDR="127.0.0.1:${HTTP[$1]}" VEJAS_ACK_WAIT_SECS=5 \
    "$BIN" >> "$WORK/$1.log" 2>&1 & PID[$1]=$!
  await 40 runs "$1" || bad "$1 does not run its three units: $(curl -s "http://127.0.0.1:${HTTP[$1]}/topology" | head -c 600)"
}
runs() {
  curl -s --max-time 2 "http://127.0.0.1:${HTTP[$1]}/topology" | python3 -c "
import json, sys
t = json.load(sys.stdin)
units = t['flows'] + t['connectors'] + t['detects']
sys.exit(0 if len(units) == 3 and all(u['status'].startswith('running') for u in units) else 1)"
}
stop() { kill "${PID[$1]}" 2>/dev/null; wait "${PID[$1]}" 2>/dev/null; unset "PID[$1]"; }
# restart INSTANCE VERSION
restart() { stop "$1"; version "$1" "$2"; start "$1"; }
# await SECONDS COMMAND...: the command, again until it succeeds
await() {
  local end=$((SECONDS + $1)); shift
  while ! "$@" > /dev/null 2>&1; do [ $SECONDS -lt $end ] || return 1; sleep 0.2; done
}
# publish FIRST LAST SUBJECT...: each number on each subject
publish() {
  local i s
  for i in $(seq "$1" "$2"); do
    for s in "${@:3}"; do n pub "$s" "{\"n\": $i, \"on\": \"$s\"}" > /dev/null; done
  done
}
EVERY="vx.a vx.b vx.s1 vx.s2 vx.fw vx.dns"

# What was taken, as "key n" lines: the flow's and the rule's from what they
# published, which a subscriber hears also when the stream drops a copy, the
# sink's from what its command was given.
taken() {
  python3 - "$WORK" <<'PY'
import json, sys
work = sys.argv[1]
def lines(name):
    with open(work + "/" + name) as f:
        for line in f:
            if line.startswith("{") and line.endswith("\n"):
                yield json.loads(line)
for m in lines("out.txt"):
    print(m["from"], m["n"])
for m in lines("seen.txt"):
    print("vx." + m["src"], m["n"])
for m in lines("sink.txt"):
    print(m["on"], m["n"])
PY
}
# expect SUBJECT FIRST-LAST...: the numbers of SUBJECT taken are those, each once
expect() {
  local subject=$1 want="" r got
  shift
  for r in "$@"; do want="$want$(seq "${r%-*}" "${r#*-}")"$'\n'; done
  want=$(printf '%s' "$want" | grep . | sort -n | tr '\n' ' ')
  got=$(taken | awk -v s="$subject" '$1 == s {print $2}' | sort -n | tr '\n' ' ')
  [ "$got" = "$want" ]
}
# check SECONDS SUBJECT RANGE...: the same, waited for
check() {
  if await "$1" expect "${@:2}"; then
    ok "$2 taken: ${*:3}, each once"
  else
    bad "$2: wanted ${*:3}, got $(taken | awk -v s="$2" '$1 == s {print $2}' | sort -n | tr '\n' ' ')"
  fi
}
consumers() { n consumer ls VEJAS --names | grep -c .; }
# delivered CONSUMER COUNT: the consumer gave out COUNT messages, no more
delivered() {
  local got
  got=$(n consumer info VEJAS "$1" --json | python3 -c 'import json, sys; print(json.load(sys.stdin)["delivered"]["consumer_seq"])')
  [ "$got" = "$2" ] && ok "$1 gave out $2 messages" || bad "$1 gave out '$got' messages, not $2"
}

"$NATSD" -js -sd "$WORK/js" -a 127.0.0.1 -p "$NATS_P" > "$WORK/nats.log" 2>&1 & NP=$!
await 10 n account info || { echo "nats-server did not start" >&2; exit 1; }
: > "$WORK/sink.txt"
timeout 600 "$NATS" -s "$URL" sub vx.out --raw > "$WORK/out.txt" 2>/dev/null & SUBS="$!"
timeout 600 "$NATS" -s "$URL" sub vx.seen --raw > "$WORK/seen.txt" 2>/dev/null & SUBS="$SUBS $!"
sleep 0.5

echo "1 both instances run the first version"
version A 1; version B 1
start A; start B
publish 1 20 $EVERY
check 30 vx.a 1-20; check 30 vx.s1 1-20; check 30 vx.fw 1-20
[ "$(consumers)" = 3 ] && ok "one durable a unit" || bad "the consumers: $(n consumer ls VEJAS --names)"

echo "2 A runs the second version, B the first"
restart A 2
publish 21 40 $EVERY
check 30 vx.a 1-40; check 30 vx.s1 1-40; check 30 vx.fw 1-40
check 30 vx.b 21-40; check 30 vx.s2 21-40; check 30 vx.dns 21-40
[ "$(consumers)" = 6 ] && ok "one durable more a unit, for its new subject" || bad "the consumers: $(n consumer ls VEJAS --names)"

echo "3 both run the second version"
restart B 2
publish 41 60 $EVERY
check 30 vx.b 21-60; check 30 vx.s2 21-60; check 30 vx.dns 21-60; check 30 vx.fw 1-60
# a place is said once nothing was delivered nor acked there for a minute
sleep 61
: > "$WORK/A.log"
restart A 2
for unit in flow:route:vx.a:flow_route connector:out:vx.s1:connector_out; do
  IFS=: read -r kind name subject durable <<< "$unit"
  line="$kind:$name: its place on $subject is kept (20 messages after it)"
  await 10 grep -F "$line" "$WORK/A.log" && ok "$line" || bad "A's log has no line: $line"
done
[ "$(consumers)" = 6 ] && ok "a restart makes none" || bad "the consumers: $(n consumer ls VEJAS --names)"

echo "4 back to the first version, one instance after the other"
restart A 1
publish 61 70 $EVERY
check 30 vx.a 1-70; check 30 vx.fw 1-70; check 30 vx.b 21-70; check 30 vx.s2 21-70
restart B 1
publish 71 80 $EVERY
check 30 vx.a 1-80; check 30 vx.s1 1-80; check 30 vx.fw 1-80
check 30 vx.b 21-70; check 30 vx.s2 21-70; check 30 vx.dns 21-70
delivered flow_route 80
delivered connector_out 80
delivered detect_seen 80

echo "5 the durable of a unit removed by hand, under the second version"
restart A 2; restart B 2
check 30 vx.b 21-80; check 30 vx.s2 21-80; check 30 vx.dns 21-80
for durable in flow_route connector_out detect_seen; do
  n consumer rm VEJAS "$durable" -f > /dev/null || bad "$durable was not removed"
done
# the rule read vx.fw through its durable: it makes one for that subject, after
# where it stands
reads_fw() {
  local c
  for c in $(n consumer ls VEJAS --names | grep '^detect-seen-'); do
    n consumer info VEJAS "$c" --json | matches -F '"vx.fw"' && { echo "$c"; return 0; }
  done
  return 1
}
await 40 reads_fw && ok "the rule reads vx.fw through $(reads_fw)" || bad "no consumer of the rule reads vx.fw: $(n consumer ls VEJAS --names)"
publish 81 90 $EVERY
check 30 vx.b 21-90; check 30 vx.s2 21-90; check 30 vx.dns 21-90; check 30 vx.fw 1-90
delivered "$(reads_fw)" 10
n consumer ls VEJAS --names | matches -x -E 'flow_route|connector_out|detect_seen' \
  && bad "a removed durable is there again: $(n consumer ls VEJAS --names)" || ok "none of the three is made again"

echo "6 the flow reads vx.in.a, then vx.in.*"
restart A 3; restart B 3
publish 1 5 vx.in.a
check 30 vx.in.a 1-5
stop A; stop B
publish 6 25 vx.in.a
version A 4; version B 4
start A; start B
publish 26 30 vx.in.a
check 30 vx.in.a 1-30

echo "7 a durable is given another subject under a running flow and sink"
stop A; stop B
for c in $(n consumer ls VEJAS --names); do n consumer rm VEJAS "$c" -f > /dev/null; done
version A 1; : > "$WORK/A.log"; start A
# retarget DURABLE: the durable reads vx.other from now on
retarget() {
  local config
  config=$(n consumer info VEJAS "$1" --json | python3 -c '
import json, sys
config = json.load(sys.stdin)["config"]
config["filter_subject"] = "vx.other"
config.pop("filter_subjects", None)
print(json.dumps({"stream_name": "VEJAS", "config": config}))')
  n req "\$JS.API.CONSUMER.DURABLE.CREATE.VEJAS.$1" "$config" | matches -F '"vx.other"' || bad "$1 was not given vx.other"
}
retarget flow_route; retarget connector_out
publish 201 201 vx.other
for line in "received vx.other, which this flow does not read (vx.a)" "received vx.other, which this sink does not read (vx.s1)"; do
  await 30 grep -F "$line" "$WORK/A.log" && ok "$line" || bad "A's log has no line: $line"
done
publish 202 203 vx.a vx.s1
given() { taken | awk -v s="$1" '$1 == s && ($2 == 202 || $2 == 203)' | sort -u | grep -c .; }
both() { [ "$(given vx.a)" = 2 ] && [ "$(given vx.s1)" = 2 ]; }
await 40 both && ok "the flow and the sink go on with their own subjects" || bad "202 and 203 taken: $(given vx.a) of the flow, $(given vx.s1) of the sink"

echo "8 two event types on one subject are refused, with both"
cat > "$WORK/twice.vpl" <<'VPL'
connector Bus = nats (url: "ignored")
event Login:
    user: str
event Logout:
    user: str
stream Ins = Login
    .from(Bus, topic: "vx.auth")
stream Outs = Logout
    .from(Bus, topic: "vx.>")
VPL
said=$("$BIN" vpl-check "$WORK/twice.vpl" 2>&1); code=$?
[ "$code" != 0 ] && matches -F 'events Login reads vx.auth and events Logout reads vx.>' <<< "$said" \
  && ok "vpl-check: $(tail -1 <<< "$said" | cut -c1-200)" || bad "vpl-check exit $code: $said"

[ "$fail" = 0 ] && echo "subject-change: ok" || echo "subject-change: FAILED"
exit "$fail"
