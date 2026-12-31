#!/bin/bash
# A rule over two logs raises the same alert when one of them comes late. A
# correlation as the Sigma converter writes one: a remote logon in one log,
# then an archive made with a password and a file wiped in the other, on one
# host. Times are the events' own.
#
#   L1 on time   one alert
#   L2 second    the second log 5 minutes late
#   L3 first     the first log 5 minutes late
#   L4 flood     the second log late, after 1,000 more remote logons: one
#                alert, with the last logon
#   L5 killed    a kill -9 between the two logs
#   L6 silent    the first log silent for longer than the grace: the rule
#                with .watermark() raises its alert, the same rule without
#                that line raises none
#   L7 losses    the engine counts no loss
#
# Throwaway nats(-js)+runtime on ports the system picks; teardown by PID.
#   e2e/detect/late-log.sh                  (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/detect/late-log.sh
set -uo pipefail
cd "$(dirname "$0")/../.."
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

# correlation RULE WATERMARK_LINE
correlation() {
  cat > "$D/$1.vpl" <<VPL
connector Bus = nats (
    url: "x"
)

event Security:
    Host: str

event Process:
    Host: str

stream SecurityLog = Security
    .from(Bus, topic: "vxl.in.security")

stream ProcessLog = Process
    .from(Bus, topic: "vxl.in.process")

stream RemoteLogon = Security
    .where(EventID == 4624 and LogonType == 3)

stream ArchiveWithPassword = Process
    .where(contains(lower(CommandLine), ' -hp'))

stream FileWiped = Process
    .where(lower(OriginalFileName) == 'sdelete.exe')

stream Chain = RemoteLogon as a
    -> ArchiveWithPassword where Host == a.Host as b
    -> FileWiped where Host == a.Host as c
    .within(10m)
    .partition_by(Host)
    .latest()$2
    .emit(rule: "$1", host: a.Host, logon: a.n)
    .to(Bus, topic: "vxl.out.$1")
VPL
}
correlation held '
    .watermark(out_of_order: 1h)'
correlation bare ''

# start GRACE_SECS
start() {
  env NATS_URL="$URL" VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" \
    VEJAS_STREAM=TLATE VEJAS_SUBJECT_ROOT=vxl VEJAS_TRACES=off \
    VEJAS_IDLE_CLOSE_SECS="$1" VEJAS_SNAPSHOT_SECS=1 \
    "$BIN" > /dev/null 2>> "$LOG" &
  RT=$!
  for _ in $(seq 150); do
    [ "$(curl -sf --max-time 2 "$API/topology" | python3 -c '
import json, sys
print(sum(u.get("status") == "running" for u in json.load(sys.stdin)["detects"]))' 2>/dev/null)" = 2 ] && return 0
    sleep 0.1
  done
  echo "the runtime does not run both rules:"; cat "$LOG"; exit 1
}
stop() { kill "-${1:-TERM}" "$RT" 2>/dev/null; wait "$RT" 2>/dev/null; RT=""; }

publish() { N pub "vxl.in.$1" "$2" > /dev/null 2>&1 || ko "publish"; }
at() { echo "2026-09-21T$1Z"; }
# logon HOST TIME [TYPE] [N]: a logon in the security log, remote when TYPE is 3
logon() { publish security "{\"Host\":\"$1\",\"Channel\":\"Security\",\"EventID\":4624,\"LogonType\":${3:-3},\"n\":${4:-1},\"@timestamp\":\"$(at "$2")\"}"; }
# process HOST TIME COMMAND NAME: a process in the process log
process() { publish process "{\"Host\":\"$1\",\"CommandLine\":\"$3\",\"OriginalFileName\":\"$4\",\"@timestamp\":\"$(at "$2")\"}"; }
archive() { process "$1" "$2" "rar.exe a -hpSecret out.rar docs" rar.exe; }
wipe() { process "$1" "$2" "sdelete.exe -q docs" sdelete.exe; }
other() { process "$1" "$2" "notepad.exe" notepad.exe; }

# of RULE HOST: the logon numbers of its alerts, on one line
of() { sed -n "/\"host\":\"$2\"/s/.*/&/p" "$S/$1.out" | python3 -c 'import json, sys; print(" ".join(str(json.loads(l)["logon"]) for l in sys.stdin))'; }
# raised RULE HOST LOGONS: waits for them, and a little more for one too many
raised() {
  for _ in $(seq 50); do [ -n "$(of "$1" "$2")" ] && break; [ -z "$3" ] && break; sleep 0.1; done
  sleep 1
  local got
  got=$(of "$1" "$2")
  [ "$got" = "$3" ] && ok "$2, rule $1: ${3:+alert of logon }${3:-no alert}" || ko "$2, rule $1: logons '$got' alerted, not '$3'"
}

start 60
N sub 'vxl.out.held' --raw > "$S/held.out" 2>/dev/null & SUB=$!
N sub 'vxl.out.bare' --raw > "$S/bare.out" 2>/dev/null & SUB="$SUB $!"
sleep 0.5

echo "L1: both logs on time"
logon h1 01:00:00; archive h1 01:01:00; wipe h1 01:02:00
raised held h1 1

echo "L2: the second log 5 minutes late"
logon h2 03:00:00; logon other 03:08:00 2
archive h2 03:01:00; wipe h2 03:02:00
raised held h2 1

echo "L3: the first log 5 minutes late"
archive h3 05:01:00; wipe h3 05:02:00; other other 05:08:00
logon h3 05:00:00
raised held h3 1

echo "L4: 1,000 more remote logons before the second log, which is late"
N pub vxl.in.security --count 1000 \
  "{\"Host\":\"h4\",\"EventID\":4624,\"LogonType\":3,\"n\":1,\"@timestamp\":\"$(at 07:00:00)\"}" > /dev/null 2>&1 || ko "publish"
logon h4 07:00:30 3 2; logon other 07:08:00 2
archive h4 07:01:00; wipe h4 07:02:00
raised held h4 2

echo "L5: a kill -9 between the two logs"
logon h5 09:00:00; logon other 09:08:00 2
sleep 2
stop KILL; start 60
archive h5 09:01:00; wipe h5 09:02:00
raised held h5 1

LOSSES=$(curl -s --max-time 5 "$API/metrics" | grep '^vejas_detect_losses_total' | grep -v ' 0$')

echo "L6: the first log silent for longer than the grace before its events come"
stop; start 2
logon other 11:00:00 2
archive h6 11:00:02; wipe h6 11:00:03
# the silent log's time moves on with the bus's clock: 6 s past the grace
sleep 8
other other 11:00:30
logon h6 11:00:01
raised held h6 1
raised bare h6 ""

echo "L7: losses"
LOSSES="$LOSSES$(curl -s --max-time 5 "$API/metrics" | grep '^vejas_detect_losses_total.*unit="detect:held"' | grep -v ' 0$')"
[ -z "$LOSSES" ] && ok "the engine counts no loss" || ko "losses: $LOSSES"

[ "$FAILED" = 0 ] && echo "PASS" || { echo "FAIL"; grep -i "detect:" "$LOG" | tail -30; }
exit "$FAILED"
