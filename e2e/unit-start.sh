#!/bin/bash
# Where a unit that is new on the bus starts (ADR-0047).
#
#   U1 added    a flow and a sink added by a reload on a subject of 50
#               messages read none of them, and say 50 in the log and in
#               /topology; ten messages that a source of the same load
#               publishes are all read
#   U2 renamed  the flow and the sink renamed while 20 messages wait and one
#               is in hand: each message once; renamed back: nothing twice
#   U4 asked    POST /units/start gives the flow and the sink the past, each
#               message once
#   U5 stopped  renamed while the runtime is stopped: each message once
#   U6 holds    a sink that holds is given the past from a sequence
#   U3 two      two runtimes on one bus, the first with the new name: nothing
#               is lost
#   U7 shared   a flow that two instances run is given the past: each message
#               once between them
#   U8 letters  a sink renamed while replayed letters wait for its system
#               gets them, also when a new file has its former name since; a
#               letter replayed after goes to it
#   U9 waits    an http-out that cannot start yet, a secret that is missing or
#               a setting that is refused: what comes meanwhile is sent once it
#               runs, also after a restart of the process
#   U10 cut     the runtime is killed in the middle of a rename, before the
#               consumer under the new name is made or before the former one
#               goes: started again then renamed back, each message once
#
# Throwaway nats(-js)+runtime on ports the system picks; teardown by PID.
#   e2e/unit-start.sh                       (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/unit-start.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-${VEJAS_BIN:-core/target/release/vejas-runtime}}"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path core/Cargo.toml" >&2; exit 1; }
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$NATSD" ] && [ -x "$NATS" ] || { echo "need nats-server and nats on PATH or in ~/.local/bin" >&2; exit 1; }

S=$(mktemp -d)
NP=""; RT=""; RT2=""; SUB=""; SUB2=""; HS=""; PX=""
cleanup() {
  for pid in $RT2 $RT $SUB $SUB2 $HS $PX $NP; do kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; done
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

R="$S/root"; R2="$S/root2"
mkdir -p "$R/flows" "$R/connectors" "$R2/flows"
PORT=$(free_port); PORT2=$(free_port)
API="http://127.0.0.1:$PORT"
# start_runtime ROOT PORT LOG: its pid in $STARTED
start_runtime() {
  env NATS_URL="$URL" VEJAS_ROOT="$1" VEJAS_HTTP_ADDR="127.0.0.1:$2" \
    VEJAS_STREAM=TSTART VEJAS_SUBJECT_ROOT=vxu VEJAS_TRACES=off \
    "$BIN" > /dev/null 2>> "$3" &
  STARTED=$!
  for _ in $(seq 150); do
    curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:$2/healthz" && return 0
    sleep 0.1
  done
  echo "the runtime does not answer:"; cat "$3"; exit 1
}
reload() { curl -sf --max-time 10 -X POST "$API/reload" > /dev/null || ko "reload"; }
publish() { for i in $(seq "$1" "$2"); do N pub vxu.in "{\"n\":$i}" > /dev/null 2>&1 || ko "publish $i"; done; }
# wait_lines FILE COUNT: until FILE holds COUNT lines, 40 s at most
wait_lines() {
  for _ in $(seq 400); do
    [ "$(cat "$1" 2>/dev/null | grep -c '"n"')" -ge "$2" ] && return 0
    sleep 0.1
  done
  return 1
}
# each FILE FIRST LAST: FILE holds every number from FIRST to LAST once, and no other
each() {
  local got want
  got=$(grep -o '"n": *[0-9]*' "$1" | grep -o '[0-9]*$' | sort -n)
  want=$(seq "$2" "$3")
  [ "$got" = "$want" ]
}
said_older() { curl -sf --max-time 5 "$API/topology" | python3 -c '
import json, sys
units = json.load(sys.stdin)
for kind in ("flows", "connectors"):
    for unit in units.get(kind, []):
        if unit["name"] == sys.argv[1]:
            print(unit["older_left"])' "$1"; }

flow() { printf 'source "vxu.in"\nemit "vxu.out", event\n' > "$1"; }
sink() { printf '# connector: rows\ndriver "exec-sink"\nCMD = "if [ -e %s ]; then exit 75; fi; if [ -e %s ]; then exit 65; fi; sleep 0.3; cat >> %s; echo >> %s"\nSUBJECT = "vxu.in"\nDELAY_MS = 100\nPROBE_MAX_MS = 500\n' "$S/down" "$S/refuse" "$S/sink" "$S/sink" > "$1"; }

# the stream is made by the first flow that reads
printf 'source "vxu.other"\nemit "vxu.other2", event\n' > "$R/flows/other.vjs"
start_runtime "$R" "$PORT" "$S/rt.log"; RT=$STARTED
for _ in $(seq 100); do N stream info TSTART > /dev/null 2>&1 && break; sleep 0.1; done
publish 1 50
: > "$S/flow"; : > "$S/sink"
"$NATS" --server "$URL" sub --raw vxu.out >> "$S/flow" 2>/dev/null & SUB=$!
sleep 1

echo "U1 a flow and a sink added by a reload"
printf '%s\n' 'import time' 'for i in range(51, 61):' '    print("{\"n\": %d}" % i, flush=True)' 'time.sleep(600)' > "$S/ten.py"
printf '# connector: ten\ndriver "exec-stream-source"\nCMD = "exec python3 %s"\nSUBJECT = "vxu.in"\n' "$S/ten.py" > "$R/connectors/ten.vjs"
flow "$R/flows/a.vjs"
sink "$R/connectors/rows.vjs"
reload
wait_lines "$S/flow" 10 && wait_lines "$S/sink" 10 && sleep 2
each "$S/flow" 51 60 && ok "the flow ran the source's ten, and none of the 50" || ko "the flow: $(grep -c '"n"' "$S/flow") runs"
each "$S/sink" 51 60 && ok "the sink sent the source's ten, and none of the 50" || ko "the sink: $(grep -c '"n"' "$S/sink") messages"
for unit in flow:a connector:rows; do
  matches -F "$unit is new on the bus" < "$S/rt.log" || ko "$unit is not said new"
  [ "$(said_older "$unit")" = 50 ] && ok "$unit: older_left is 50" || ko "$unit: older_left is $(said_older "$unit")"
done
[ "$(grep -c -F '50 older messages are there' "$S/rt.log")" = 2 ] && ok "the log says 50 for each" || ko "the log: $(grep -F 'older message' "$S/rt.log")"
rm "$R/connectors/ten.vjs"; reload

start() { curl -s --max-time 10 -w ' %{http_code}' -X POST -d "$1" "$API/units/start"; }
echo "U4 the past on demand"
: > "$S/flow"; : > "$S/sink"
for unit in flow:a connector:rows; do
  answer=$(start "{\"unit\": \"$unit\", \"from\": \"first\"}")
  case $answer in *'"messages":60'*' 200') ok "$unit: 60 messages wait" ;; *) ko "$unit: $answer" ;; esac
done
wait_lines "$S/flow" 60 && wait_lines "$S/sink" 60 && sleep 3
each "$S/flow" 1 60 && ok "the flow ran each once" || ko "the flow: $(grep -c '"n"' "$S/flow") runs"
each "$S/sink" 1 60 && ok "the sink sent each once" || ko "the sink: $(grep -c '"n"' "$S/sink") messages"
[ "$(said_older flow:a)" = None ] && ok "older_left is gone" || ko "older_left: $(said_older flow:a)"
case $(start '{"unit": "flow:nobody", "from": "first"}') in *' 404') ok "no consumer: 404" ;; *) ko "flow:nobody is not 404" ;; esac
for from in '"last"' '{"seq": 0}' '{"seq": 100000}' '{"time": "yesterday"}'; do
  case $(start "{\"unit\": \"flow:a\", \"from\": $from}") in *' 422') ok "from $from: 422" ;; *) ko "from $from is not 422" ;; esac
done

echo "U2 renamed while messages wait"
: > "$S/flow"; : > "$S/sink"
publish 101 121
wait_lines "$S/sink" 1 || ko "the sink took none"
mv "$R/flows/a.vjs" "$R/flows/b.vjs"; mv "$R/connectors/rows.vjs" "$R/connectors/lines.vjs"
reload
wait_lines "$S/flow" 21 && wait_lines "$S/sink" 21 && sleep 3
each "$S/flow" 101 121 && ok "the renamed flow: each message once" || ko "the renamed flow: $(grep -c '"n"' "$S/flow") runs"
each "$S/sink" 101 121 && ok "the renamed sink: each message once" || ko "the renamed sink: $(grep -c '"n"' "$S/sink") messages"
for unit in "flow:b goes on where flow:a stopped" "connector:lines goes on where connector:rows stopped"; do
  matches -F "$unit" < "$S/rt.log" && ok "$unit" || ko "not said: $unit"
done
: > "$S/flow"; : > "$S/sink"
mv "$R/flows/b.vjs" "$R/flows/a.vjs"; mv "$R/connectors/lines.vjs" "$R/connectors/rows.vjs"
reload
for _ in $(seq 100); do matches -F "connector:rows goes on where" < "$S/rt.log" && break; sleep 0.1; done
publish 131 135
wait_lines "$S/flow" 5 && wait_lines "$S/sink" 5 && sleep 3
each "$S/flow" 131 135 && ok "the flow renamed back: nothing twice" || ko "the flow renamed back: $(grep -o '"n": *[0-9]*' "$S/flow" | tr '\n' ' ')"
each "$S/sink" 131 135 && ok "the sink renamed back: nothing twice" || ko "the sink renamed back: $(grep -o '"n": *[0-9]*' "$S/sink" | tr '\n' ' ')"

echo "U5 renamed while the runtime is stopped"
: > "$S/flow"; : > "$S/sink"
kill "$RT"; wait "$RT" 2>/dev/null; RT=""
publish 141 145
mv "$R/flows/a.vjs" "$R/flows/b.vjs"; mv "$R/connectors/rows.vjs" "$R/connectors/lines.vjs"
start_runtime "$R" "$PORT" "$S/rt.log"; RT=$STARTED
wait_lines "$S/flow" 5 && wait_lines "$S/sink" 5 && sleep 3
each "$S/flow" 141 145 && ok "the flow: what was published meanwhile, once" || ko "the flow: $(grep -c '"n"' "$S/flow") runs"
each "$S/sink" 141 145 && ok "the sink: what was published meanwhile, once" || ko "the sink: $(grep -c '"n"' "$S/sink") messages"
mv "$R/flows/b.vjs" "$R/flows/a.vjs"; mv "$R/connectors/lines.vjs" "$R/connectors/rows.vjs"
reload; sleep 3

echo "U6 asked of a sink that holds"
: > "$S/sink"; : > "$S/down"
publish 151 152
sleep 2
mark=$(N stream info TSTART --json | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["last_seq"])')
publish 153 155
held=$((mark + 1))
case $(start "{\"unit\": \"connector:rows\", \"from\": {\"seq\": $held}}") in *' 200') ok "asked while it holds" ;; *) ko "not asked" ;; esac
sleep 1; rm -f "$S/down"
wait_lines "$S/sink" 1 && sleep 4
got=$(grep -o '"n": *[0-9]*' "$S/sink" | grep -o '[0-9]*$' | tr '\n' ' ')
# the message it had in hand still goes, then what was asked
[ "$got" = "151 153 154 155 " ] && ok "what it had in hand, then from that place on" || ko "the sink got $got"

echo "U3 two runtimes, the first with the new name"
flow "$R2/flows/a.vjs"
start_runtime "$R2" "$PORT2" "$S/rt2.log"; RT2=$STARTED
: > "$S/flow"
publish 201 210
mv "$R/flows/a.vjs" "$R/flows/c.vjs"; reload
publish 211 220
wait_lines "$S/flow" 20 && sleep 5
got=$(grep -o '"n": *[0-9]*' "$S/flow" | grep -o '[0-9]*$' | sort -nu)
[ "$got" = "$(seq 201 220)" ] && ok "no message is lost" || ko "lost: $(comm -23 <(seq 201 220 | sort) <(echo "$got" | sort) | tr '\n' ' ')"
matches -F "flow:a stays, another instance may still read it" < "$S/rt.log" && ok "the log says that both read" || ko "not said that both read"
N consumer info TSTART flow_a > /dev/null 2>&1 && ok "the other runtime's consumer stays" || ko "the other runtime's consumer is gone"

echo "U7 asked of a flow that two instances run"
mv "$R/flows/c.vjs" "$R/flows/a.vjs"; reload; sleep 3
: > "$S/flow"
answer=$(start '{"unit": "flow:a", "from": {"seq": 1}}')
waiting=$(echo "$answer" | grep -o '"messages":[0-9]*' | grep -o '[0-9]*$')
[ -n "$waiting" ] && wait_lines "$S/flow" "$waiting" && sleep 3
runs=$(grep -c '"n"' "$S/flow")
twice=$(grep -o '"n": *[0-9]*' "$S/flow" | sort | uniq -d | wc -l)
[ "$runs" = "${waiting:-none}" ] && [ "$twice" = 0 ] && ok "$runs messages, each once between them" || ko "$answer: $runs runs, $twice twice"
publish 301 303
wait_lines "$S/flow" $((runs + 3)) && ok "both go on" || ko "after it: $(grep -c '"n"' "$S/flow") runs"

# the queue's sequences of the letters of UNIT, once there are COUNT
letters() {
  for _ in $(seq 200); do
    got=$(curl -s --max-time 5 "$API/dlq" | python3 -c '
import json, sys
print(*sorted(d["seq"] for d in json.load(sys.stdin)["dead_letters"] if d["unit"] == sys.argv[1]))' "$1")
    [ "$(echo "$got" | wc -w)" -ge "$2" ] && break
    sleep 0.1
  done
  echo "$got"
}
replay() { curl -s --max-time 10 -X POST -d "{\"seq\": $1}" "$API/dlq/replay"; }

echo "U8 letters of a sink that is renamed"
# what the sink still has to send goes first
for _ in $(seq 400); do matches -F '"n":303' < "$S/sink" && break; sleep 0.1; done
: > "$S/sink"; : > "$S/refuse"
publish 161 164
read -r one two three four <<< "$(letters connector:rows 4)"
[ -n "${four:-}" ] && ok "four letters" || ko "letters: ${one:-} ${two:-} ${three:-}"
rm "$S/refuse"; : > "$S/down"
sleep 2
: > "$S/flow"
for seq in "$one" "$two"; do
  case $(replay "$seq") in *'"replayed":1'*) ;; *) ko "letter $seq not replayed" ;; esac
done
sleep 2
# until the log says once more what it said N times: more N TEXT
more() { for _ in $(seq 100); do [ "$(grep -c -F "$2" "$S/rt.log")" -gt "$1" ] && return 0; sleep 0.1; done; ko "not said again: $2"; }
took="connector:lines goes on where connector:rows stopped, whose text it has" n=$(grep -c -F "$took" "$S/rt.log")
mv "$R/connectors/rows.vjs" "$R/connectors/lines.vjs"; reload; more "$n" "$took"
: > "$S/new"
printf 'driver "exec-sink"\nCMD = "cat >> %s; echo >> %s"\nSUBJECT = "vxu.in"\n' "$S/new" "$S/new" > "$R/connectors/rows.vjs"; reload; more 1 "connector:rows is new on the bus"
rm "$S/down"
wait_lines "$S/sink" 2 && sleep 3
each "$S/sink" 161 162 && ok "the renamed sink got the replays" || ko "the renamed sink got $(grep -o '"n": *[0-9]*' "$S/sink" | tr '\n' ' ')"
: > "$S/sink"
answer=$(replay "$three")
case $answer in *'"replayed":1'*) ok "a letter of the former name is replayed" ;; *) ko "$answer" ;; esac
wait_lines "$S/sink" 1 && sleep 2
each "$S/sink" 163 163 && ok "and goes to the renamed sink" || ko "the renamed sink got $(grep -o '"n": *[0-9]*' "$S/sink" | tr '\n' ' ')"
[ -s "$S/new" ] && ko "the new sink got $(grep -o '"n": *[0-9]*' "$S/new" | tr '\n' ' ')" || ok "the new sink with the former name got none"
rm "$R/connectors/rows.vjs"; reload
: > "$S/sink"
case $(replay "$four") in *'"replayed":1'*) ;; *) ko "letter $four not replayed" ;; esac
wait_lines "$S/sink" 1 && sleep 2
each "$S/sink" 164 164 && ok "a letter of a name that no file gives goes there too" || ko "the renamed sink got $(grep -o '"n": *[0-9]*' "$S/sink" | tr '\n' ' ')"
[ "$(grep -c '"n"' "$S/flow")" = 0 ] && ok "the flow ran none of them" || ko "the flow: $(grep -c '"n"' "$S/flow") runs"
mv "$R/connectors/lines.vjs" "$R/connectors/rows.vjs"; reload; sleep 3

echo "U9 a sink that cannot start yet"
printf '%s\n' 'import http.server, sys' \
  'class H(http.server.BaseHTTPRequestHandler):' \
  '    def do_POST(self):' \
  '        body = self.rfile.read(int(self.headers["Content-Length"]))' \
  '        open(sys.argv[2] + self.path, "ab").write(body + b"\n")' \
  '        self.send_response(200); self.send_header("Content-Length", "0"); self.end_headers()' \
  '    def log_message(self, *args): pass' \
  'http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()' > "$S/system.py"
HPORT=$(free_port)
python3 "$S/system.py" "$HPORT" "$S" & HS=$!
# out NAME [LINE]: an http-out of vxu.NAME to the system
out() {
  printf 'driver "http-out"\nSUBJECT = "vxu.%s"\nURL = "http://127.0.0.1:%s/%s"\n%s\n' "$1" "$HPORT" "$1" "${2:-}" > "$R/connectors/$1.vjs"
}
# said TEXT: until the log says TEXT, 40 s at most
said() { for _ in $(seq 400); do matches -F "$1" < "$S/rt.log" && return 0; sleep 0.1; done; ko "the log never says: $1"; }
send() { for i in 1 2 3; do N pub "vxu.$1" "{\"n\":$i}" > /dev/null 2>&1 || ko "publish $1 $i"; done; }
sent() { # NAME WHAT
  wait_lines "$S/$1" 3 && sleep 2
  each "$S/$1" 1 3 && ok "$2: the 3 are sent, once each" || ko "$2: $(cat "$S/$1" 2>/dev/null | grep -c '"n"') sent"
}
out late 'HEADERS = {"X-Key": secret("late/key")}'
out bad 'DELAY_MS = "soon"'
reload
said "connector connector:late:"; said "connector connector:bad:"
send late; send bad
out bad; reload
sent bad "a setting corrected, then reloaded"
kill "$RT"; wait "$RT" 2>/dev/null
VEJAS_SECRET_LATE_KEY=k start_runtime "$R" "$PORT" "$S/rt.log"; RT=$STARTED
sent late "a secret set, then a restart"

echo "U10 the runtime killed in the middle of a rename"
# the second runtime still runs the former name: it would run what comes too
kill "$RT2"; wait "$RT2" 2>/dev/null; RT2=""
rm "$R/connectors/late.vjs" "$R/connectors/bad.vjs"; mkdir "$S/cut"; echo '[]' > "$S/cut/rules.json"
python3 e2e/nats-proxy.py "$S/cut" "$NPORT" 2> "$S/cut/log" & PX=$!
for _ in $(seq 100); do [ -s "$S/cut/port" ] && break; sleep 0.1; done
# numbers WHAT FIRST LAST: five messages up to LAST, and what the flow and the
# sink made of all since FIRST
numbers() {
  publish $(($3 - 4)) "$3"
  wait_lines "$S/flow" $(($3 - $2 + 1)) && wait_lines "$S/sink" $(($3 - $2 + 1)) && sleep 3
  each "$S/flow" "$2" "$3" && ok "$1: the flow, each once" || ko "$1: the flow ran $(grep -o '"n": *[0-9]*' "$S/flow" | grep -o '[0-9]*$' | tr '\n' ' ')"
  each "$S/sink" "$2" "$3" && ok "$1: the sink, each once" || ko "$1: the sink sent $(grep -o '"n": *[0-9]*' "$S/sink" | grep -o '[0-9]*$' | tr '\n' ' ')"
}
# cut WHAT SUBJECT FIRST: a rename, to names not had before, whose request on
# SUBJECT never leaves
cut() {
  kill "$RT"; wait "$RT" 2>/dev/null
  URL="nats://127.0.0.1:$(cat "$S/cut/port")" start_runtime "$R" "$PORT" "$S/rt.log"; RT=$STARTED
  : > "$S/flow"; : > "$S/sink"
  numbers "$1, before" "$3" $(($3 + 4))
  printf '[{"name": "%s", "subject": "%s", "action": "hold"}]' "$3" "$2" > "$S/cut/rules.json"
  mv "$R/flows/a.vjs" "$R/flows/a$3.vjs"; mv "$R/connectors/rows.vjs" "$R/connectors/rows$3.vjs"
  reload
  for _ in $(seq 200); do matches "^$3 " < "$S/cut/fired" && break; sleep 0.1; done
  matches "^$3 " < "$S/cut/fired" || ko "$1: never asked"
  kill -9 "$RT"; wait "$RT" 2>/dev/null
  start_runtime "$R" "$PORT" "$S/rt.log"; RT=$STARTED
  numbers "$1, started again" "$3" $(($3 + 9))
  mv "$R/flows/a$3.vjs" "$R/flows/a.vjs"; mv "$R/connectors/rows$3.vjs" "$R/connectors/rows.vjs"
  reload; sleep 4
  numbers "$1, renamed back" "$3" $(($3 + 14))
}
: > "$S/cut/fired"
cut "before the flow's is made" '$JS.API.CONSUMER.*CREATE.TSTART.flow_a200*' 200
cut "before the flow's former one goes" '$JS.API.CONSUMER.DELETE.TSTART.flow_a' 300
cut "before the sink's former one goes" '$JS.API.CONSUMER.DELETE.TSTART.connector_rows' 400

[ "$FAILED" = 0 ] && echo "unit-start: all hold" || { echo "unit-start: FAILED"; grep -F '[vejas]' "$S/rt.log" | tail -40; }
exit "$FAILED"
