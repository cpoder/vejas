#!/bin/bash
# What the exec drivers hand over. A source with offsets whose stream is full
# is stopped with SIGTERM: once there is room again and the runtime is back,
# each record is on the bus, once and in order. Ten callers of an exec-rpc
# program that also prints lines of its own each get their own answer. A
# reload in the middle: each caller that waits is told. A sink's command that
# ends with 65, 75 or 77, or says the part of a message that is left. A sink's
# command has its whole message though the runtime is killed -9. A source
# whose command is told what the bus has (CONFIRM), with the bus stopped, a
# SIGTERM and a kill -9. A command that ends with 77. A request that comes too
# late.
#   e2e/exec-drivers.sh         (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/exec-drivers.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }

S=$(mktemp -d)
NP=""; RT=""
trap '{ [ -n "$RT" ] && kill "$RT" && wait "$RT"; [ -n "$NP" ] && kill "$NP"; wait; } 2>/dev/null; rm -rf "$S"' EXIT
FAILED=0
ok() { echo "  ok: $*"; }
ko() { echo "  FAIL: $*"; FAILED=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

NPORT=${NATS_PORT:-$(free_port)}; PORT=${HTTP_PORT:-$(free_port)}
ports_free "$NPORT" "$PORT" || exit 1
URL="nats://127.0.0.1:$NPORT"
nats-server -js -sd "$S/nats" -a 127.0.0.1 -p "$NPORT" > "$S/nats.out" 2>&1 & NP=$!
for _ in $(seq 100); do nats -s "$URL" server check connection > /dev/null 2>&1 && break; sleep 0.1; done

C=$S/root/connectors
mkdir -p "$C"
start() {
  NATS_URL="$URL" VEJAS_ROOT="$S/root" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 150); do
    curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:$PORT/healthz" && return 0
    sleep 0.1
  done
  ko "the runtime never came up: $(tail -3 "$S/rt.log")"; exit 1
}
reload() { curl -sf --max-time 10 -o /dev/null -X POST "http://127.0.0.1:$PORT/reload" || ko "POST /reload failed"; }
held() { nats -s "$URL" stream info VEJAS --json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["messages"])'; }
holds() { # count: the stream holds that many messages within 8 s
  for _ in $(seq 80); do [ "$(held)" = "$1" ] && return 0; sleep 0.1; done
  return 1
}

echo "== a source with offsets, a full stream, SIGTERM, room again"
cat > "$S/count.py" <<'PY'
import json, os, time
for i in range(int(os.environ["OFFSET"]), 40):
    print(json.dumps({"offset": i, "i": i}), flush=True)
    time.sleep(0.03)
time.sleep(60)
PY
# the stream is there before the runtime, with room for 10 messages
nats -s "$URL" stream add VEJAS --subjects 'vx.>' --max-msgs=10 --discard=new --defaults > /dev/null || ko "the stream was not made"
start
printf '# connector: count\ndriver "exec-stream-source"\nCMD = "exec python3 %s"\nSUBJECT = "vx.count"\nOFFSET_KV = "count"\nOFFSET_START = "0"\n' "$S/count.py" > "$C/count.vjs"
reload
holds 10 || ko "the stream holds $(held) messages, not the 10 it has room for"
sleep 1
kill "$RT"; wait "$RT" 2>/dev/null; RT=""
nats -s "$URL" stream edit VEJAS --max-msgs=-1 --discard=old -f > /dev/null 2>&1 || ko "the stream was not unbounded"
start
holds 40 || ko "the stream holds $(held) messages, not 40"
for seq in $(seq "$(held)"); do
  nats -s "$URL" req '$JS.API.STREAM.MSG.GET.VEJAS' "{\"seq\":$seq}" --raw 2>/dev/null; echo
done > "$S/stored"
GOT=$(python3 -c '
import base64, json, sys
got = [json.loads(base64.b64decode(json.loads(line)["message"]["data"]))["i"] for line in open(sys.argv[1]) if line.strip()]
print("all" if got == list(range(40)) else got)' "$S/stored")
[ "$GOT" = all ] && ok "the 40 records are on the bus, once each and in order" || ko "on the bus: $GOT"
rm "$C/count.vjs"; reload

# one that logs on its standard output between its answers
cat > "$S/rpc.py" <<'PY'
import json, sys, time
print('{"ready": true}')
for n in range(50):
    print("loading table", n)
sys.stdout.flush()
for line in sys.stdin:
    request = json.loads(line)
    time.sleep(request.get("wait", 0))
    sys.stdout.write(json.dumps({"id": request["id"]}) + "\nserved one\nand logged it\n")
    sys.stdout.flush()
PY
rpc() { # timeout in ms
  printf '# connector: rpc\ndriver "exec-rpc"\nCMD = "exec python3 %s"\nREQUEST_SUBJECT = "vxrpc.e2e"\nTIMEOUT_MS = %s\n' "$S/rpc.py" "$1" > "$C/rpc.vjs"
  reload
}
serving() {
  for _ in $(seq 80); do grep -q 'serving vxrpc.e2e' "$S/rt.log" && return 0; sleep 0.1; done
  ko "exec-rpc never served: $(tail -3 "$S/rt.log")"
}
ask() { # count, seconds the program takes for each: all at once, in the background
  CALLERS=()
  for i in $(seq "$1"); do
    nats -s "$URL" req vxrpc.e2e "{\"id\":$i,\"wait\":$2}" --raw --timeout 8s > "$S/answer$i" 2>/dev/null & CALLERS+=($!)
  done
}

echo "== ten callers, a program that prints lines of its own"
rpc 5000
serving
ask 10 0
wait "${CALLERS[@]}" 2>/dev/null
OWN=0
for i in $(seq 10); do matches -E "\"id\": ?$i\}" < "$S/answer$i" && OWN=$((OWN + 1)); done
[ "$OWN" = 10 ] && ok "each of the 10 callers has its own answer" || ko "$OWN callers of 10 have their own answer; the first got: $(head -c 200 "$S/answer1")"

echo "== a reload while callers wait"
ask 6 0.5
sleep 0.8
rpc 6000
wait "${CALLERS[@]}" 2>/dev/null
TOLD=0; REFUSED=0
for i in $(seq 6); do
  if matches -E "\"id\": ?$i\}" < "$S/answer$i"; then TOLD=$((TOLD + 1))
  elif matches '"error"' < "$S/answer$i"; then TOLD=$((TOLD + 1)); REFUSED=$((REFUSED + 1)); fi
done
[ "$TOLD" = 6 ] && [ "$REFUSED" -gt 0 ] && ok "each of the 6 callers is told, $REFUSED of them by an error" \
  || ko "$TOLD callers of 6 were told, $REFUSED by an error"

echo "== what the status of a sink's command says"
rm "$C/rpc.vjs"; reload
cat > "$S/sink.py" <<'PY'
import json, os, sys
body = sys.stdin.read()
with open(sys.argv[1], "a") as runs:
    runs.write("%s %s\n" % (os.environ.get("VEJAS_MESSAGE"), body))
message = json.loads(body)
if "part" in message:
    print('{"rest": {"left":[3],"exit":0}}')
    sys.exit(65)
sys.exit(message["exit"])
PY
sink() { # name
  printf '# connector: %s\ndriver "exec-sink"\nCMD = "exec python3 %s %s"\nSUBJECT = "vx.st.%s"\nDELAY_MS = 100\nPROBE_MAX_MS = 500\n' \
    "$1" "$S/sink.py" "$S/runs.$1" "$1" > "$C/$1.vjs"
  : > "$S/runs.$1"
}
count() { grep -c -F -- "$2" "$S/runs.$1"; } # sink, text: how many runs had it
until_count() { # sink, text, count: within 8 s
  for _ in $(seq 80); do [ "$(count "$1" "$2")" -ge "$3" ] && return 0; sleep 0.1; done
  return 1
}
letter() { # unit: the payloads of its dead letters, one a line
  curl -sf --max-time 10 "http://127.0.0.1:$PORT/dlq" | python3 -c '
import json, sys
for l in json.load(sys.stdin)["dead_letters"]:
    if l["unit"] == sys.argv[1]: print(l["payload"])' "$1"
}
lettered() { # unit, text: a letter of it holds that payload within 8 s
  for _ in $(seq 80); do letter "$1" | matches -x -F -- "$2" && return 0; sleep 0.1; done
  return 1
}
post() { curl -s --max-time 70 -o /dev/null -w '%{http_code}' -X POST -d "$2" "http://127.0.0.1:$PORT$1"; }
say() { nats -s "$URL" pub "$1" "$2" > /dev/null 2>&1; }

for name in dataerr tempfail noperm part; do sink "$name"; done
reload
sleep 1
say vx.st.dataerr '{"exit":65}'; say vx.st.dataerr '{"exit":0,"n":2}'
lettered connector:dataerr '{"exit":65}' && until_count dataerr '"n":2' 1 && [ "$(count dataerr '"exit":65')" = 1 ] \
  && ok "65: a dead letter at once, and the message behind it is taken" || ko "65: $(cat "$S/runs.dataerr")"
say vx.st.tempfail '{"exit":75}'; say vx.st.tempfail '{"exit":0,"n":2}'
say vx.st.noperm '{"exit":77}'; say vx.st.noperm '{"exit":0,"n":2}'
sleep 3
[ "$(count tempfail '"exit":75')" -ge 3 ] && [ "$(count tempfail '"n":2')" = 0 ] && [ -z "$(letter connector:tempfail)" ] \
  && ok "75: the sink holds and does not ask the message behind it" || ko "75: $(tail -3 "$S/runs.tempfail")"
ONE=$(cut -d' ' -f1 "$S/runs.tempfail" | sort -u)
[[ $ONE =~ ^VEJAS:[0-9]+$ ]] && ok "VEJAS_MESSAGE is the same at each try of one message" || ko "VEJAS_MESSAGE: $ONE"
[ "$(count noperm '"exit":77')" = 1 ] && [ "$(count noperm '"n":2')" = 0 ] \
  && ok "77: no second run in 3 s, and the message behind waits" || ko "77: $(cat "$S/runs.noperm")"
CODE=$(post /hold/release '{"unit":"connector:noperm"}')
[ "$CODE" = 200 ] && until_count noperm '"n":2' 1 && lettered connector:noperm '{"exit":77}' && [ "$(count noperm '"exit":77')" = 1 ] \
  && ok "77: a release makes a letter of it, and the next one runs at once" || ko "77: release $CODE, $(cat "$S/runs.noperm")"
post /hold/release '{"unit":"connector:tempfail"}' > /dev/null
say vx.st.part '{"part":[1,2,3]}'
REST='{"left":[3],"exit":0}'
lettered connector:part "$REST" && ok "a part: the letter holds the rest, as the command wrote it" || ko "the letter: $(letter connector:part)"
CODE=$(post /dlq/replay '{"unit":"connector:part"}')
[ "$CODE" = 200 ] && until_count part " $REST" 1 && [ "$(cut -d' ' -f1 "$S/runs.part" | sort -u | wc -l)" = 2 ] \
  && ok "its replay gives the command the rest alone, under another VEJAS_MESSAGE" || ko "replay $CODE: $(cat "$S/runs.part")"
for name in dataerr tempfail noperm part; do rm "${C:?}/$name.vjs"; done; reload

echo "== a sink's command and a kill -9 of the runtime"
# waits before it reads, then writes down the size of what it read
printf '# connector: whole\ndriver "exec-sink"\nCMD = "echo >> %s; sleep 1; wc -c >> %s"\nSUBJECT = "vx.whole"\n' \
  "$S/began" "$S/sizes" > "$C/whole.vjs"
: > "$S/began"; : > "$S/sizes"
reload
for _ in 1 2 3; do head -c 200000 /dev/zero | tr '\0' x | nats -s "$URL" pub vx.whole --force-stdin > /dev/null 2>&1; done
for _ in $(seq 80); do [ -s "$S/began" ] && break; sleep 0.1; done
kill -9 "$RT"; wait "$RT" 2>/dev/null; RT=""
for _ in $(seq 80); do [ "$(wc -l < "$S/sizes")" -ge "$(wc -l < "$S/began")" ] && break; sleep 0.1; done
SIZES=$(tr '\n' ' ' < "$S/sizes")
[[ $SIZES =~ ^(200000\ )+$ ]] && ok "the command that ran on has its 200000 bytes" || ko "sizes read by the command: ${SIZES:-none}"
rm "${C:?}/whole.vjs"; start

echo "== a command that is told what the bus has"
# prints the records it was not told of, keeps count of those it was, and when
# its input closes, keeps the others in a file
cat > "$S/told.py" <<'PY'
import json, os, sys, threading, time
told_file, kept_dir, most = sys.argv[1], sys.argv[2], int(sys.argv[3])
told = set(int(n) for n in open(told_file).read().split())
left = [i for i in range(most) if i not in told]
def send():
    try:
        for i in left:
            print(json.dumps({"i": i}), flush=True)
            time.sleep(0.001)
    except OSError:
        pass
threading.Thread(target=send, daemon=True).start()
out = open(told_file, "a")
taken = 0
for i in left:
    answer = sys.stdin.readline()
    if not answer:
        break
    if json.loads(answer) == {"ok": True}:
        out.write("%d\n" % i)
        out.flush()
        taken += 1
name = os.path.join(kept_dir, "kept.%d" % os.getpid())
with open(name, "w") as kept:
    kept.write("\n".join(map(str, left[taken:])))
os.rename(name, name + ".ended")
os._exit(0)
PY
cat > "$S/stored.py" <<'PY'
# The "i" of each message the stream holds on a subject.
import base64, json, socket, sys
port, subject = int(sys.argv[1]), sys.argv[2]
sock = socket.create_connection(("127.0.0.1", port), timeout=10)
pipe = sock.makefile("rwb")
def send(text):
    pipe.write(text.encode())
    pipe.flush()
pipe.readline()
send('CONNECT {"verbose":false}\r\nSUB _INBOX.stored 1\r\n')
seq = 1
while True:
    ask = json.dumps({"seq": seq, "next_by_subj": subject})
    send("PUB $JS.API.STREAM.MSG.GET.VEJAS _INBOX.stored %d\r\n%s\r\n" % (len(ask), ask))
    line = pipe.readline()
    while not line.startswith(b"MSG "):
        line = pipe.readline()
    answer = json.loads(pipe.read(int(line.split()[-1]) + 2))
    if "message" not in answer:
        break
    print(json.loads(base64.b64decode(answer["message"]["data"]))["i"])
    seq = answer["message"]["seq"] + 1
PY
TOLDF=$S/told; KEPTD=$S/kept; : > "$TOLDF"; mkdir "$KEPTD"
printf '# connector: told\ndriver "exec-stream-source"\nCMD = "exec python3 %s %s %s 20000"\nSUBJECT = "vx.told"\nCONFIRM = true\nRESTART_SECS = 600\n' \
  "$S/told.py" "$TOLDF" "$KEPTD" > "$C/told.vjs"
told() { wc -l < "$TOLDF"; }
told_past() { for _ in $(seq 100); do [ "$(told)" -gt "$1" ] && return 0; sleep 0.1; done; return 1; }
ended() { find "$KEPTD" -name '*.ended' | wc -l; }
accounted() { # what, runs ended: each record the program was told of is on the bus
  for _ in $(seq 80); do [ "$(ended)" -ge "$2" ] && break; sleep 0.1; done
  python3 "$S/stored.py" "$NPORT" vx.told | sort -u > "$S/on-bus"
  local missing
  missing=$(comm -23 <(sort -u "$TOLDF") "$S/on-bus" | wc -l)
  [ "$(ended)" = "$2" ] && [ "$missing" = 0 ] \
    && ok "$1: the program ended, each of the $(told) records it was told of is on the bus, the others are in its file" \
    || ko "$1: $(ended) runs ended (of $2), $missing records told of and not on the bus"
}
reload
told_past 200 || ko "no record was answered: $(tail -3 "$S/rt.log")"
kill "$NP"; wait "$NP" 2>/dev/null
sleep 1; BEFORE=$(told); sleep 1
[ "$BEFORE" -gt 0 ] && [ "$(told)" = "$BEFORE" ] && ok "while the bus is stopped there is no answer" || ko "answers while the bus was stopped: $BEFORE, then $(told)"
nats-server -js -sd "$S/nats" -a 127.0.0.1 -p "$NPORT" >> "$S/nats.out" 2>&1 & NP=$!
told_past $((BEFORE + 200)) && ok "once the bus is back the answers go on" || ko "no answer after the bus came back: $(told)"
kill "$RT"; wait "$RT" 2>/dev/null; RT=""
accounted "a SIGTERM in a burst" 1
BEFORE=$(told); start
told_past $((BEFORE + 200)) || ko "no record was answered after the start"
kill -9 "$RT"; wait "$RT" 2>/dev/null; RT=""
accounted "a kill -9 in a burst" 2
rm "${C:?}/told.vjs"

echo "== a command that never reads its answers, and a stop"
printf '# connector: deaf\ndriver "exec-stream-source"\nCMD = "exec yes {}"\nSUBJECT = "vx.deaf"\nCONFIRM = true\n' > "$C/deaf.vjs"
start
for _ in $(seq 200); do grep -q 'does not read its answers' "$S/rt.log" && break; sleep 0.1; done
matches 'does not read its answers' < "$S/rt.log" && ok "the log says that it does not read them" || ko "nothing was said of it"
BEGAN=$(date +%s); kill "$RT"; wait "$RT" 2>/dev/null; RT=""; TOOK=$(($(date +%s) - BEGAN))
[ "$TOOK" -le 6 ] && ok "the stop ends within VEJAS_STOP_SECS (5 s): $TOOK s" || ko "the stop took $TOOK s"
rm "${C:?}/deaf.vjs"; start

echo "== a command that ends with 77"
printf '# connector: locked\ndriver "exec-stream-source"\nCMD = "echo run >> %s; exit 77"\nSUBJECT = "vx.locked"\nRESTART_SECS = 1\n' "$S/locked" > "$C/locked.vjs"
printf '# connector: locked_rpc\ndriver "exec-rpc"\nCMD = "echo run >> %s; exit 77"\nREQUEST_SUBJECT = "vxrpc.locked"\n' "$S/locked_rpc" > "$C/locked_rpc.vjs"
reload
sleep 4
runs_of() { wc -l < "$S/$1"; }
[ "$(runs_of locked)" = 1 ] && [ "$(runs_of locked_rpc)" = 1 ] && ok "a source and an rpc program are not started again in 4 s" \
  || ko "runs: $(runs_of locked) of the source, $(runs_of locked_rpc) of the rpc program"
curl -sf --max-time 5 "http://127.0.0.1:$PORT/topology" | matches -F 'it is started again in 10 min, or at a reload' \
  && ok "the unit's error says when it is started again" || ko "the error does not say it"
reload; sleep 2
[ "$(runs_of locked)" = 2 ] && [ "$(runs_of locked_rpc)" = 2 ] && ok "a reload starts them at once" \
  || ko "after a reload: $(runs_of locked) and $(runs_of locked_rpc) runs"
rm "${C:?}/locked.vjs" "${C:?}/locked_rpc.vjs"; reload

echo "== a request that comes too late"
cat > "$S/slow.py" <<'PY'
import json, sys, time
print('{"ready": true}', flush=True)
for line in sys.stdin:
    request = json.loads(line)
    with open(sys.argv[1], "a") as ran:
        ran.write("%s\n" % request["id"])
    time.sleep(4)
    print(json.dumps({"id": request["id"]}), flush=True)
PY
printf '# connector: slow\ndriver "exec-rpc"\nCMD = "exec python3 %s %s"\nREQUEST_SUBJECT = "vxrpc.slow"\n' "$S/slow.py" "$S/ran" > "$C/slow.vjs"
: > "$S/ran"; reload
for _ in $(seq 80); do grep -q 'serving vxrpc.slow' "$S/rt.log" && break; sleep 0.1; done
in_2s() { echo "Vejas-Expires:$(now_ms 2000)"; }
nats -s "$URL" req vxrpc.slow '{"id":1}' -H "$(in_2s)" --timeout 2s > /dev/null 2>&1 & ONE=$!
sleep 0.2
nats -s "$URL" req vxrpc.slow '{"id":2}' -H "$(in_2s)" --timeout 2s > /dev/null 2>&1 & TWO=$!
wait "$ONE" "$TWO" 2>/dev/null
sleep 4
[ "$(tr '\n' ' ' < "$S/ran")" = "1 " ] && matches 'after its caller stopped waiting: it is not run' < "$S/rt.log" \
  && ok "the second is not run" || ko "the program was given: $(tr '\n' ' ' < "$S/ran")"
rm "${C:?}/slow.vjs"
printf '#!/bin/sh\nwhile read -r _; do echo "[]"; done\n' > "$S/vejas-sap-rfc"; chmod +x "$S/vejas-sap-rfc"
printf '# connector: sap\ndriver "exec-rpc"\nCMD = "%s"\nREQUEST_SUBJECT = "vxrpc.sap"\nREADY_MS = 0\n' "$S/vejas-sap-rfc" > "$C/sap.vjs"
reload
for _ in $(seq 80); do grep -q 'serving vxrpc.sap' "$S/rt.log" && break; sleep 0.1; done
nats -s "$URL" sub vxrpc.sap --count 1 > "$S/seen" 2>&1 & SUB=$!
sleep 1
curl -s --max-time 20 -o /dev/null -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sap_list","arguments":{"pattern":"X*"}}}' "http://127.0.0.1:$PORT/mcp"
sleep 1; kill "$SUB" 2>/dev/null; wait "$SUB" 2>/dev/null
matches -E 'Vejas-Expires: ?[0-9]{13}' < "$S/seen" && ok "a request of the sap_* tools says until when it is waited for" || ko "the request: $(head -c 300 "$S/seen")"

echo
if [ "$FAILED" = 0 ]; then
  echo "PASS: the exec drivers hand over what they were given"
else
  echo "--- the runtime's log"; tail -20 "$S/rt.log"
  echo "FAIL"; exit 1
fi
