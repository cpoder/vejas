#!/bin/bash
# The IBM MQ bridge (ADR-0023) on the real binary and a real bus, against the
# stand-in of the client library (connectors/mq/stand-in), with no queue
# manager. Emits are emulated with `nats pub` and the headers the runtime
# would set on them.
#  a) a queue manager that restarts during a batch of 13: all 13 on the queue;
#  b) a commit that answers 2003 with a warning loses nothing;
#  c) a full queue holds the sink, and takes every message once it has room;
#  d) a message over the queue's length is a dead letter, the nine others go;
#  e) what a sink put is there after a restart of the queue manager;
#  f) text reaches a reader in its own code page: UTF-8 from the sink;
#  g) the emit's id is the message id, and a flow sets the correlation id and
#     the reply queue; a body without the dedup field is a dead letter;
#  h) a source reads text of code pages 819 and 500 as UTF-8, a message with
#     properties as its body alone, and says what a message carries;
#  i) a message that cannot be converted goes as it is, with its CCSID;
#  j) a source whose connection breaks before its commit opens it again: twice
#     on the bus, once with VEJAS_MQ_DEDUPE_MESSAGE_ID=1;
#  k) a stop during a batch or a hold ends the bridge, and loses nothing;
#  l) settings that cannot work are refused by name, and no line shows a
#     password.
#   e2e/mq.sh          (needs nats-server, the nats CLI and python3)
#   MQ_BIN=…           another build of the bridge
#   MQ_STANDIN=…       another build of the stand-in
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${MQ_BIN:-connectors/mq/target/release/vejas-mq}"
LIB="${MQ_STANDIN:-connectors/mq/stand-in/target/release/libmq_stand_in.so}"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path connectors/mq/Cargo.toml" >&2; exit 1; }
[ -f "$LIB" ] || { echo "build first: cargo build --release --manifest-path connectors/mq/stand-in/Cargo.toml" >&2; exit 1; }
LIB=$(realpath "$LIB")
MQQ=$PWD/connectors/mq/stand-in/mqq.py
S=$(mktemp -d); NP=""; URL=""; PIDS=""
declare -A PID
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
cleanup(){
  for p in $PIDS; do kill "$p" 2>/dev/null; done
  for p in $PIDS; do wait "$p" 2>/dev/null; done
  [ -n "$NP" ] && { kill "$NP" 2>/dev/null; wait "$NP" 2>/dev/null; }
  rm -rf "$S"
}
trap cleanup EXIT

mq(){ python3 "$MQQ" "$S/$1" "${@:2}"; }         # row, then mqq.py's words
count(){ mq "$1" count "$2"; }                    # row, queue
faults(){ mkdir -p "$S/$1"; printf '%s\n' "${@:2}" > "$S/$1/faults"; }
bridge(){ # row, name, then env assignments: one bridge, its log in $S/<name>.log
  local row=$1 name=$2; shift 2
  mkdir -p "$S/$row"
  env NATS_URL=$URL VEJAS_MQ_LIB=$LIB MQ_STANDIN_DIR="$S/$row" VEJAS_MQ_QMGR=QM1 VEJAS_MQ_QUEUE=Q VEJAS_MQ_WAIT_SECS=1 "$@" \
    "$BIN" > "$S/$name.log" 2>&1 &
  PID[$name]=$!; PIDS="$PIDS $!"
}
# The durable that the sink of vx.mq.<row> left when it ran before: it reads
# what was published since, where a sink that is new on the bus reads what
# comes from its start on.
ran_before(){
  nats -s "$URL" consumer add VEJAS "mq_$1" --filter "vx.mq.$1" --pull --deliver all --ack explicit --defaults > /dev/null \
    || ko "no durable mq_$1"
}
sink(){ # row, then env assignments: the sink of vx.mq.<row>
  local row=$1; shift
  bridge "$row" "$row" VEJAS_MQ_MODE=sink VEJAS_MQ_SUBJECT="vx.mq.$row" VEJAS_MQ_DURABLE="mq_$row" "$@"
}
source_(){ # row, name, then env assignments: a source into vx.mq.<name>
  local row=$1 name=$2; shift 2
  bridge "$row" "$name" VEJAS_MQ_MODE=source VEJAS_MQ_SUBJECT="vx.mq.$name" "$@"
}
stop(){ # name: SIGTERM, then its exit code, within 15 s
  local pid=${PID[$1]}
  kill "$pid" 2>/dev/null
  for _ in $(seq 1 150); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
  if kill -0 "$pid" 2>/dev/null; then kill -9 "$pid"; wait "$pid" 2>/dev/null; return 124; fi
  wait "$pid" 2>/dev/null
}
said(){ # name, pattern, [tenths of a second]: its log comes to hold the pattern
  for _ in $(seq 1 "${3:-100}"); do grep -qE -- "$2" "$S/$1.log" 2>/dev/null && return 0; sleep 0.1; done; return 1
}
queued(){ # row, count, [tenths]: the queue Q comes to hold as many messages
  for _ in $(seq 1 "${3:-100}"); do [ "$(count "$1" Q)" -ge "$2" ] 2>/dev/null && return 0; sleep 0.1; done; return 1
}
stored(){ # subject: how many messages the stream holds on it
  nats -s "$URL" stream subjects VEJAS --json 2>/dev/null | python3 -c 'import json,sys; print((json.load(sys.stdin) or {}).get(sys.argv[1], 0))' "$1"
}
waitfor(){ # subject, count, [tenths]
  for _ in $(seq 1 "${3:-100}"); do [ "$(stored "$1")" -ge "$2" ] 2>/dev/null && return 0; sleep 0.1; done; return 1
}
get(){ # stream, subject filter: each message as {subject, headers, body, hex}, one per line
  python3 - "$URL" "$1" "$2" <<'PY'
import base64, json, subprocess, sys
url, stream, subj, seq = sys.argv[1], sys.argv[2], sys.argv[3], 1
while True:
    raw = subprocess.run(["nats", "-s", url, "req", f"$JS.API.STREAM.MSG.GET.{stream}",
                          json.dumps({"seq": seq, "next_by_subj": subj})], capture_output=True, text=True).stdout
    try:
        msg = json.loads(raw).get("message")
    except Exception:
        break
    if not msg:
        break
    headers = {}
    for line in base64.b64decode(msg.get("hdrs") or "").decode().split("\r\n")[1:]:
        if ":" in line:
            name, value = line.split(":", 1)
            headers[name.strip()] = value.strip()
    data = base64.b64decode(msg.get("data") or "")
    print(json.dumps({"subject": msg["subject"], "headers": headers, "body": data.decode(errors="replace"), "hex": data.hex()}, ensure_ascii=False))
    seq = msg["seq"] + 1
PY
}
is(){ # JSON lines, a python expression over `m`, the list of them
  python3 -c 'import json,sys; m=[json.loads(l) for l in sys.stdin if l.strip()]; sys.exit(0 if eval(sys.argv[1]) else 1)' "$1"
}
letters(){ get VEJAS_DLQ "vxdlq.>" 2>/dev/null | matches -F -- "$1"; }
publish(){ # subject, count, [body with {{Count}}]
  nats -s "$URL" pub "$1" --count "$2" "${3:-{\"n\":{{Count\}\}}}" > /dev/null 2>&1
}
numbers(){ mq "$1" list Q | python3 -c 'import json,sys; print(sorted(json.loads(json.loads(l)["body"])["n"] for l in sys.stdin))'; }
ALL13="[$(seq -s ', ' 1 13)]"

printf 'host: 127.0.0.1\nport: -1\nmax_payload: 8388608\njetstream { store_dir: "%s" }\n' "$S/n" > "$S/nats.conf"
nats-server -c "$S/nats.conf" > "$S/nats.log" 2>&1 & NP=$!
for _ in $(seq 1 100); do
  NPORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats.log" | grep -o '[0-9]*$')
  [ -n "$NPORT" ] && break; sleep 0.1
done
[ -n "${NPORT:-}" ] || { echo "nats-server never said its port: $(tail -3 "$S/nats.log")"; exit 1; }
URL=nats://127.0.0.1:$NPORT
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
nats -s $URL stream add VEJAS --subjects 'vx.>' --defaults > /dev/null || { echo "no VEJAS stream"; exit 1; }

echo "a) a queue manager that restarts during a batch"
ran_before a
publish vx.mq.a 13
faults a "restart put 4"
sink a
queued a 13 150; sleep 1
if [ "$(numbers a)" = "$ALL13" ]; then ok "13 of 13 on the queue, none twice"; else ko "on the queue: $(numbers a)"; fi
stop a

echo "b) a commit that answers 2003 with a warning"
ran_before b
publish vx.mq.b 13
faults b "fail cmit 1 1 2003"
sink b
queued b 13 100; sleep 1
if [ "$(numbers b)" = "$ALL13" ]; then ok "13 of 13 on the queue, none twice"; else ko "on the queue: $(numbers b)"; fi
stop b

echo "c) a full queue, emptied later"
ran_before c
faults c "full Q 2"
publish vx.mq.c 5
sink c
queued c 2 100
if said c "held|holds" 100; then ok "the sink holds"; else ko "no hold is said: $(tail -1 "$S/c.log")"; fi
first=$(numbers c)
mq c clear Q; faults c
queued c 3 150; sleep 0.5
if [ "$first, $(numbers c)" = "[1, 2], [3, 4, 5]" ]; then ok "all 5 delivered"; else ko "delivered: $first then $(numbers c)"; fi
stop c

echo "d) a message over the queue's length among nine others"
ran_before d
faults d "maxlen 100"
publish vx.mq.d 4
nats -s $URL pub vx.mq.d "{\"n\":99,\"pad\":\"$(printf 'x%.0s' $(seq 1 200))\"}" > /dev/null 2>&1
publish vx.mq.d 5 '{"n":{{Count}},"after":true}'
sink d
queued d 9 100; sleep 1
if [ "$(count d Q)" = 9 ]; then ok "the nine others are on the queue"; else ko "on the queue: $(count d Q) of 9"; fi
if letters 2030; then ok "a dead letter names 2030"; else ko "no dead letter names 2030"; fi
stop d

echo "e) a restart of the queue manager after the sink"
ran_before e
publish vx.mq.e 5
sink e
queued e 5 100; stop e
mq e restart Q
if [ "$(count e Q)" = 5 ]; then ok "all 5 are there"; else ko "there after the restart: $(count e Q) of 5"; fi

echo "f) the sink's text"
ran_before f
nats -s $URL pub vx.mq.f '{"name":"René","amount":"12,50 £"}' > /dev/null 2>&1
sink f
queued f 1 100
if mq f list Q | is 'm[0]["ccsid"]==1208 and m[0]["format"]=="MQSTR" and m[0]["encoding"]==546 and "René" in m[0]["body"]'; then
  ok "1208, MQSTR: a reader in any code page converts it"
else ko "put as: $(mq f list Q | head -1)"; fi
# bytes that are no UTF-8 go without a format
printf '\xff\xfe\x00\x01' | nats -s $URL pub vx.mq.f --force-stdin > /dev/null 2>&1
queued f 2 100
if mq f list Q | is 'm[1]["format"]=="" and m[1]["hex"]=="fffe0001"'; then ok "other bytes go as MQFMT_NONE"; else ko "put as: $(mq f list Q | tail -1)"; fi
stop f

echo "g) the ids a sink sets"
ran_before g
CORREL=$(printf 'ab%.0s' $(seq 1 24))
nats -s $URL pub vx.mq.g -H "Nats-Msg-Id:order-7" -H "mq-correlation-id:$CORREL" -H "mq-reply-to-queue:REPLIES@QM2" '{"order":"7"}' > /dev/null 2>&1
sink g VEJAS_MQ_DEDUP_FIELD=order
queued g 1 100
WANT=$(python3 -c 'import hashlib; print(hashlib.sha256(b"order-7").hexdigest()[:48])')
if mq g list Q | is "m[0]['msgid']=='$WANT'"; then ok "the message id is the emit's, hashed"; else ko "message id: $(mq g list Q | head -1)"; fi
if mq g list Q | is "m[0]['correlid']=='$CORREL' and m[0]['reply']=='REPLIES' and m[0]['reply_qmgr']=='QM2'"; then
  ok "the correlation id and the reply queue are the flow's"
else ko "put as: $(mq g list Q | head -1)"; fi
nats -s $URL pub vx.mq.g '{"other":1}' > /dev/null 2>&1
nats -s $URL pub vx.mq.g -H "mq-correlation-id:xyz" '{"order":"9"}' > /dev/null 2>&1
nats -s $URL pub vx.mq.g '{"order":"8"}' > /dev/null 2>&1
queued g 2 100; sleep 1
if [ "$(count g Q)" = 2 ]; then ok "the message after them is delivered, they are not"; else ko "on the queue: $(count g Q) of 2"; fi
if letters "VEJAS_MQ_DEDUP_FIELD" && letters "48 hexadecimal"; then ok "both are dead letters that say why"; else ko "no dead letter says why"; fi
stop g

echo "h) a source reads text as text"
mq h put Q --ccsid 819 --body '{"name":"René","amount":"12,50"}' --correlid 01ff --reply REPLIES --reply-qmgr QM2 --msgid 414d51aa
mq h put Q --ccsid 500 --body '{"name":"René","amount":"12,50"}'
mq h put Q --body '{"jms":true}' --properties '<mcd><Msd>jms_text</Msd></mcd>'
source_ h h
waitfor vx.mq.h 3 100
got=$(get VEJAS vx.mq.h)
if echo "$got" | is 'all(x["body"]=="{\"name\":\"René\",\"amount\":\"12,50\"}" for x in m[:2])'; then ok "819 and 500 arrive as UTF-8"; else ko "on the bus: $(echo "$got" | head -2)"; fi
if echo "$got" | is 'm[2]["body"]=="{\"jms\":true}"'; then ok "a message with properties is its body alone"; else ko "on the bus: $(echo "$got" | tail -1)"; fi
if echo "$got" | is 'h=m[0]["headers"]; h["mq-message-id"]=="414d51aa".ljust(48,"0") and h["mq-correlation-id"]=="01ff".ljust(48,"0") and h["mq-reply-to-queue"]=="REPLIES@QM2" and h["mq-user"]=="tester" and h["Vejas-Time"]' 2>/dev/null \
  || echo "$got" | is '[m[0]["headers"].get(k) for k in ("mq-message-id","mq-correlation-id","mq-reply-to-queue","mq-user")]==["414d51aa".ljust(48,"0"),"01ff".ljust(48,"0"),"REPLIES@QM2","tester"] and "Vejas-Time" in m[0]["headers"] and "mq-correlation-id" not in m[1]["headers"]'; then
  ok "ids, reply queue, user and time are headers"
else ko "headers: $(echo "$got" | head -1)"; fi
stop h

echo "i) what cannot be converted"
mq i put Q --ccsid 819 --format "" --body '{"name":"René"}'
mq i put Q --ccsid 819 --format "" --body '{"name":"Zoé"}'
# 3 MB in 819, 6 MB in UTF-8: over the source's first buffer, 4 MiB
mq i put Q --ccsid 819 --body 'é' --repeat 3000000
source_ i i
waitfor vx.mq.i 3 100
got=$(get VEJAS vx.mq.i)
if echo "$got" | is 'len(m)==3 and m[2]["body"]=="é"*3000000 and "mq-ccsid" not in m[2]["headers"]'; then ok "a text that grows past the buffer is read again whole"; else ko "stored $(stored vx.mq.i) of 3"; fi
if echo "$got" | is 'm[0]["hex"]=="7b226e616d65223a2252656ee9227d" and m[0]["headers"].get("mq-ccsid")=="819" and m[0]["headers"].get("mq-encoding")=="546" and m[0]["headers"].get("mq-format")==""'; then
  ok "as it is, with its CCSID, encoding and format"
else ko "on the bus: $(echo "$got" | head -1)"; fi
if [ "$(grep -c 'CCSID 819' "$S/i.log")" = 1 ]; then ok "the log says it once"; else ko "said $(grep -c 'CCSID 819' "$S/i.log") times"; fi
stop i

echo "j) a source whose connection breaks before its commit"
for row in j1 j2; do
  mq $row put Q --body '{"n":1}'; mq $row put Q --body '{"n":2}'
  faults $row "break cmit 1"
done
source_ j1 j1
source_ j2 j2 VEJAS_MQ_DEDUPE_MESSAGE_ID=1
waitfor vx.mq.j1 3 100; waitfor vx.mq.j2 2 100; sleep 1
if [ "$(stored vx.mq.j1)" = 3 ] && [ "$(count j1 Q)" = 0 ]; then ok "the source goes on: the first twice, the second once"; else ko "stored $(stored vx.mq.j1), left $(count j1 Q)"; fi
if [ "$(stored vx.mq.j2)" = 2 ]; then ok "with VEJAS_MQ_DEDUPE_MESSAGE_ID=1, once each"; else ko "stored $(stored vx.mq.j2) of 2"; fi
if kill -0 "${PID[j1]}" 2>/dev/null; then ok "the process stays up"; else ko "the source ended"; fi
stop j1; stop j2

echo "k) a stop during a batch and during a hold"
faults k1 "slow put 200"
ran_before k1
publish vx.mq.k1 13
sink k1
for _ in $(seq 1 100); do [ "$(grep -c '^put ' "$S/k1/calls" 2>/dev/null)" -ge 3 ] 2>/dev/null && break; sleep 0.1; done
stop k1; code=$?
faults k1
done_=$(count k1 Q)
sink k1
queued k1 13 100; sleep 1
if [ $code = 0 ] && [ "$done_" -gt 0 ] && [ "$done_" -lt 13 ] && [ "$(numbers k1)" = "$ALL13" ]; then ok "stopped with $done_ put; the rest once, after a restart"; else ko "exit $code with $done_ put, then: $(numbers k1)"; fi
stop k1
faults k2 "full Q 0"
ran_before k2
publish vx.mq.k2 3
sink k2
said k2 "held|holds" 100
stop k2; code=$?
faults k2
sink k2
queued k2 3 100
if [ $code = 0 ] && [ "$(count k2 Q)" = 3 ]; then ok "stopped during a hold, and nothing is lost"; else ko "exit $code, then $(count k2 Q) of 3"; fi
stop k2

echo "l) settings"
refused(){ # what the message says, then env assignments
  local want=$1 name=l$RANDOM; shift
  bridge l $name VEJAS_MQ_MODE=sink VEJAS_MQ_SUBJECT=vx.mq.l VEJAS_MQ_DURABLE=mq_l "$@"
  if said $name "$want" 50; then
    wait "${PID[$name]}"; code=$?
    [ $code = 2 ] && ok "refused: $want" || ko "$want: exit $code"
  else ko "$want: not said: $(tail -1 "$S/$name.log")"; stop $name; fi
}
refused "VEJAS_MQ_DURABLE is required" VEJAS_MQ_DURABLE=
refused "VEJAS_MQ_PASSWORD" VEJAS_MQ_USER=app
refused "VEJAS_MQ_USER" VEJAS_MQ_PASSWORD=s3cretpass
refused "VEJAS_MQ_QUEUE" VEJAS_MQ_QUEUE="$(printf 'Q%.0s' $(seq 1 49))"
refused "VEJAS_MQ_COMPETING" VEJAS_MQ_COMPETING=yes
# a queue manager that refuses the user and says its password back in no line
faults l "fail connx 1 2 2035"
bridge l pw VEJAS_MQ_MODE=sink VEJAS_MQ_SUBJECT=vx.mq.l VEJAS_MQ_DURABLE=mq_l VEJAS_MQ_USER=app VEJAS_MQ_PASSWORD=s3cretpass \
  VEJAS_MQ_QUEUE=s3cretpass
said pw "2035" 50
if grep -q s3cretpass "$S/pw.log"; then ko "a line shows the password"; else ok "no line shows the password"; fi
stop pw

[ $fail = 0 ] && echo "IBM MQ: all rows hold" || { echo "IBM MQ: some rows do not hold"; exit 1; }
