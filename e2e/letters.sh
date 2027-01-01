#!/bin/bash
# What a dead letter keeps and how it goes back. A payload that is not text
# dies, is shown by its length and is replayed byte for byte; the audit says
# under which version it died. A flow that skips what it has seen by
# `envelope.id` takes the replay of its letter, under the id the message came
# with, and `received()` gives the first message's instant, however often its
# letter goes back. Two replays of one letter at once send it once. A request that does
# not name its letters is refused, and a purge of one leaves the others.
#   e2e/letters.sh                           (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; SUB=""
trap 'kill $RT $SUB $NP 2>/dev/null; wait $RT $SUB $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

PORT="${NATS_PORT:-4351}"; HTTP="${HTTP_PORT:-8797}"
URL=nats://127.0.0.1:$PORT; H="http://127.0.0.1:$HTTP"
ports_free "$PORT" "$HTTP" || exit 1
mkdir -p "$R/flows"
# each of these fails until it is fixed below
printf '# flow: raw\nsource "vx.raw.in"\nemit "vx.raw.out", {text: event.text}\n' > "$R/flows/raw.vjs"
once(){ printf '# flow: once\nsource "vx.once.in"\nif seen(envelope.id):\n    skipped = true\nelse:\n    remember envelope.id for "7d"\n    emit f"vx.once.out.{%s}", {was: envelope.id}\nend\n' "$1" > "$R/flows/once.vjs"; }
once zone
pick(){ printf '# flow: %s\nsource "vx.%s.in"\nemit f"vx.%s.out.{%s}", {n: n}\n' "$1" "$1" "$1" "$2" > "$R/flows/$1.vjs"; }
pick two zone; pick five zone

nats-server -js -sd "$S/n" -a 127.0.0.1 -p "$PORT" > /dev/null 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
# what the bus is asked as a letter goes
nats -s $URL sub '$JS.API.STREAM.MSG.DELETE.>' --raw > "$S/deletes" 2>/dev/null & SUB=$!
deleted(){ sleep 0.3; tail -1 "$S/deletes"; }
start(){
  NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$HTTP VEJAS_ACK_WAIT_SECS=1 \
    "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 1 100); do curl -sf -o /dev/null "$H/healthz" && break; sleep 0.1; done
}
start
for unit in raw once two five; do
  for _ in $(seq 1 100); do nats -s $URL consumer info VEJAS flow_$unit > /dev/null 2>&1 && break; sleep 0.1; done
done

post(){ curl -s -m 10 -X POST -H 'Content-Type: application/json' -d "$2" "$H$1"; }
# the letters of a unit, one line each: seq, bytes or -, whether base64 shows
letters(){ curl -s -m 5 "$H/dlq" | python3 -c '
import json, sys
for d in json.load(sys.stdin)["dead_letters"]:
    if d["unit"] == sys.argv[1]:
        print(d["seq"], d.get("bytes", "-"), "payload_base64" in d)' "flow:$1"; }
waits_for(){ for _ in $(seq 1 100); do [ "$(letters "$1" | wc -l)" -ge "$2" ] && return 0; sleep 0.1; done; return 1; }
seq_of(){ letters "$1" | head -1 | cut -d' ' -f1; }
# how many messages the stream holds on a subject
held(){ nats -s $URL stream subjects VEJAS "$1" --json 2>/dev/null | python3 -c 'import json,sys; print(sum((json.load(sys.stdin) or {}).values()))'; }
# the last message on a subject, as text
last(){ nats -s $URL req '$JS.API.STREAM.MSG.GET.'"$1" "{\"last_by_subj\":\"$2\"}" --raw 2>/dev/null \
  | python3 -c 'import base64,json,sys; print(base64.b64decode(json.load(sys.stdin)["message"]["data"]).decode())'; }
reload(){ post /reload '{}' > /dev/null; sleep 1.5; }

echo "── a payload that is not text"
# Müller;12 in Windows-1252: nine bytes, one of them no UTF-8
python3 - "$PORT" <<'PY'
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), 5)
f = s.makefile("rb")
f.readline()
data = b"M\xfcller;12"
s.sendall(b'CONNECT {"verbose":false}\r\nPUB vx.raw.in %d\r\n%s\r\nPING\r\n' % (len(data), data))
while f.readline().strip() != b"PONG":
    pass
PY
waits_for raw 1 || ko "no letter for raw: $(tail -5 "$S/rt.log")"
read -r SEQ BYTES HAS <<< "$(letters raw | head -1)"
[ "$BYTES $HAS" = "9 False" ] && ok "shown by its length, without its base64" || ko "shown: $BYTES $HAS"
printf '# flow: raw\nsource "vx.raw.in"\nif unreadable:\n    emit "vx.raw.out", {base64: unreadable.base64}\nend\n' > "$R/flows/raw.vjs"
reload
post /dlq/replay "{\"seq\":$SEQ}" | matches '"replayed":1' && ok "replayed" || ko "not replayed"
deleted | matches '"no_erase":true' && ok "the replayed letter goes without being written over" || ko "asked: $(deleted)"
OUT=""; for _ in $(seq 1 50); do OUT=$(last VEJAS vx.raw.out); [ -n "$OUT" ] && break; sleep 0.1; done
echo "$OUT" | matches -F "\"$(printf 'M\374ller;12' | base64)\"" && ok "the flow got the bytes that were sent" || ko "got: $OUT"
last VEJAS_AUDIT '>' | matches -E '"died_under":\{"[^"]*":1\}' && ok "the audit says the version it died under" || ko "audit: $(last VEJAS_AUDIT '>')"

echo "── a flow that skips what it has seen"
nats -s $URL pub -H Nats-Msg-Id:ext-1 vx.once.in '{"zone":"north east"}' > /dev/null 2>&1
waits_for once 1 || ko "no letter for once"
once 'replace(zone, " ", "-")'; reload
post /dlq/replay '{"unit":"flow:once"}' | matches '"replayed":1' && ok "replayed" || ko "not replayed"
OUT=""; for _ in $(seq 1 50); do OUT=$(last VEJAS vx.once.out.north-east); [ -n "$OUT" ] && break; sleep 0.1; done
echo "$OUT" | matches -F '"was":"ext-1"' && ok "under the id the message came with" || ko "got: $OUT"
[ -z "$(letters once)" ] && ok "and no letter is left" || ko "letters: $(letters once)"

echo "── received() through a letter that is replayed, dies again and is replayed"
when(){ printf '# flow: when\nsource "vx.when.in"\nALSO = 1\nemit f"vx.when.out.{%s}", {came: received()}\nif ALSO > 1:\n    emit "vx.when.also", {came: received()}\nend\n' "$1" > "$R/flows/when.vjs"; reload; }
when zone
for _ in $(seq 1 100); do nats -s $URL consumer info VEJAS flow_when > /dev/null 2>&1 && break; sleep 0.1; done
nats -s $URL pub vx.when.in '{"zone":"north east"}' > /dev/null 2>&1
waits_for when 1 || ko "no letter for when"
# when the stream stored the message, to the millisecond
STORED=$(nats -s $URL req '$JS.API.STREAM.MSG.GET.VEJAS' '{"last_by_subj":"vx.when.in"}' --raw 2>/dev/null \
  | python3 -c 'import json,sys; t=json.load(sys.stdin)["message"]["time"][:-1]; s,_,f=t.partition("."); print(s+"."+(f+"000")[:3]+"Z")')
FIRST_LETTER=$(seq_of when)
post /dlq/replay '{"unit":"flow:when"}' | matches '"replayed":1' || ko "not replayed"
for _ in $(seq 1 100); do now=$(seq_of when); [ -n "$now" ] && [ "$now" != "$FIRST_LETTER" ] && break; sleep 0.1; done
[ -n "$now" ] && [ "$now" != "$FIRST_LETTER" ] && ok "dead again" || ko "no second letter: $(letters when)"
when 'replace(zone, " ", "-")'
post /dlq/replay '{"unit":"flow:when"}' | matches '"replayed":1' || ko "not replayed twice"
OUT=""; for _ in $(seq 1 50); do OUT=$(last VEJAS vx.when.out.north-east); [ -n "$OUT" ] && break; sleep 0.1; done
[ "$OUT" = "{\"came\":\"$STORED\"}" ] && ok "the instant the first message was stored: $STORED" || ko "stored $STORED, got: $OUT"
# a letter with no "received", its first_seen alone
nats -s $URL pub vxdlq.flow_when '{"unit":"flow:when","original_subject":"vx.when.in","payload":"{\"zone\":\"old\"}","first_seen":1700000000,"last_error":"x"}' > /dev/null 2>&1
post /dlq/replay '{"unit":"flow:when"}' | matches '"replayed":1' || ko "the letter without received is not replayed"
OUT=""; for _ in $(seq 1 50); do OUT=$(last VEJAS vx.when.out.old); [ -n "$OUT" ] && break; sleep 0.1; done
[ "$OUT" = '{"came":"2023-11-14T22:13:20.000Z"}' ] && ok "a letter that has only first_seen gives that second" || ko "got: $OUT"
# the two versions of a literal's replay, of a time travel and of a canary get the message's own instant
CANDIDATE='"file":"flows/when.vjs","candidate":"source \"vx.when.in\"\nemit \"vx.when.out.x\", {came: received(), also: 1}\n"'
instants(){ python3 -c '
import json, sys
said = json.load(sys.stdin)
each = [[emit["payload"]["came"] for side in ("before", "after") for emit in r[side]["emits"]] for r in said["results"]]
print(" ".join("=".join(sorted(set(both))) + ":" + str(len(both)) for both in each))'; }
GOT=$(post /surface/replay '{"file":"flows/when.vjs","name":"ALSO","value":2,"n":9}' | tee "$S/replayed" | instants 2>/dev/null)
echo " $GOT " | matches -F " $STORED:3 " && ok "a literal's replay gives it to both versions: $GOT" || ko "stored $STORED, the replay: ${GOT:-$(head -c 400 "$S/replayed")}"
GOT=$(post /surface/timetravel "{$CANDIDATE,\"n\":9}" | tee "$S/travel" | instants 2>/dev/null)
echo " $GOT " | matches -F " $STORED:2 " && ok "a time travel too: $GOT" || ko "stored $STORED, the time travel: ${GOT:-$(head -c 400 "$S/travel")}"
post /surface/canary/start "{$CANDIDATE}" > "$S/canary"
sleep 1
nats -s $URL pub vx.when.in '{"zone":"west"}' > /dev/null 2>&1
LAST=$(nats -s $URL req '$JS.API.STREAM.MSG.GET.VEJAS' '{"last_by_subj":"vx.when.in"}' --raw 2>/dev/null \
  | python3 -c 'import json,sys; t=json.load(sys.stdin)["message"]["time"][:-1]; s,_,f=t.partition("."); print(s+"."+(f+"000")[:3]+"Z")')
for _ in $(seq 1 100); do GOT=$(curl -s -m 5 "$H/surface/canary?file=flows/when.vjs" | tee "$S/seen" | instants 2>/dev/null); [ -n "$GOT" ] && break; sleep 0.1; done
[ "$GOT" = "$LAST:2" ] && ok "a canary too: $GOT" || ko "stored $LAST, the canary: ${GOT:-$(head -c 400 "$S/seen")}"
post /surface/canary/stop '{"file":"flows/when.vjs"}' > /dev/null

echo "── a replay as soon as a unit's source has changed"
pick moved zone; reload
for _ in $(seq 1 100); do nats -s $URL consumer info VEJAS flow_moved > /dev/null 2>&1 && break; sleep 0.1; done
nats -s $URL pub vx.moved.in '{"n":1,"zone":"north east"}' > /dev/null 2>&1
waits_for moved 1 || ko "no letter for moved"
SEQ=$(seq_of moved)
sed -i 's/"vx.moved.in"/"vx.moved.new"/' "$R/flows/moved.vjs"
# no pause: the reload has answered, the unit may not have started yet
post /reload '{}' > /dev/null
REPLY=$(post /dlq/replay "{\"seq\":$SEQ}")
echo "$REPLY" | matches -E 'no longer reads vx.moved.in|has just been loaded' && ok "the letter is not sent where nothing reads" || ko "answer: $REPLY"
[ -n "$(letters moved)" ] && ok "and it is still there" || ko "the letter is gone"

echo "── two replays of one letter at once"
nats -s $URL pub vx.two.in '{"n":1,"zone":"north east"}' > /dev/null 2>&1
waits_for two 1 || ko "no letter for two"
SEQ=$(seq_of two)
pick two n; reload
post /dlq/replay "{\"seq\":$SEQ}" > "$S/a" & A=$!
post /dlq/replay "{\"seq\":$SEQ}" > "$S/b" & B=$!
wait $A $B
[ "$(cat "$S/a" "$S/b" | grep -o '"replayed":1' | wc -l)" = "1" ] && ok "one of the two says it replayed" || ko "answers: $(cat "$S/a") / $(cat "$S/b")"
[ "$(held vx.two.in)" = "2" ] && ok "the event went back once" || ko "vx.two.in holds $(held vx.two.in)"

echo "── a request names which letters"
for n in 1 2 3 4 5; do nats -s $URL pub vx.five.in "{\"n\":$n,\"zone\":\"north east\"}" > /dev/null 2>&1; done
waits_for five 5 || ko "five letters expected: $(letters five)"
for body in '{}' '{"flow":"flow:five"}' '{"seq":1,"all":true}' '{"all":false}' '{"seq":'; do
  C=$(curl -s -m 10 -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d "$body" "$H/dlq/purge")
  [ "$C" = "400" ] && ok "400 for $body" || ko "$C for $body"
done
[ "$(letters five | wc -l)" = "5" ] && ok "none was touched" || ko "letters: $(letters five)"
post /dlq/purge "{\"seq\":\"$(seq_of five)\"}" | matches '"purged":1' && ok "one purged" || ko "not purged"
deleted | matches '"no_erase":false' && ok "a letter discarded by itself is written over" || ko "asked: $(deleted)"
[ "$(letters five | wc -l)" = "4" ] && ok "the four others stay" || ko "letters: $(letters five)"
post /dlq/purge '{"unit":"flow:five"}' | matches '"purged":4' && ok "the unit's purged" || ko "unit not purged"

echo "── the queue counts its letters, and a request on several stops where it is told"
post /dlq/purge '{"all":true}' > /dev/null
# 250 letters, written to the queue as a flow's are
printf '# flow: many\nsource "vx.many.in"\nemit "vx.many.out", {n: n}\n' > "$R/flows/many.vjs"; reload
letter='{"unit":"flow:many","original_subject":"vx.many.in","payload":"{\"n\":1}","last_error":"x"}'
nats -s $URL pub --count 250 vxdlq.flow_many "$letter" > /dev/null 2>&1
# what the list says: how many it shows, how many the queue holds
counts(){ curl -s -m 10 "$H/dlq" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(len(d["dead_letters"]), d.get("letters"))'; }
seq_at(){ nats -s $URL stream info VEJAS_DLQ --json | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"][sys.argv[1]])' "$1"; }
[ "$(counts)" = "200 250" ] && ok "200 listed of 250" || ko "listed and held: $(counts)"
FIRST=$(seq_at first_seq); NEWEST=$(seq_at last_seq)
post /dlq/replay "{\"all\":true,\"up_to\":$((FIRST + 2))}" | matches '"replayed":3' && ok "a replay up to the third letter sends three" || ko "not three replayed"
post /dlq/purge "{\"unit\":\"flow:many\",\"up_to\":$((FIRST + 12))}" | matches '"purged":10' && ok "a purge of a unit up to a letter takes those before it and it" || ko "the unit's purge: $(counts)"
nats -s $URL pub vxdlq.flow_many "$letter" > /dev/null 2>&1
post /dlq/purge "{\"all\":true,\"up_to\":$NEWEST}" | matches '"purged":237' && ok "a purge of all leaves what came since" || ko "the purge of all: $(counts)"
[ "$(counts)" = "1 1" ] && ok "the letter that came since stays" || ko "listed and held: $(counts)"

echo "── a canary leaves out the replay of another unit's letter"
post /dlq/purge '{"all":true}' > /dev/null
printf '# flow: other\nsource "vx.many.in"\nemit "vx.other.out", {n: n}\n' > "$R/flows/other.vjs"; reload
for _ in $(seq 1 100); do nats -s $URL consumer info VEJAS flow_other > /dev/null 2>&1 && break; sleep 0.1; done
nats -s $URL pub vxdlq.flow_other '{"unit":"flow:other","original_subject":"vx.many.in","payload":"{\"n\":2}","last_error":"x"}' > /dev/null 2>&1
post /surface/canary/start '{"file":"flows/many.vjs","candidate":"source \"vx.many.in\"\nemit \"vx.many.out\", {n: n}\n"}' > "$S/canary"
sleep 1
post /dlq/replay '{"unit":"flow:other"}' | matches '"replayed":1' && ok "the other unit's letter goes back" || ko "not replayed"
nats -s $URL pub vx.many.in '{"n":3}' > /dev/null 2>&1
seen(){ curl -s -m 5 "$H/surface/canary?file=flows/many.vjs" | python3 -c 'import json,sys; print(json.load(sys.stdin)["events"])'; }
for _ in $(seq 1 100); do [ "$(seen)" -ge 1 ] && break; sleep 0.1; done
sleep 1
[ "$(seen)" = "1" ] && ok "the canary counts the one event its flow runs" || ko "the canary counts $(seen): $(cat "$S/canary")"
post /surface/canary/stop '{"file":"flows/many.vjs"}' > /dev/null

echo "── a replay that is cut leaves its trace"
# the audit's last records of the letters, one line each: state, letters, count
audit_last(){ python3 - "$PORT" "$1" <<'PY'
import base64, json, subprocess, sys
url = "nats://127.0.0.1:" + sys.argv[1]
def ask(body):
    out = subprocess.run(["nats", "-s", url, "req", "$JS.API.STREAM.MSG.GET.VEJAS_AUDIT", body, "--raw"], capture_output=True, text=True).stdout
    return json.loads(out).get("message")
info = json.loads(subprocess.run(["nats", "-s", url, "stream", "info", "VEJAS_AUDIT", "--json"], capture_output=True, text=True).stdout)
last, found = info["state"]["last_seq"], []
for seq in range(last, 0, -1):
    message = ask(json.dumps({"seq": seq}))
    record = message and json.loads(base64.b64decode(message["data"]))
    if record and record.get("kind") == "dlq-replay":
        found.append(record)
    if len(found) == int(sys.argv[2]):
        break
for r in reversed(found):
    print(r.get("state"), r.get("letters", "-"), r.get("count", "-"))
PY
}
# 1,000 letters, a replay of all, and the runtime told to go while it sends
cut(){
  post /dlq/purge '{"all":true}' > /dev/null
  nats -s $URL pub --count 1000 vxdlq.flow_many "$letter" > /dev/null 2>&1
  post /dlq/replay '{"all":true}' > "$S/cut" & C=$!
  for _ in $(seq 1 500); do [ "$(seq_at messages)" -lt 990 ] && break; done
  kill "$1" $RT; wait $RT 2>/dev/null; wait $C
  LEFT=$(seq_at messages)
}
cut -TERM
GOT=$(audit_last 2 | tr '\n' ' ')
[ "$LEFT" -gt 0 ] && [ "$GOT" = "begun 1000 - done - $((1000 - LEFT)) " ] \
  && ok "told to stop: begun, then done with the $((1000 - LEFT)) sent" || ko "$LEFT left, the audit: $GOT"
matches "\"left\":$LEFT" < "$S/cut" && ok "and the answer says how many are left" || ko "answer: $(head -c 200 "$S/cut")"
start
cut -KILL
GOT=$(audit_last 1)
[ "$LEFT" -gt 0 ] && [ "$GOT" = "begun 1000 -" ] && ok "killed: begun alone, $LEFT letters left" || ko "$LEFT left, the audit: $GOT"
start

[ $fail -eq 0 ] && echo "PASS" || { echo "FAIL"; tail -20 "$S/rt.log"; }
exit $fail
