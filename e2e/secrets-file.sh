#!/bin/bash
# Secrets set at once on the file store (VEJAS_SECRETS_FILE) are all kept,
# and the file stays whole (ADR-0008).
#
#   S1 a burst     beside the file, two files of a set's own that an earlier
#                  process with the runtime's number left; then N POST
#                  /secrets/set at once, each on a reference of its own: each
#                  is answered 200, and the file holds the N, each with its
#                  value. It parses, it is the owner's alone (0600), beside it
#                  are its lock (0600) and nothing else, and the runtime
#                  resolves the references a flow reads
#   S2 a rotation  the N set again at once, each to a new value: each is
#                  answered 200, and the file holds each new value
#   S3 a bad file  a file that does not parse: the set is answered 422, the
#                  answer names the file and why, and the file is left as it is
#   S4 no lock     a directory the lock cannot be made in: the set is
#                  answered 422, the answer names the lock, and the file is
#                  left as it is (skipped as root, whom permissions do not bind)
#   S5 no sync     a directory the set cannot open to sync it after the
#                  rename (0300), and a rotation asked for the reference over
#                  the control channel: the set stands. It is answered 200
#                  with a note that says so, logged once, the flow that reads
#                  the reference restarts, and the rotation asked is cleared
#                  (skipped as root)
#   S6 two mounts  one file mounted alone in two directories, as two
#                  containers each mount it, and a runtime on each
#                  (e2e/secrets/mounts.sh, in a user and mount namespace of
#                  its own): 50 sets at once, half on each runtime, are each
#                  answered 200 and the file holds the 50 (skipped where the
#                  system does not let a user make one, unshare -rm)
#   S7 a running   a connector sends with a secret of the file, then the file
#      sink        is changed by another hand, not the panel's: within 35 s the
#                  connector is restarted and sends with the new value, and
#                  every message arrives
#   S8 a full      a file mounted alone on a file system that is full: a set
#      file        that needs more room is answered 422 and the file is left
#      system      byte for byte (e2e/secrets/full.sh, skipped as S6 is)
#
# Throwaway nats(-js)+runtime on ports the system picks; teardown by PID.
#   e2e/secrets-file.sh             (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/secrets-file.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
[ -x "$NATSD" ] || { echo "need nats-server on PATH or in ~/.local/bin" >&2; exit 1; }
NATS="$(command -v nats || echo "$HOME/.local/bin/nats")"
[ -x "$NATS" ] || { echo "need the nats CLI on PATH or in ~/.local/bin" >&2; exit 1; }
N="${N:-20}"

S=$(mktemp -d)
NP=""; RT=""; SINK=""
cleanup() {
  chmod 700 "$S/secrets" 2>/dev/null
  # the runtimes of S6 and S8, should their scripts not have stopped them
  for p in $(cat "$S/mounts/pids" "$S/full/pid" 2>/dev/null); do kill "$p" 2>/dev/null; done
  [ -n "$SINK" ] && { kill "$SINK" 2>/dev/null; wait "$SINK" 2>/dev/null; }
  [ -n "$RT" ] && { kill "$RT" 2>/dev/null; wait "$RT" 2>/dev/null; }
  [ -n "$NP" ] && { kill "$NP" 2>/dev/null; wait "$NP" 2>/dev/null; }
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

mkdir -p "$S/root/flows" "$S/secrets"
FILE="$S/secrets/secrets.json"
# a flow that reads two of the references: GET /secrets says whether each
# resolves
printf '# flow: reads\nsource "vxs.in"\nfirst = secret("app/k0")\nlast = secret("app/k%s")\nemit "vxs.out", {n: 1}\n' \
  "$((N - 1))" > "$S/root/flows/reads.vjs"
PORT=$(free_port)
API="http://127.0.0.1:$PORT"
# a tenant, for the control channel S5 asks a rotation on (vxsc.t1.cmd)
env NATS_URL="nats://127.0.0.1:$NPORT" VEJAS_ROOT="$S/root" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" \
  VEJAS_STREAM=TSECRETS VEJAS_SUBJECT_ROOT=vxs VEJAS_TRACES=off VEJAS_SECRETS_FILE="$FILE" VEJAS_TENANT=t1 \
  "$BIN" > "$S/rt.out" 2>> "$S/rt.log" &
RT=$!
for _ in $(seq 150); do
  curl -sf --max-time 2 -o /dev/null "$API/healthz" && break
  sleep 0.1
done
curl -sf --max-time 2 -o /dev/null "$API/healthz" || { ko "the runtime never came up: $(tail -3 "$S/rt.log")"; exit 1; }

# burst PREFIX: N sets at once, from a barrier, of app/kI to PREFIX-I; each
# answer on a line of $S/answers, as "status reference [body]"
burst() {
  python3 -I - "$API" "$N" "$1" > "$S/answers" <<'PY'
import json, sys, threading, urllib.request, urllib.error
api, n, prefix = sys.argv[1], int(sys.argv[2]), sys.argv[3]
gate = threading.Barrier(n)
answers = []
def go(i):
    body = json.dumps({"ref": f"app/k{i}", "value": f"{prefix}-{i}"}).encode()
    request = urllib.request.Request(api + "/secrets/set", data=body, method="POST")
    gate.wait()
    try:
        with urllib.request.urlopen(request, timeout=60) as answer:
            answers.append(f"{answer.status} app/k{i}")
    except urllib.error.HTTPError as e:
        answers.append(f"{e.code} app/k{i} {e.read().decode()[:200]}")
    except Exception as e:
        answers.append(f"error app/k{i} {e}")
threads = [threading.Thread(target=go, args=(i,)) for i in range(n)]
[t.start() for t in threads]
[t.join() for t in threads]
print("\n".join(answers))
PY
}
# holds PREFIX: the file parses as one JSON object that holds app/kI = PREFIX-I
# for each I; it says what it found
holds() {
  python3 -I - "$FILE" "$N" "$1" <<'PY'
import json, sys
path, n, prefix = sys.argv[1], int(sys.argv[2]), sys.argv[3]
try:
    held = json.load(open(path))
except Exception as e:
    print(f"the file does not parse: {e}")
    sys.exit(1)
if not isinstance(held, dict):
    print("the file is not a JSON object")
    sys.exit(1)
wrong = [f"app/k{i}" for i in range(n) if held.get(f"app/k{i}") != f"{prefix}-{i}"]
if wrong:
    print(f"{len(wrong)} of {n} references lack their value: {' '.join(wrong)}")
    sys.exit(1)
print(f"the file parses and holds the {n} references, each with its value")
PY
}
# set REF VALUE: one set; its status on stdout, its answer in $S/answer
set_one() {
  curl -s --max-time 30 -o "$S/answer" -w '%{http_code}' -X POST \
    -d "{\"ref\": \"$1\", \"value\": \"$2\"}" "$API/secrets/set"
}

echo "== S1: $N sets at once, each on a reference of its own"
# files of a set's own that an earlier process with the runtime's number left
for count in 0 1; do echo left > "$FILE.$RT.$count.tmp"; done
burst v1
ANSWERED=$(grep -c '^200 ' "$S/answers")
[ "$ANSWERED" = "$N" ] && ok "each of the $N sets is answered 200" \
  || ko "$ANSWERED of $N sets answered 200: $(grep -v '^200 ' "$S/answers" | head -3 | tr '\n' ' ')"
OUT=$(holds v1) && ok "$OUT" || ko "$OUT"
[ "$(stat -c %a "$FILE")" = 600 ] && ok "the file is the owner's alone (0600)" || ko "the file's mode is $(stat -c %a "$FILE")"
[ "$(stat -c %a "$FILE.lock" 2>/dev/null)" = 600 ] && ok "its lock is too" || ko "its lock's mode is '$(stat -c %a "$FILE.lock" 2>/dev/null)'"
[ ! -e "$FILE.$RT.0.tmp" ] && [ ! -e "$FILE.$RT.1.tmp" ] && ok "the files an earlier process with the runtime's number left are gone" \
  || ko "an earlier process's file is left: $(ls -A "$S/secrets" | tr '\n' ' ')"
BESIDE=$(ls -A "$S/secrets" | tr '\n' ' ')
[ "$BESIDE" = "secrets.json secrets.json.lock " ] && ok "beside the file: its lock and nothing else" || ko "beside the file: $BESIDE"
RESOLVED=$(curl -s --max-time 10 "$API/secrets" | python3 -I -c 'import json, sys
print(" ".join(s["ref"] + ":" + s["status"] for s in json.load(sys.stdin)["secrets"]))')
[ "$RESOLVED" = "app/k0:ok app/k$((N - 1)):ok" ] && ok "the runtime resolves the two a flow reads: $RESOLVED" || ko "GET /secrets: $RESOLVED"

echo "== S2: the $N set again at once, each to a new value"
burst v2
ANSWERED=$(grep -c '^200 ' "$S/answers")
[ "$ANSWERED" = "$N" ] && ok "each of the $N sets is answered 200" \
  || ko "$ANSWERED of $N sets answered 200: $(grep -v '^200 ' "$S/answers" | head -3 | tr '\n' ' ')"
OUT=$(holds v2) && ok "$OUT" || ko "$OUT"

echo "== S3: a file that does not parse is left as it is"
printf '{\n  "app/k0": "v2-0",\n  "app/k1": "v2' > "$FILE"
cp "$FILE" "$S/cut"
CODE=$(set_one app/k2 v3-2)
ANSWER=$(cat "$S/answer")
[ "$CODE" = 422 ] && ok "the set is answered 422" || ko "the set is answered $CODE: $ANSWER"
[[ "$ANSWER" == "secrets file $FILE is not JSON (EOF while parsing"*"), so nothing was written" ]] \
  && ok "the answer names the file and why: $ANSWER" || ko "the answer: $ANSWER"
cmp -s "$FILE" "$S/cut" && ok "the file is left as it is" || ko "the file changed: $(head -c 200 "$FILE")"

echo "== S4: a directory the lock cannot be made in"
printf '{"app/k0": "v2-0"}' > "$FILE"
cp "$FILE" "$S/before"
rm -f "$FILE.lock"
chmod 500 "$S/secrets"
if touch "$S/secrets/probe" 2>/dev/null; then
  rm -f "$S/secrets/probe"
  echo "  skipped: this user makes files in a directory without write permission (root)"
else
  CODE=$(set_one app/k1 v3-1)
  ANSWER=$(cat "$S/answer")
  [ "$CODE" = 422 ] && ok "the set is answered 422" || ko "the set is answered $CODE: $ANSWER"
  [[ "$ANSWER" == "secrets file $FILE: its lock $FILE.lock could not be made ("*"), so nothing was written" ]] \
    && ok "the answer names the lock: $ANSWER" || ko "the answer: $ANSWER"
  cmp -s "$FILE" "$S/before" && ok "the file is left as it is" || ko "the file changed: $(head -c 200 "$FILE")"
fi
chmod 700 "$S/secrets"

echo "== S5: a set whose directory cannot be synced stands, and says so"
# field KEY ANSWER: KEY of the JSON ANSWER, a list's items on one line
field() {
  python3 -I -c 'import json, sys
try:
    value = json.loads(sys.argv[2]).get(sys.argv[1], f"no {sys.argv[1]}")
except ValueError:
    value = "an answer that is not JSON"
print(" ".join(value) if isinstance(value, list) else value)' "$1" "$2"
}
# rotation REF: whether GET /secrets says a rotation of REF is asked for
rotation() {
  curl -s --max-time 10 "$API/secrets" | python3 -I -c 'import json, sys
print(" ".join(str(s["rotation_requested"]) for s in json.load(sys.stdin)["secrets"] if s["ref"] == sys.argv[1]))' "$1"
}
for _ in $(seq 20); do
  ASKED=$("$NATS" -s "nats://127.0.0.1:$NPORT" req vxsc.t1.cmd '{"id": "s5", "cmd": "rotate_requested", "args": {"ref": "app/k0"}}' \
    --raw --timeout 2s 2>&1)
  [ "$(rotation app/k0)" = True ] && break
  sleep 0.5
done
[ "$(rotation app/k0)" = True ] && ok "a rotation of app/k0 is asked for" || ko "the rotation asked: $ASKED; GET /secrets says $(rotation app/k0)"
chmod 300 "$S/secrets"
if ls "$S/secrets" > /dev/null 2>&1; then
  echo "  skipped: this user opens a directory without read permission (root)"
else
  CODE=$(set_one app/k0 v5-0)
  ANSWER=$(cat "$S/answer")
  [ "$CODE" = 200 ] && ok "the set is answered 200" || ko "the set is answered $CODE: $ANSWER"
  NOTE="secrets file $FILE is written, but its directory $S/secrets could not be synced (Permission denied (os error 13)): the set may not stand after a power loss"
  SAID=$(field note "$ANSWER")
  [ "$SAID" = "$NOTE" ] && ok "its answer says so: $SAID" || ko "its answer: $ANSWER"
  RESTARTED=$(field restarted "$ANSWER")
  [ "$RESTARTED" = flow:reads ] && ok "the flow that reads app/k0 restarts" || ko "restarted: $RESTARTED"
  HELD=$(python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1])).get("app/k0"))' "$FILE" 2>&1)
  [ "$HELD" = v5-0 ] && ok "the file holds the new value" || ko "the file holds $HELD"
  [ "$(rotation app/k0)" = False ] && ok "the rotation asked is cleared" || ko "GET /secrets says a rotation of app/k0 is asked: $(rotation app/k0)"
  LOGGED=$(grep -cF "[vejas] secret app/k0 set: $NOTE" "$S/rt.log")
  [ "$LOGGED" = 1 ] && ok "the runtime logs it once" || ko "the runtime logs it $LOGGED times: $(tail -3 "$S/rt.log")"
fi
chmod 700 "$S/secrets"

echo "== S6: two runtimes that each mount the file alone"
mkdir -p "$S/mounts"
if ! (cd "$S/mounts" && touch probe-a probe-b && unshare -rm mount --bind probe-a probe-b) > /dev/null 2>&1; then
  echo "  skipped: this system does not let a user mount a file in a namespace of its own (unshare -rm)"
else
  rm -f "$S/mounts/probe-a" "$S/mounts/probe-b"
  M=50
  unshare -rm bash e2e/secrets/mounts.sh "$S/mounts" "$BIN" "$NPORT" "$M" > "$S/mounts/answers" 2> "$S/mounts/err"
  ANSWERED=$(grep -c '^200 ' "$S/mounts/answers")
  [ "$ANSWERED" = "$M" ] && ok "each of the $M sets is answered 200" \
    || ko "$ANSWERED of $M sets answered 200: $(grep -v '^200 ' "$S/mounts/answers" | head -3 | tr '\n' ' ') $(tail -3 "$S/mounts/err")"
  OUT=$(python3 -I - "$S/mounts/host.json" "$M" <<'PY'
import json, sys
path, n = sys.argv[1], int(sys.argv[2])
try:
    held = json.load(open(path))
except Exception as e:
    print(f"the file does not parse: {e}")
    sys.exit(1)
wrong = [f"app/m{i}" for i in range(n) if held.get(f"app/m{i}") != f"m{i}"]
if wrong:
    print(f"{len(wrong)} of {n} references lack their value: {' '.join(wrong[:8])}")
    sys.exit(1)
print(f"the file parses and holds the {n} references, each with its value")
PY
  ) && ok "$OUT" || ko "$OUT"
  BESIDE="$(ls -A "$S/mounts/c1" | tr '\n' ' ')| $(ls -A "$S/mounts/c2" | tr '\n' ' ')"
  [ "$BESIDE" = "secrets.json secrets.json.lock | secrets.json secrets.json.lock " ] \
    && ok "beside each mount: its lock and nothing else" || ko "beside the mounts: $BESIDE"
fi

echo "== S7: the file changed by another hand under a running sink"
SPORT=$(free_port)
: > "$S/sent"
python3 -I - "$SPORT" "$S/sent" <<'PY' &
import http.server, sys
port, sent = int(sys.argv[1]), sys.argv[2]
class Sink(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0)).decode()
        open(sent, "a").write(f"{self.headers.get('Authorization')} {body}\n")
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()
    def log_message(self, *a):
        pass
http.server.ThreadingHTTPServer(("127.0.0.1", port), Sink).serve_forever()
PY
SINK=$!
for _ in $(seq 100); do
  (exec 3<>"/dev/tcp/127.0.0.1/$SPORT") 2>/dev/null && break
  sleep 0.1
done
mkdir -p "$S/root/connectors"
printf '# connector: crm\ndriver "http-out"\nSUBJECT = "vxs.crm"\nURL = "http://127.0.0.1:%s/in"\nHEADERS = {"Authorization": secret("app/token")}\n' \
  "$SPORT" > "$S/root/connectors/crm.vjs"
CODE=$(set_one app/token token-of-the-panel)
[ "$CODE" = 200 ] && ok "app/token is set from the panel" || ko "the set is answered $CODE: $(cat "$S/answer")"
curl -s --max-time 30 -o /dev/null -X POST "$API/reload"
# sent ID VALUE: a message, and whether the sink sent it with VALUE within 35 s
sent() {
  "$NATS" -s "nats://127.0.0.1:$NPORT" pub vxs.crm "{\"id\": \"$1\"}" > /dev/null 2>&1
  for _ in $(seq 350); do
    grep -F "\"$1\"" "$S/sent" | matches -F "$2 {\"id\":" && return 0
    sleep 0.1
  done
  return 1
}
sent one token-of-the-panel && ok "the sink sends with it" || ko "the sink sent: $(tail -3 "$S/sent"); $(tail -3 "$S/rt.log")"
python3 -I - "$FILE" <<'PY'
import json, os, sys
path = sys.argv[1]
held = json.load(open(path))
held["app/token"] = "token-of-another-hand"
open(path + ".hand", "w").write(json.dumps(held))
os.replace(path + ".hand", path)
PY
CHANGED=$SECONDS
# the new run says it consumes once the run it replaces has ended: a message
# published before that may still be that run's
for _ in $(seq 350); do
  [ "$(grep -cF "[connector:crm] consuming vxs.crm" "$S/rt.log")" -ge 2 ] && break
  sleep 0.1
done
sent two token-of-another-hand && ok "the sink sends with the new value, $((SECONDS - CHANGED)) s after the file changed" \
  || ko "the sink sent: $(tail -3 "$S/sent"); $(tail -3 "$S/rt.log")"
RESTARTS=$(grep -cF "secret app/token changed: restarted connector:crm" "$S/rt.log")
[ "$RESTARTS" = 1 ] && ok "the connector is restarted once" || ko "restarted $RESTARTS times"
[ "$(wc -l < "$S/sent")" = 2 ] && ok "each message arrives once" || ko "the sink received: $(cat "$S/sent")"

echo "== S8: a file mounted alone on a full file system"
mkdir -p "$S/full"
if ! (cd "$S/full" && mkdir probe && unshare -rm mount -t tmpfs tmpfs probe) > /dev/null 2>&1; then
  echo "  skipped: this system does not let a user mount a file system in a namespace of its own (unshare -rm)"
else
  rmdir "$S/full/probe"
  unshare -rm bash e2e/secrets/full.sh "$S/full" "$BIN" "$NPORT" > "$S/full/said" 2> "$S/full/err"
  CODE=$(sed -n 1p "$S/full/said"); ANSWER=$(sed -n 2p "$S/full/said")
  [ "$CODE" = 422 ] && ok "the set is answered 422" || ko "the set is answered $CODE: $ANSWER $(tail -3 "$S/full/err")"
  printf '%s\n' "$ANSWER" | matches -F "could not be given room for the new text (No space left on device" \
    && ok "the answer says why: $ANSWER" || ko "the answer: $ANSWER"
  [ "$(sed -n 3p "$S/full/said")" = same ] && ok "the file is left as it was" || ko "the file: $(sed -n 3p "$S/full/said")"
fi

echo
if [ "$FAILED" = 0 ]; then
  echo "PASS: secrets set at once on the file store are all kept, and the file stays whole"
else
  echo "--- the runtime's log"; tail -20 "$S/rt.log"
  echo "FAIL"; exit 1
fi
