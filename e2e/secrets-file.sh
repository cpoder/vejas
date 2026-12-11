#!/bin/bash
# Secrets set at once on the file store (VEJAS_SECRETS_FILE) are all kept,
# and the file stays whole (ADR-0008).
#
#   S1 a burst     N POST /secrets/set at once, each on a reference of its
#                  own: each is answered 200, and the file holds the N, each
#                  with its value. It parses, it is the owner's alone (0600),
#                  beside it are its lock (0600) and nothing else, and the
#                  runtime resolves the references a flow reads
#   S2 a rotation  the N set again at once, each to a new value: each is
#                  answered 200, and the file holds each new value
#   S3 a bad file  a file that does not parse: the set is answered 422, the
#                  answer names the file and why, and the file is left as it is
#   S4 no lock     a directory the lock cannot be made in: the set is
#                  answered 422, the answer names the lock, and the file is
#                  left as it is (skipped as root, whom permissions do not bind)
#
# Throwaway nats(-js)+runtime on ports the system picks; teardown by PID.
#   e2e/secrets-file.sh             (needs nats-server)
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
N="${N:-20}"

S=$(mktemp -d)
NP=""; RT=""
cleanup() {
  chmod 700 "$S/secrets" 2>/dev/null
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
env NATS_URL="nats://127.0.0.1:$NPORT" VEJAS_ROOT="$S/root" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" \
  VEJAS_STREAM=TSECRETS VEJAS_SUBJECT_ROOT=vxs VEJAS_TRACES=off VEJAS_SECRETS_FILE="$FILE" \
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
burst v1
ANSWERED=$(grep -c '^200 ' "$S/answers")
[ "$ANSWERED" = "$N" ] && ok "each of the $N sets is answered 200" \
  || ko "$ANSWERED of $N sets answered 200: $(grep -v '^200 ' "$S/answers" | head -3 | tr '\n' ' ')"
OUT=$(holds v1) && ok "$OUT" || ko "$OUT"
[ "$(stat -c %a "$FILE")" = 600 ] && ok "the file is the owner's alone (0600)" || ko "the file's mode is $(stat -c %a "$FILE")"
[ "$(stat -c %a "$FILE.lock" 2>/dev/null)" = 600 ] && ok "its lock is too" || ko "its lock's mode is '$(stat -c %a "$FILE.lock" 2>/dev/null)'"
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

echo
if [ "$FAILED" = 0 ]; then
  echo "PASS: secrets set at once on the file store are all kept, and the file stays whole"
else
  echo "--- the runtime's log"; tail -20 "$S/rt.log"
  echo "FAIL"; exit 1
fi
