#!/bin/bash
# Run by e2e/secrets-file.sh (S6) inside `unshare -rm`: a user and mount
# namespace of its own, where a user mounts a file onto another without root.
# One file, DIR/host.json, mounted alone onto DIR/c1/secrets.json and onto
# DIR/c2/secrets.json, as two containers each mount the host's file, and a
# runtime on each, which cannot rename over its file and writes it in place.
# N sets at once, of app/mI to mI, the even ones on the first runtime and the
# odd ones on the second: each answer on a line, "status reference [body]".
# The runtimes' PIDs go to DIR/pids, for e2e/secrets-file.sh to stop them
# should this script not.
#   e2e/secrets/mounts.sh DIR BIN NATS_PORT N
set -uo pipefail
DIR=$1; BIN=$2; NPORT=$3; N=$4
RTS=""
cleanup() {
  for p in $RTS; do kill "$p" 2>/dev/null; wait "$p" 2>/dev/null; done
  umount "$DIR/c1/secrets.json" "$DIR/c2/secrets.json" 2>/dev/null
}
trap cleanup EXIT
mkdir -p "$DIR/c1" "$DIR/c2" "$DIR/root"
echo '{}' > "$DIR/host.json"
chmod 600 "$DIR/host.json"
: > "$DIR/c1/secrets.json"
: > "$DIR/c2/secrets.json"
mount --bind "$DIR/host.json" "$DIR/c1/secrets.json" && mount --bind "$DIR/host.json" "$DIR/c2/secrets.json" \
  || { echo "the file could not be mounted" >&2; exit 1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

APIS=()
for i in 1 2; do
  PORT=$(free_port)
  env NATS_URL="nats://127.0.0.1:$NPORT" VEJAS_ROOT="$DIR/root" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" \
    VEJAS_STREAM="TSECRETSM$i" VEJAS_SUBJECT_ROOT="vxsm$i" VEJAS_TRACES=off \
    VEJAS_SECRETS_FILE="$DIR/c$i/secrets.json" "$BIN" > "$DIR/rt$i.out" 2>> "$DIR/rt$i.log" &
  RTS="$RTS $!"
  echo "$!" >> "$DIR/pids"
  APIS+=("http://127.0.0.1:$PORT")
done
for api in "${APIS[@]}"; do
  for _ in $(seq 150); do
    curl -sf --max-time 2 -o /dev/null "$api/healthz" && break
    sleep 0.1
  done
  curl -sf --max-time 2 -o /dev/null "$api/healthz" || { echo "a runtime never came up: $(tail -3 "$DIR"/rt*.log)" >&2; exit 1; }
done

python3 -I - "$N" "${APIS[@]}" <<'PY'
import json, sys, threading, urllib.request, urllib.error
n, apis = int(sys.argv[1]), sys.argv[2:]
gate = threading.Barrier(n)
answers = []
def go(i):
    body = json.dumps({"ref": f"app/m{i}", "value": f"m{i}"}).encode()
    request = urllib.request.Request(apis[i % 2] + "/secrets/set", data=body, method="POST")
    gate.wait()
    try:
        with urllib.request.urlopen(request, timeout=60) as answer:
            answers.append(f"{answer.status} app/m{i}")
    except urllib.error.HTTPError as e:
        answers.append(f"{e.code} app/m{i} {e.read().decode()[:200]}")
    except Exception as e:
        answers.append(f"error app/m{i} {e}")
threads = [threading.Thread(target=go, args=(i,)) for i in range(n)]
[t.start() for t in threads]
[t.join() for t in threads]
print("\n".join(answers))
PY
