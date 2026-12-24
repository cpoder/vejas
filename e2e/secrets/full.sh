#!/bin/bash
# Run by e2e/secrets-file.sh (S8) inside `unshare -rm`: a user and mount
# namespace of its own. A secrets file mounted alone, on a file system of 8 KiB
# that is full: a runtime writes it in place. One set whose new text needs more
# room than is left: its status on the first line, its answer on the second,
# then "same" when the file is byte for byte as it was.
#   e2e/secrets/full.sh DIR BIN NATS_PORT
set -uo pipefail
DIR=$1; BIN=$2; NPORT=$3
RT=""
cleanup() {
  [ -n "$RT" ] && { kill "$RT" 2>/dev/null; wait "$RT" 2>/dev/null; }
  umount "$DIR/c/secrets.json" "$DIR/small" 2>/dev/null
}
trap cleanup EXIT
mkdir -p "$DIR/small" "$DIR/c" "$DIR/root"
mount -t tmpfs -o size=8k tmpfs "$DIR/small" || { echo "no file system could be mounted" >&2; exit 1; }
python3 -I -c 'import json
print(json.dumps({f"team{i}/key": "x" * 60 for i in range(40)}, indent=2))' > "$DIR/small/secrets.json"
cp "$DIR/small/secrets.json" "$DIR/before"
# what room is left goes to another file
head -c 8192 /dev/zero > "$DIR/small/other" 2>/dev/null
: > "$DIR/c/secrets.json"
mount --bind "$DIR/small/secrets.json" "$DIR/c/secrets.json" || { echo "the file could not be mounted" >&2; exit 1; }
PORT=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
env NATS_URL="nats://127.0.0.1:$NPORT" VEJAS_ROOT="$DIR/root" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" \
  VEJAS_STREAM=TSECRETSF VEJAS_SUBJECT_ROOT=vxsf VEJAS_TRACES=off \
  VEJAS_SECRETS_FILE="$DIR/c/secrets.json" "$BIN" > "$DIR/rt.out" 2> "$DIR/rt.log" &
RT=$!
echo "$RT" > "$DIR/pid"
for _ in $(seq 150); do
  curl -sf --max-time 2 -o /dev/null "http://127.0.0.1:$PORT/healthz" && break
  sleep 0.1
done
BIG=$(printf 'y%.0s' $(seq 6000))
curl -s --max-time 30 -o "$DIR/answer" -w '%{http_code}\n' -X POST \
  -d "{\"ref\": \"new/key\", \"value\": \"$BIG\"}" "http://127.0.0.1:$PORT/secrets/set"
head -c 300 "$DIR/answer"; echo
cmp -s "$DIR/c/secrets.json" "$DIR/before" && echo same || echo "changed: $(wc -c < "$DIR/c/secrets.json") bytes"
