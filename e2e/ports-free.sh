#!/bin/bash
# The guard of the e2e scripts that bind a fixed port (ports_free, e2e/lib.sh).
# Each one checks its ports before it starts anything, and stops on a port
# something already listens on, naming it: it would otherwise talk to that
# process, a demo running on the same machine for one. The cases hold a port
# the system picks with a listener of their own, so they run anywhere.
#   e2e/ports-free.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
S=$(mktemp -d); L=""
trap 'kill $L 2>/dev/null; wait $L 2>/dev/null; rm -rf "$S"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

# a listener on a port the system picks: it says its port, then holds it
python3 -c 'import socket, time
s = socket.socket(); s.bind(("127.0.0.1", 0)); s.listen()
print(s.getsockname()[1], flush=True)
time.sleep(600)' > "$S/port" & L=$!
for _ in $(seq 50); do [ -s "$S/port" ] && break; sleep 0.1; done
TAKEN=$(cat "$S/port")
[ -n "$TAKEN" ] || { echo "the listener never said its port" >&2; exit 1; }
# a port bound and let go: nothing listens on it
FREE=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')

echo "── a free port passes; a taken one fails, named"
ports_free "$FREE" 2> "$S/err" && [ ! -s "$S/err" ] \
  && ok "port $FREE, free, passes and says nothing" || ko "port $FREE, free: $(cat "$S/err")"
if ports_free "$FREE" "$TAKEN" 2> "$S/err"; then
  ko "port $TAKEN passed while a listener holds it"
elif grep -q "port $TAKEN is already taken" "$S/err" && ! grep -q "port $FREE " "$S/err"; then
  ok "port $TAKEN, held, fails and is named; port $FREE beside it is not"
else
  ko "the refusal says: $(cat "$S/err")"
fi

echo "── a script that calls it stops before it starts anything"
OUT=$(bash -c '. e2e/lib.sh; ports_free "$1" || exit 1; echo "the runtime starts"' a-test.sh "$TAKEN" 2>&1); CODE=$?
[ "$CODE" = 1 ] && [[ "$OUT" == *"port $TAKEN is already taken"* ]] && [[ "$OUT" != *"the runtime starts"* ]] \
  && ok "it exits 1 and names port $TAKEN" || ko "it exited $CODE and said: $OUT"

echo "── the port passes once its listener is gone"
kill $L; wait $L 2>/dev/null; L=""
ports_free "$TAKEN" 2> "$S/err" && ok "port $TAKEN passes" || ko "port $TAKEN: $(cat "$S/err")"

[ $fail -eq 0 ] && echo "A TAKEN PORT STOPS THE SCRIPT" || echo "PORT GUARD REGRESSION: do not ship"
exit $fail
