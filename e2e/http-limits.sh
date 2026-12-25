#!/bin/bash
# The panel and api server holds every client to a bound. tiny_http 0.12.0, as
# released, drained an unread body with one allocation of its declared length:
# `GET /healthz` with `Content-Length: 1099511627776` answered, then aborted the
# runtime. It read with no timeout and no thread bound, so slow clients pinned
# threads for good, and the accept loop's 503 drained bodies inline. The
# vendored copy (third_party/tiny_http/README.md) bounds the body, the time and
# the connections; this suite holds those bounds on the real binary.
#   e2e/http-limits.sh            (BIN=path/to/vejas-runtime to test another build)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
cleanup(){ kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"; }
trap cleanup EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

NP_PORT=4305; PORT=8774; H="http://127.0.0.1:$PORT"
ports_free "$NP_PORT" "$PORT" || exit 1
MAX=65536; TIMEOUT=3

mkdir -p "$R/flows"
printf '# flow: echo\napi "POST /echo"\nrespond 200, {n: n}\n' > "$R/flows/echo.vjs"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $NP_PORT > /dev/null 2>&1 & NP=$!
sleep 0.5
start_runtime(){ # extra env assignments, then the runtime
  env NATS_URL=nats://127.0.0.1:$NP_PORT VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$PORT \
    VEJAS_HTTP_MAX_BODY_BYTES=$MAX VEJAS_HTTP_TIMEOUT_SECS=$TIMEOUT "$@" "$BIN" >> "$S/rt.log" 2>&1 &
  RT=$!
  for _ in $(seq 1 100); do curl -sf -o /dev/null "$H/healthz" && break; sleep 0.1; done
  # the port answers, and it is this runtime that answers it
  kill -0 $RT 2>/dev/null && grep -q "panel + monitoring on http://127.0.0.1:$PORT" "$S/rt.log" \
    || { echo "the runtime did not bind $PORT"; cat "$S/rt.log"; exit 1; }
}
healthz(){ curl -s -m 2 -o /dev/null -w '%{http_code}' "$H/healthz"; }
alive(){ kill -0 $RT 2>/dev/null; }
# raw: send a request head (and a body), print the status line or "closed"
raw(){ python3 - "$PORT" "$1" <<'PY'
import socket, sys
port, what = int(sys.argv[1]), sys.argv[2]
s = socket.create_connection(("127.0.0.1", port), timeout=10)
if what == "terabyte":
    s.sendall(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1099511627776\r\n\r\n")
    try:
        s.sendall(b"x" * 1_000_000)  # a body starts to come, as an attacker would send it
    except OSError:
        pass
try:
    line = s.makefile("rb").readline().decode().strip()
except OSError:
    line = ""
print(line or "closed")
PY
}

start_runtime

echo "── a 1 TB Content-Length: an answer or a closed connection, and the runtime lives"
OUT=$(raw terabyte)
case "$OUT" in
  *413*|closed) ok "answered: $OUT" ;;
  *) ko "got: $OUT" ;;
esac
sleep 0.5
alive && ok "the runtime is still running" || ko "the runtime died: $(tail -3 "$S/rt.log")"
[ "$(healthz)" = "200" ] && ok "/healthz answers after it" || ko "/healthz does not answer after it"

echo "── a declared body over the bound is 413"
head -c $((MAX + 1)) /dev/zero | tr '\0' 'a' > "$S/big"
C=$(curl -s -m 10 -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' \
  -H 'Expect: 100-continue' --data-binary @"$S/big" "$H/api/echo")
[ "$C" = "413" ] && ok "Content-Length $((MAX + 1)) for a bound of $MAX: $C" || ko "Content-Length over the bound: $C"

echo "── a chunked body over the bound is refused"
C=$(curl -s -m 10 -o "$S/chunked.out" -w '%{http_code}' -H 'Content-Type: application/json' \
  -H 'Transfer-Encoding: chunked' --data-binary @"$S/big" "$H/api/echo")
[ "$C" = "413" ] && ok "chunked, $((MAX + 1)) bytes: $C $(cat "$S/chunked.out")" || ko "chunked over the bound: $C"
head -c $((MAX * 8)) /dev/zero | tr '\0' 'a' > "$S/huge"
C=$(curl -s -m 10 -o /dev/null -w '%{http_code}' -H 'Transfer-Encoding: chunked' \
  --data-binary @"$S/huge" "$H/api/echo")
case "$C" in
  413|000) ok "chunked, $((MAX * 8)) bytes: refused ($C)" ;;
  *) ko "chunked far over the bound: $C" ;;
esac

echo "── a normal api flow with a normal body still works"
python3 -c 'import json; print(json.dumps({"n": 7, "pad": "p" * 20000}))' > "$S/normal.json"
OUT=$(curl -s -m 10 -w ' %{http_code}' -H 'Content-Type: application/json' --data-binary @"$S/normal.json" "$H/api/echo")
[[ "$OUT" == *'"n":7'*' 200' ]] && ok "20 KB body: $OUT" || ko "normal body: $OUT"
OUT=$(curl -s -m 10 -w ' %{http_code}' -H 'Content-Type: application/json' -H 'Transfer-Encoding: chunked' \
  --data-binary @"$S/normal.json" "$H/api/echo")
[[ "$OUT" == *'"n":7'*' 200' ]] && ok "the same body chunked: $OUT" || ko "normal chunked body: $OUT"

echo "── a slow sender is cut off after the timeout and blocks nobody"
python3 - "$PORT" > "$S/slow.out" <<'PY' &
import socket, sys, time
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
s.settimeout(30)
s.sendall(b"POST /api/echo HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 2000\r\n\r\n")
t0 = time.time(); how = "still open"
while time.time() - t0 < 25:
    try:
        s.sendall(b" ")
        s.settimeout(1)
        got = s.recv(4096)
        how = got.split(b"\r\n")[0].decode() if got else "closed"
        break
    except socket.timeout:
        continue
    except OSError:
        how = "closed"
        break
print(f"{time.time() - t0:.1f} {how}")
PY
SLOW=$!
sleep 1
T0=$(date +%s.%N)
C=$(healthz)
T=$(python3 -c "print(f'{$(date +%s.%N) - $T0:.2f}')")
[ "$C" = "200" ] && ok "/healthz answers in ${T}s while it sends" || ko "/healthz with a slow sender: $C"
wait $SLOW
read -r SECS HOW < "$S/slow.out"
if python3 -c "import sys; sys.exit(0 if float('$SECS') <= 2 * $TIMEOUT + 2 else 1)"; then
  ok "cut off after ${SECS}s (timeout ${TIMEOUT}s): $HOW"
else
  ko "the slow sender lasted ${SECS}s: $HOW"
fi

echo "── 40 slow connections do not stop /healthz"
python3 - "$PORT" > "$S/loris.out" <<'PY' &
import socket, sys, time
port = int(sys.argv[1])
socks = []
for _ in range(40):
    s = socket.create_connection(("127.0.0.1", port))
    s.sendall(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n")  # a head that never ends
    socks.append(s)
t0 = time.time(); open_ = set(range(40))
while open_ and time.time() - t0 < 20:
    for i in list(open_):
        try:
            socks[i].sendall(b"X-a: b\r\n")
        except OSError:
            open_.discard(i)
    time.sleep(0.5)
print(f"{len(open_)} {time.time() - t0:.1f}")
PY
LORIS=$!
sleep 1
GOOD=0
for _ in 1 2 3 4 5; do [ "$(healthz)" = "200" ] && GOOD=$((GOOD + 1)); sleep 0.2; done
[ $GOOD -eq 5 ] && ok "/healthz answered 5 of 5 under 40 slow connections" || ko "/healthz answered $GOOD of 5"
wait $LORIS
read -r LEFT SECS < "$S/loris.out"
[ "$LEFT" = "0" ] && ok "all 40 cut off by the server (within ${SECS}s)" || ko "$LEFT of 40 still open after ${SECS}s"
alive && ok "the runtime is still running" || ko "the runtime died"

echo "── an endless chunk-size line is cut at its bound, memory flat"
rss(){ awk '/^VmRSS:/{print $2}' "/proc/$RT/status"; }
BEFORE=$(rss)
OUT=$(python3 - "$PORT" <<'PY'
import socket, sys, time
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
s.sendall(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n")
t0, sent, how = time.time(), 0, "still open after 10s"
s.settimeout(0.2)
while time.time() - t0 < 10:
    try:
        sent += s.send(b"1" * 4096)
    except socket.timeout:
        pass
    except OSError:
        how = "cut"; break
    try:
        if s.recv(65536) == b"":
            how = "cut"; break
    except socket.timeout:
        pass
    except OSError:
        how = "cut"; break
print(f"{how} {time.time() - t0:.1f} {sent}")
PY
)
read -r HOW SECS SENT <<< "$OUT"
GROWTH=$(( ($(rss) - BEFORE) / 1024 ))
[ "$HOW" = "cut" ] && ok "cut after ${SECS}s, $SENT bytes sent" || ko "endless size line: $OUT"
[ "$GROWTH" -lt 16 ] && ok "memory grew ${GROWTH} MB" || ko "memory grew ${GROWTH} MB"

echo "── framing is strict: an idle head is 408, an unknown coding 501, a bare LF 400"
strict(){ python3 - "$PORT" "$1" <<'PY'
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
s.settimeout(10)
s.sendall(sys.argv[2].encode().decode("unicode_escape").encode())
try:
    print(s.makefile("rb").readline().split(b" ")[1].decode())
except Exception:
    print("none")
PY
}
C=$(strict 'GET /healthz HTTP/1.1\r\n'); [ "$C" = "408" ] && ok "idle head: $C" || ko "idle head: $C"
C=$(strict 'POST /api/echo HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: gzip\r\n\r\n'); [ "$C" = "501" ] && ok "Transfer-Encoding gzip: $C" || ko "Transfer-Encoding gzip: $C"
C=$(strict 'POST /api/echo HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nContent-Length: 3\r\n\r\n'); [ "$C" = "400" ] && ok "chunked with a Content-Length: $C" || ko "chunked with a Content-Length: $C"
C=$(strict 'GET /healthz HTTP/1.1\nHost: x\n\n'); [ "$C" = "400" ] && ok "bare LF: $C" || ko "bare LF: $C"

kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""

# Eight connection slots: an HTTP/2.0 line on each must give its slot back.
# They come from one address, which may hold them all here.
start_runtime VEJAS_HTTP_MAX_CONNECTIONS=8 VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS=8

echo "── HTTP/2.0 request lines on every connection slot: each 505, the slots come back"
OUT=$(python3 - "$PORT" <<'PY'
import socket, sys
held, codes = [], []
for _ in range(8):
    s = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
    s.settimeout(5)
    s.sendall(b"GET /healthz HTTP/2.0\r\nHost: localhost\r\n\r\n")
    held.append(s)  # the client keeps each open
for s in held:
    try:
        codes.append(s.makefile("rb").readline().split(b" ")[1].decode())
    except Exception:
        codes.append("none")
print(" ".join(sorted(set(codes))))
PY
)
[ "$OUT" = "505" ] && ok "8 of 8 answered 505" || ko "HTTP/2.0 request lines: $OUT"
[ "$(healthz)" = "200" ] && ok "/healthz answers after them" || ko "/healthz after HTTP/2.0 lines: the slots leaked"

kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""

# Four handler slots from here: what one client holds shows.
# every client below comes from one address: no share of its own, so that
# the bound these sections hold is the server's
start_runtime VEJAS_HTTP_MAX_INFLIGHT=4 VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS=0

echo "── a chunk extension sent a byte at a time is cut at the timeout"
OUT=$(python3 - "$PORT" <<'PY'
import socket, sys, threading, time
port = int(sys.argv[1]); res = []
def one():
    s = socket.create_connection(("127.0.0.1", port))
    t0 = time.time()
    s.sendall(b"POST /api/echo HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n1;")
    s.settimeout(1)
    while time.time() - t0 < 20:
        try:
            s.sendall(b"a")
            if s.recv(4096) == b"":
                break
            break  # an answer: the server gave up on the body
        except socket.timeout:
            continue
        except OSError:
            break
    res.append(time.time() - t0)
ts = [threading.Thread(target=one) for _ in range(4)]
[t.start() for t in ts]; [t.join() for t in ts]
print(f"{max(res):.1f}")
PY
)
python3 -c "import sys; sys.exit(0 if float('$OUT') <= $TIMEOUT + 1.5 else 1)" \
  && ok "4 connections, all cut within ${OUT}s (timeout ${TIMEOUT}s)" || ko "slow extensions lasted ${OUT}s"
[ "$(healthz)" = "200" ] && ok "/healthz answers once they are cut" || ko "/healthz after slow extensions"

echo "── clients that pipeline and never read do not stall the server"
# How long the server gives one response (MIN_WRITE_RATE in its stream): the
# timeout, plus a second per 16 KiB that has left its socket, which is what
# the client took in. These clients take in 4 KiB or so and never read, so the
# server closes each at the timeout, whatever it asked for: two ask for the
# panel, one for a file of 4 MB, more than a kernel's send buffer holds. The
# bound is the timeout, plus a second for the close.
mkdir -p "$R/flows/fixtures"
python3 -c 'import json, sys; json.dump({"rows": ["x" * 1000] * 4000}, open(sys.argv[1], "w"))' "$R/flows/fixtures/big.json"
BIG=$(curl -s "$H/file?path=flows/fixtures/big.json" | wc -c)
BOUND=$((TIMEOUT + 2))
rm -f "$S/sent"
python3 - "$PORT" "$((BOUND + 5))" "$S/sent" <<'PY' &
import socket, sys, time
port = int(sys.argv[1]); socks = []
for path in ["/", "/", "/file?path=flows/fixtures/big.json"]:
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    s.connect(("127.0.0.1", port))
    s.sendall(f"GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode() * 30)  # 30 times, never read
    socks.append(s)
with open(sys.argv[3], "w") as sent:  # their ports, once all is sent
    sent.write(" ".join(str(s.getsockname()[1]) for s in socks))
time.sleep(int(sys.argv[2]))  # open past the server's bound: the server closes them
PY
PIPE=$!
for _ in $(seq 1 50); do [ -s "$S/sent" ] && break; sleep 0.1; done
[ -s "$S/sent" ] || { ko "the pipelining clients did not connect"; exit 1; }
read -r P1 P2 P3 < "$S/sent"
T0=$(date +%s.%N)
# The server's side of these three connections, watched from now on, while
# /healthz is asked below.
( while :; do
    LEFT=$(ss -Htn state established "( sport = :$PORT and ( dport = :$P1 or dport = :$P2 or dport = :$P3 ) )" | wc -l)
    AT=$(python3 -c "print(round($(date +%s.%N) - $T0, 1))")
    [ "$LEFT" = "0" ] && break
    python3 -c "import sys; sys.exit(0 if $AT < $BOUND else 1)" || break
    sleep 0.2
  done
  echo "$LEFT $AT" > "$S/closed" ) &
WATCH=$!
sleep 1
SLOWEST=0; CODES=""
for _ in 1 2 3 4 5 6; do
  OUT=$(curl -s -m 5 -o /dev/null -w '%{http_code} %{time_total}' "$H/healthz")
  CODES="$CODES ${OUT%% *}"
  SLOWEST=$(python3 -c "print(max($SLOWEST, ${OUT##* }))")
  sleep 0.5
done
# each holds one request at most: three of the four slots, the fourth is free
python3 -c "import sys; sys.exit(0 if $SLOWEST < 1 else 1)" && [ "${CODES# }" = "200 200 200 200 200 200" ] \
  && ok "/healthz answered 200 every time under 3 such clients, the slowest in ${SLOWEST}s" \
  || ko "/healthz under pipelining clients: ${CODES# }, slowest ${SLOWEST}s"
wait $WATCH
read -r LEFT AT < "$S/closed"
[ "$LEFT" = "0" ] && ok "the server closed all 3 pipelining connections in ${AT}s, one of them asking for $BIG bytes (the timeout: ${TIMEOUT}s)" \
  || ko "$LEFT server sockets still established after ${AT}s, one of them asking for $BIG bytes (the bound: ${BOUND}s)"
wait $PIPE
rm -f "$R/flows/fixtures/big.json"
[ "$(healthz)" = "200" ] && ok "/healthz is 200 again" || ko "/healthz after pipelining"

# A fresh runtime: the slots above may still be closing their connections.
kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""
start_runtime VEJAS_HTTP_MAX_INFLIGHT=4 VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS=0

echo "── the in-flight 503 does not wait on a body"
# Four slow bodies hold the four slots; the next requests are shed by the
# dispatch loop, which must not read what their bodies would be.
python3 - "$PORT" <<'PY' &
import socket, sys, time
held = []
for _ in range(4):
    s = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
    s.sendall(b"POST /api/echo HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 2000\r\n\r\n")
    held.append(s)
time.sleep(6)
PY
HOLD=$!
sleep 0.5
OUT=$(python3 - "$PORT" <<'PY'
import socket, sys, time
codes, held = [], []
t0 = time.time()
for _ in range(3):
    s = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
    held.append(s)  # each stays open: a body that may still come
    s.settimeout(5)
    # a body is declared and never sent
    s.sendall(b"POST /api/echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 50000\r\n\r\n")
    try:
        codes.append(s.makefile("rb").readline().split(b" ")[1].decode())
    except Exception:
        codes.append("none")
print(" ".join(codes), f"{time.time() - t0:.1f}")
PY
)
read -r C1 C2 C3 SECS <<< "$OUT"
if [ "$C1 $C2 $C3" = "503 503 503" ] && python3 -c "import sys; sys.exit(0 if float('$SECS') < 2 else 1)"; then
  ok "three 503s in ${SECS}s, none waited on its body"
else
  ko "shed requests: $OUT"
fi
wait $HOLD 2>/dev/null

kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""
start_runtime VEJAS_HTTP_MAX_INFLIGHT=4 VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS=0

echo "── a request answered before its body came holds no request slot"
# Four requests declare a body they never send, and their connections stay
# open: each is answered, and what is left of its body is read on its
# connection's thread, so the four request slots are free at once.
OUT=$(python3 - "$PORT" <<'PY2'
import socket, sys, time
port = int(sys.argv[1]); held, codes = [], []
for _ in range(4):
    s = socket.create_connection(("127.0.0.1", port))
    s.settimeout(5)
    s.sendall(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4096\r\n\r\n")
    held.append(s)
for s in held:
    try:
        codes.append(s.makefile("rb").readline().split(b" ")[1].decode())
    except Exception:
        codes.append("none")
after = []
for _ in range(3):  # another client, while the four stay open
    c = socket.create_connection(("127.0.0.1", port))
    c.settimeout(5)
    c.sendall(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    try:
        after.append(c.makefile("rb").readline().split(b" ")[1].decode())
    except Exception:
        after.append("none")
    c.close()
    time.sleep(0.2)
print(" ".join(codes), "|", " ".join(after))
PY2
)
[ "$OUT" = "200 200 200 200 | 200 200 200" ] && ok "the four answered, then another client: $OUT" || ko "four bodies never sent: $OUT"

kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""
# a long timeout, so that what ends a connection below is the head's or the
# idle connection's own bound
start_runtime VEJAS_HTTP_TIMEOUT_SECS=30 VEJAS_HTTP_HEAD_TIMEOUT_SECS=2 VEJAS_HTTP_IDLE_TIMEOUT_SECS=2

echo "── a connection waits a bounded time for a request, and a head has its own bound"
# how: what a connection gets, and when, in seconds from its last write
how(){ python3 - "$PORT" "$1" <<'PY2'
import socket, sys, time
port, what = int(sys.argv[1]), sys.argv[2]
s = socket.create_connection(("127.0.0.1", port))
s.settimeout(10)
if what == "kept":
    s.sendall(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n")
    first = s.recv(4096)  # the answer, the connection kept alive
    assert first.startswith(b"HTTP/1.1 200"), first
t0 = time.time(); got = b""
if what == "slow":
    # a header line every half second, the head never ends
    s.sendall(b"GET /healthz HTTP/1.1\r\n")
    s.settimeout(0.5)
    while time.time() - t0 < 10:
        try:
            got = s.recv(4096)
            break
        except socket.timeout:
            try:
                s.sendall(b"X-a: b\r\n")
            except OSError:
                break
        except OSError:
            break
    else:
        print("open", f"{time.time() - t0:.1f}"); sys.exit()
else:
    try:
        got = s.recv(4096)
    except socket.timeout:
        print("open", f"{time.time() - t0:.1f}"); sys.exit()
    except OSError:
        pass
line = got.split(b"\r\n")[0].decode() if got else "closed"
print(line.split(" ")[1] if line.startswith("HTTP/") else line, f"{time.time() - t0:.1f}")
PY2
}
within(){ python3 -c "import sys; sys.exit(0 if $1 <= float('$2') <= $3 else 1)"; }
read -r GOT SECS <<< "$(how idle)"
[ "$GOT" = closed ] && within 1.5 "$SECS" 4 && ok "one that sends nothing: closed with no answer after ${SECS}s" || ko "one that sends nothing: $GOT after ${SECS}s"
read -r GOT SECS <<< "$(how kept)"
[ "$GOT" = closed ] && within 1.5 "$SECS" 4 && ok "one kept alive after an answer: closed after ${SECS}s idle" || ko "one kept alive: $GOT after ${SECS}s"
read -r GOT SECS <<< "$(how slow)"
[ "$GOT" = 408 ] && within 1.5 "$SECS" 4 && ok "a head that never ends: $GOT after ${SECS}s" || ko "a head that never ends: $GOT after ${SECS}s"

kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""
# eight connections: one address holds half of them, four
start_runtime VEJAS_HTTP_TIMEOUT_SECS=30 VEJAS_HTTP_MAX_CONNECTIONS=8

echo "── one client address holds its share of the connections, no more"
OUT=$(python3 - "$PORT" <<'PY2'
import socket, sys, time
port = int(sys.argv[1])
def ask(source="127.0.0.1"):
    s = socket.create_connection(("127.0.0.1", port), timeout=5, source_address=(source, 0))
    s.sendall(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n")
    try:
        got = s.recv(4096)
    except OSError:
        got = b""
    return s, (got.split(b" ")[1].decode() if got.startswith(b"HTTP/") else "closed")
held = [ask() for _ in range(4)]  # four kept alive
fifth = ask()
other = ask("127.0.0.2")
held[0][0].close()
time.sleep(0.3)
again = ask()
print(" ".join(c for _, c in held), "|", fifth[1], other[1], again[1])
PY2
)
[ "$OUT" = "200 200 200 200 | closed 200 200" ] \
  && ok "4 served, a 5th closed, another address served, one freed is taken again: $OUT" || ko "per address: $OUT"
matches -F "a connection was closed as it was accepted: the client's address holds as many connections as one address may" < "$S/rt.log" \
  && ok "said in the log" || ko "not said: $(grep -F 'http server' "$S/rt.log" | head -3)"

kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""
# eight request slots, two of them for one address; a body pauses 2 s at most
start_runtime VEJAS_HTTP_TIMEOUT_SECS=30 VEJAS_HTTP_MAX_INFLIGHT=8 VEJAS_HTTP_BODY_PAUSE_SECS=2

echo "── one client address holds its share of the request slots, and a body that pauses is 408"
OUT=$(python3 - "$PORT" <<'PY2'
import socket, sys, time
port = int(sys.argv[1])
def status(s):
    try:
        got = s.recv(4096)
    except OSError:
        return "none"
    return got.split(b" ")[1].decode() if got.startswith(b"HTTP/") else "closed"
def healthz(source):
    s = socket.create_connection(("127.0.0.1", port), timeout=10, source_address=(source, 0))
    s.sendall(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    code = status(s)
    s.close()
    return code
# two requests to an api flow, from 127.0.0.1, whose bodies stop after a few
# bytes: the flow waits on them, and they hold that address's two slots
held = []
for _ in range(2):
    s = socket.create_connection(("127.0.0.1", port), timeout=10, source_address=("127.0.0.1", 0))
    s.sendall(b"POST /api/echo HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
              b"Content-Length: 4000\r\n\r\n{\"n\": 1, ")
    held.append(s)
t0 = time.time()
time.sleep(0.5)
third, other = healthz("127.0.0.1"), healthz("127.0.0.2")
paused = [status(s) for s in held]
secs = time.time() - t0
time.sleep(0.3)
print(third, other, "|", " ".join(paused), f"{secs:.1f}", "|", healthz("127.0.0.1"))
PY2
)
read -r THIRD OTHER _ P1 P2 SECS _ AFTER <<< "$OUT"
[ "$THIRD $OTHER" = "429 200" ] && ok "a third request from that address: $THIRD, one from another address: $OTHER" \
  || ko "the share of request slots: $OUT"
[ "$P1 $P2" = "408 408" ] && within 1.5 "$SECS" 4 && ok "the two bodies that paused: $P1 $P2 after ${SECS}s" \
  || ko "the bodies that paused: $OUT"
[ "$AFTER" = 200 ] && ok "then that address is served again: $AFTER" || ko "after them: $OUT"

[ $fail -eq 0 ] && echo "HTTP LIMITS HOLD" || echo "HTTP LIMITS REGRESSION — do not ship"
exit $fail
