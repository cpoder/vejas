#!/bin/bash
# The runtime serves TLS itself (ADR-0050): with a certificate and its key the
# panel, the API and /mcp answer a client that trusts the authority, a request
# in clear is answered 400, a renewed pair is served with no restart, and with
# the clients' authorities a client presents a certificate, one that is taken
# out of them is refused, and a certificate that has ended is said.
#   e2e/tls.sh            (VEJAS_BIN=path/to/vejas-runtime to test another build)
# NP_PORT and PORT are asked of the system unless they are set. The test
# certificates are those of core/src/tests/tls. The last check waits for the
# look of each minute.
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${VEJAS_BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
C="$PWD/core/src/tests/tls"
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
cleanup(){ kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"; }
trap cleanup EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }
NP_PORT=${NP_PORT:-$(free_port)}; PORT=${PORT:-$(free_port)}; H="https://127.0.0.1:$PORT"
ports_free "$NP_PORT" "$PORT" || exit 1

mkdir -p "$R/flows"
printf '# flow: echo\napi "POST /echo"\nrespond 200, {n: n, text: text}\n' > "$R/flows/echo.vjs"
cp "$C/server.pem" "$S/cert.pem"; cp "$C/server-key.pem" "$S/key.pem"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p "$NP_PORT" > /dev/null 2>&1 & NP=$!
sleep 0.5
# every request trusts the test authority and nothing else
c(){ curl -sS -m 20 --cacert "$C/ca.pem" "$@"; }
status(){ c -o /dev/null -w '%{http_code}' "$@" 2>/dev/null; }
AUTH='Authorization: Bearer tls-e2e-token'
start_runtime(){ # extra env assignments, then the runtime; the curl options of its clients are in AS
  env NATS_URL="nats://127.0.0.1:$NP_PORT" VEJAS_ROOT="$R" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" \
    VEJAS_TLS_CERT_FILE="$S/cert.pem" VEJAS_TLS_KEY_FILE="$S/key.pem" VEJAS_TOKEN=tls-e2e-token \
    VEJAS_HTTP_MAX_BODY_BYTES=8000000 "$@" "$BIN" > "$S/rt.log" 2>&1 &
  RT=$!
  for _ in $(seq 1 100); do [ "$(status "${AS[@]}" "$H/healthz")" = 200 ] && break; sleep 0.1; done
  # the port answers, and it is this runtime that answers it
  kill -0 $RT 2>/dev/null && grep -q "panel + monitoring on https://127.0.0.1:$PORT" "$S/rt.log" \
    || { echo "the runtime did not bind $PORT"; cat "$S/rt.log"; exit 1; }
}
AS=()
start_runtime

echo "── a client that trusts the authority is served"
[ "$(status "$H/healthz")" = 200 ] && ok "/healthz" || ko "/healthz: $(status "$H/healthz")"
OUT=$(c -H 'Content-Type: application/json' -H "$AUTH" -d '{"n": 7, "text": "x"}' "$H/api/echo")
printf '%s' "$OUT" | matches -F '"n":7' && ok "an api flow" || ko "api flow: $OUT"
OUT=$(c -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' "$H/mcp")
printf '%s' "$OUT" | matches -F vejas_reload && ok "/mcp" || ko "/mcp: ${OUT:0:200}"
python3 -c 'import json; print(json.dumps({"n": 5, "text": "p" * 5000000}))' > "$S/big.json"
OUT=$(c -o "$S/big.out" -w '%{http_code} %{size_download}' -H 'Content-Type: application/json' \
  -H "$AUTH" --data-binary @"$S/big.json" "$H/api/echo")
read -r CODE SIZE <<< "$OUT"
[ "$CODE" = 200 ] && [ "$SIZE" -gt 5000000 ] && ok "a body of 5 MB and an answer of $SIZE bytes" || ko "5 MB: $OUT"
OUT=$(c -o /dev/null -w '%{http_code} %{num_connects}\n' "$H/healthz" -o /dev/null "$H/healthz")
[ "$OUT" = $'200 1\n200 0' ] && ok "two requests on one connection" || ko "two requests: $OUT"
# what a new connection waits for its first answer once its handshake is made:
# 35 ms is a client's delayed acknowledgement, which nothing is to wait for
for _ in $(seq 1 40); do
  c -o /dev/null -w '%{time_appconnect} %{time_starttransfer}\n' "$H/healthz"
done > "$S/first"
LATE=$(awk '$2 - $1 > 0.035 {n++} END {print n + 0}' "$S/first")
[ "$(wc -l < "$S/first")" = 40 ] && [ "$LATE" -le 5 ] && ok "the first answer of a connection comes at once ($LATE of 40 late)" \
  || ko "$LATE first answers of 40 came more than 35 ms after the handshake"
W=$(status -X POST -H "Origin: $H" -H "$AUTH" "$H/reload")
[ "$W" = 200 ] && ok "a write of the panel's own page" || ko "a write with Origin $H: $W"

echo "── a request in clear is told to use https"
OUT=$(curl -s -m 10 -w ' %{http_code}' "http://127.0.0.1:$PORT/healthz")
[[ "$OUT" == *'speaks TLS'*' 400' ]] && ok "400: ${OUT% 400}" || ko "in clear: $OUT"

echo "── a renewed pair is served with no restart"
# the certificate a new connection is shown
shown(){ openssl s_client -connect "127.0.0.1:$PORT" </dev/null 2>/dev/null | openssl x509 -noout -fingerprint -sha256; }
of(){ openssl x509 -noout -fingerprint -sha256 -in "$C/$1.pem"; }
reload(){ status -X POST -H "$AUTH" "${AS[@]}" "$H/reload"; }
said(){ grep -c -e "$1" "$S/rt.log"; }
[ "$(shown)" = "$(of server)" ] && ok "the first pair" || ko "the first pair is not served"
cp "$C/other.pem" "$S/cert.pem"
[ "$(reload) $(reload) $(reload)" = "200 200 200" ] && [ "$(shown)" = "$(of server)" ] \
  && ok "with one file of the two, the former certificate stays" || ko "half a pair"
[ "$(said 'What was read before stays in use')" = 1 ] && ok "and why is said once" \
  || ko "said $(said 'What was read before stays in use') times: $(tail -3 "$S/rt.log")"
cp "$C/other-key.pem" "$S/key.pem"
[ "$(reload)" = 200 ] && [ "$(shown)" = "$(of other)" ] && ok "both files: the new certificate at POST /reload" \
  || ko "the new pair is not served: $(tail -3 "$S/rt.log")"
[ "$(said 'a new certificate is served')" = 1 ] && ok "said once" || ko "said $(said 'a new certificate is served') times"
# a third pair, so that only a look that took it can show it
cp "$C/rsa.pem" "$S/cert.pem"; cp "$C/rsa-key.pem" "$S/key.pem"
for _ in $(seq 1 150); do [ "$(shown)" = "$(of rsa)" ] && break; sleep 0.5; done
[ "$(shown)" = "$(of rsa)" ] && ok "with no reload, within the minute" || ko "the minute's look took nothing"

echo "── a certificate that has ended is said, in the log and in /metrics"
kill $RT; wait $RT 2>/dev/null
cp "$C/ended.pem" "$S/cert.pem"; cp "$C/ended-key.pem" "$S/key.pem"
# no client trusts it: these two ask without looking
AS=(-k)
start_runtime
[ "$(said 'the certificate served ended on 2020-01-08 00:00 UTC: clients refuse it')" = 1 ] \
  && ok "the log" || ko "the log: $(grep -e certificate "$S/rt.log")"
OUT=$(c -k "$H/metrics")
printf '%s' "$OUT" | matches -Fx 'vejas_tls_certificate_end_timestamp_seconds 1578441600' \
  && ok "the metric" || ko "the metric: $(printf '%s' "$OUT" | grep -e tls_)"

echo "── with the clients' authorities, a client presents a certificate"
kill $RT; wait $RT 2>/dev/null
cp "$C/server.pem" "$S/cert.pem"; cp "$C/server-key.pem" "$S/key.pem"
cat "$C/client-ca.pem" "$C/stranger-ca.pem" > "$S/clients.pem"
AS=(--cert "$C/client.pem" --key "$C/client-key.pem")
start_runtime VEJAS_TLS_CLIENT_CA_FILE="$S/clients.pem"
[ "$(status "${AS[@]}" "$H/healthz")" = 200 ] && ok "a client of the authority is served" || ko "the client is refused"
[ "$(status "$H/healthz")" = 000 ] && ok "a client with no certificate is not" || ko "no certificate: $(status "$H/healthz")"
OTHER=(--cert "$C/stranger.pem" --key "$C/stranger-key.pem")
[ "$(status "${OTHER[@]}" "$H/healthz")" = 200 ] && ok "one of the second authority too" || ko "the second authority is refused"
sleep 0.5
[ "$(said 'clients refused for their certificate')" = 1 ] && grep -q 'peer sent no certificates' "$S/rt.log" \
  && ok "the log says it, once in the minute" || ko "the log: $(grep -e refused "$S/rt.log")"

echo "── a client taken out of the authorities is refused"
cp "$C/stranger-ca.pem" "$S/clients.pem"
AS=("${OTHER[@]}")
[ "$(reload)" = 200 ] && [ "$(said 'those of open connections too')" = 1 ] \
  && ok "the new authorities are taken" || ko "the authorities: $(tail -3 "$S/rt.log")"
[ "$(status --cert "$C/client.pem" --key "$C/client-key.pem" "$H/healthz")" = 000 ] \
  && ok "the removed client is refused" || ko "the removed client is served"
[ "$(status "${OTHER[@]}" "$H/healthz")" = 200 ] && ok "the kept one is served" || ko "the kept client is refused"

exit $fail
