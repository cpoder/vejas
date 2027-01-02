#!/bin/bash
# A connector reads the settings of its driver's table and no other: a mistyped
# name, a value of another kind or out of its bounds, and the unit does not
# start and says why. The file corrected starts. An edit of a literal is
# checked before the file is written.
#   e2e/settings.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${VEJAS_BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""; HOLDER=""
cleanup(){
  kill $RT $NP $HOLDER 2>/dev/null; wait $RT $NP $HOLDER 2>/dev/null
  rm -rf "$S" "$R"
}
trap cleanup EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

NP_PORT=4361; API=127.0.0.1:8761; H="http://$API"
ports_free "$NP_PORT" 8761 || exit 1

mkdir -p "$R/connectors" "$R/flows"
manifest(){ # name, driver, the other lines
  printf '# connector: %s\ndriver "%s"\n%s\n' "$1" "$2" "$3" > "$R/connectors/$1.vjs"
}
manifest mistyped http-poll 'URL = "http://127.0.0.1:1/x"
SUBJECT = "a.in"
INTERVAL_SEC = 5'
manifest kind mqtt-in 'BROKER = "127.0.0.1:1"
TOPIC = "t"
SUBJECT = "a.mq"
TLS = "yes"'
manifest bounds timer 'SUBJECT = "a.tick"
INTERVAL_SECS = -1'
manifest header http-out 'SUBJECT = "a.out"
URL = "http://127.0.0.1:1/x"
HEADERS = {"X-N": ["a"]}'
manifest missing timer 'INTERVAL_SECS = 5'
manifest nozone timer 'SUBJECT = "a.cron"
CRON = "0 6 * * *"'
manifest good timer 'SUBJECT = "a.good"
INTERVAL_SECS = "3600"
PREFIX = "a"
PAYLOAD = {from: PREFIX}'

printf 'source "vx.echo.in"\nemit "vx.echo.out", {ran: true}\n' > "$R/flows/echo.vjs"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $NP_PORT > /dev/null 2>&1 & NP=$!
sleep 0.5
# another process holds the address as the runtime starts
python3 -c 'import socket, time
s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("127.0.0.1", 8761)); s.listen(); print("held", flush=True); time.sleep(60)' > "$S/held" & HOLDER=$!
for _ in $(seq 1 100); do [ -s "$S/held" ] && break; sleep 0.1; done
NATS_URL=nats://127.0.0.1:$NP_PORT VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=$API "$BIN" > "$S/rt.log" 2>&1 & RT=$!

echo "── an address that is taken is taken when it is free"
ran=no
for _ in $(seq 1 100); do
  nats -s "nats://127.0.0.1:$NP_PORT" pub vx.echo.in '{}' > /dev/null 2>&1
  nats -s "nats://127.0.0.1:$NP_PORT" stream get VEJAS --last-for vx.echo.out > /dev/null 2>&1 && { ran=yes; break; }
  sleep 0.1
done
[ $ran = yes ] && ok "the flows run meanwhile" || ko "no flow ran while the address was held"
sleep 2.5
N=$(grep -c 'cannot listen on 127.0.0.1:8761: .*tried again every second' "$S/rt.log")
[ "$N" = 1 ] && ok "the log says it once" || ko "the log says it $N times"
kill $HOLDER; wait $HOLDER 2>/dev/null; HOLDER=""
served=no
for _ in $(seq 1 30); do curl -sf -m 1 -o /dev/null "$H/healthz" && { served=yes; break; }; sleep 0.1; done
[ $served = yes ] && ok "/healthz answers within 3 s" || ko "/healthz does not answer 3 s after the address was freed"

unit(){ # name: its status and last_error, as /topology says them
  curl -s -m 5 "$H/topology" | python3 -c '
import json, sys
def units(v):
    if isinstance(v, dict):
        if v.get("name") == sys.argv[1] and "status" in v: yield v
        for x in v.values(): yield from units(x)
    elif isinstance(v, list):
        for x in v: yield from units(x)
for u in units(json.load(sys.stdin)):
    print(u["status"], "|", u.get("last_error"))
    break
' "connector:$1"
}
says(){ # name, what its line begins with
  local got=""
  for _ in $(seq 1 100); do
    got=$(unit "$1")
    [[ "$got" == "$2"* ]] && { ok "$1: $got"; return; }
    sleep 0.1
  done
  ko "$1 reads '$got', not '$2'"
}

echo "── six manifests are refused, each with its reason, and one starts"
says mistyped "failed | INTERVAL_SEC is no setting of http-poll; did you mean INTERVAL_SECS?"
says kind "failed | TLS is true or false, not a text"
says bounds "failed | INTERVAL_SECS is a whole number, 1 to 31536000, not -1"
says nozone 'failed | CRON is written without TIMEZONE, and there is no default zone: write one, as `TIMEZONE = "Europe/Paris"`'
says header 'failed | HEADERS is a map of texts, numbers and booleans, not a map whose "X-N" is a list'
says missing "failed | SUBJECT is needed: where it emits"
says good "running"
sleep 4
N=$(grep -c 'connector:mistyped: INTERVAL_SEC is no setting' "$S/rt.log")
[ "$N" = 1 ] && ok "the log says a reason once" || ko "the log says it $N times"

echo "── the file corrected starts, once a reload took it"
manifest mistyped http-poll 'URL = "http://127.0.0.1:1/x"
SUBJECT = "a.in"
INTERVAL_SECS = 3600'
curl -s -m 5 -o /dev/null -X POST "$H/reload"
says mistyped "running"

echo "── an edit of a literal is checked before the file is written"
FILE="$R/connectors/good.vjs"
BEFORE=$(cat "$FILE")
CODE=$(curl -s -m 5 -o "$S/answer" -w '%{http_code}' -H 'Content-Type: application/json' \
  -d '{"file":"connectors/good.vjs","name":"INTERVAL_SECS","value":-1}' "$H/surface/set")
[ "$CODE" = 422 ] && ok "-1 is answered 422" || ko "-1 was answered $CODE"
matches -F 'INTERVAL_SECS is a whole number, 1 to 31536000, not -1' < "$S/answer" \
  && ok "the answer is the reason" || ko "the answer is: $(cat "$S/answer")"
[ "$(cat "$FILE")" = "$BEFORE" ] && ok "the file is as it was" || ko "the file was written"

echo "── a service that keeps answers says that it only reads"
mkdir -p "$R/services"
printf 'driver "http-rpc"\nURL = "http://127.0.0.1:1/x"\nMETHOD = "GET"\nCACHE_SECS = 600\n' > "$R/services/rate.vjs"
SAID=$("$BIN" check "$R" 2>&1)
matches -F 'CACHE_SECS needs READS = true: an answer that is kept is a call that is not made' <<< "$SAID" \
  && ok "CACHE_SECS without READS = true is refused" || ko "CACHE_SECS without READS = true is not refused"

[ $fail -eq 0 ] && echo "SETTINGS HOLD" || echo "SETTINGS REGRESSION — do not ship"
exit $fail
