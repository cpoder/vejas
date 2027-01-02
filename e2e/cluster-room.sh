#!/bin/bash
# The room of a cluster (ADR-0046): each server keeps at most what `cluster
# init --store` wrote, and the stream of the messages less than that. Messages
# of 100 kB fill the stream until it refuses: the runtime says that it is full,
# a webhook gets 503 even when it would fit, the other streams go on, `status`
# ends with 0, and once the limits are raised as the guide says, every message
# that was taken has come out, each once. Then a server is given less than it
# holds: `status` names it and what to do, and what it lacked comes once that is
# done.
#
# The machines are 127.0.0.2 to 127.0.0.4, with the same ports and no container.
# It writes some 5 GB, with the smallest store that `init` takes, and needs the
# nats-server of CI: 2.10.24 does not take a higher limit while it runs.
#   e2e/cluster-room.sh      (needs nats-server and the nats CLI; BIN=path/to/vejas-runtime)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN=$(realpath "${BIN:-core/target/release/vejas-runtime}")
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
BUS=${BUS:-32430}; ROUTES=${ROUTES:-32431}; HTTP=${HTTP:-32432}; IN=${IN:-32433}
ports_free $BUS $ROUTES $HTTP $IN || exit 1
# a command that would read the environment finds nothing there
export NATS_URL=nats://127.0.0.1:1 VEJAS_HTTP_ADDR=127.0.0.1:1 VEJAS_ROOT=/nonexistent
S=$(mktemp -d)
declare -A P=()
trap 'kill -9 ${P[*]} 2>/dev/null; wait 2>/dev/null; rm -rf "$S"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
until_ok(){ # seconds command...
  local end=$((SECONDS + $1)); shift
  until "$@"; do [ $SECONDS -lt $end ] || return 1; sleep 0.5; done
}
said(){ matches -F -- "$2" < "$1"; }

cluster(){ local dir="$S/$1"; shift; (cd "$dir" && timeout -k 5 150 "$BIN" cluster "$@" < /dev/null); }
server(){ (cd "$S/$1/machine" && exec nats-server -c nats.conf) >> "$S/$1.server.log" 2>&1 < /dev/null & P[$1.server]=$!; }
runtime(){
  (cd "$S/$1" && set -a && . ./vejas.env && . ./machine/machine.env && set +a && exec "$BIN") >> "$S/$1.runtime.log" 2>&1 < /dev/null &
  P[$1.runtime]=$!
}
ends(){ kill "${P[$1]}" 2>/dev/null; wait "${P[$1]}" 2>/dev/null; unset "P[$1]"; }

bus(){ NATS_USER=vejas NATS_PASSWORD=$PASSWORD nats -s "nats://127.0.0.2:$BUS" --timeout 5s "$@" 2>/dev/null; }
# of NAME FIELD...: what STREAM.INFO says of the stream NAME
of(){ bus req "\$JS.API.STREAM.INFO.$1" '' --raw | python3 -I -c 'import json, sys
said = json.load(sys.stdin)
for name in sys.argv[1:]: said = said[name]
print(said)' "${@:2}"; }
api(){ curl -s -m 10 -H "Authorization: Bearer $TOKEN" "$@"; }
code(){ api -o "$S/answer" -w '%{http_code}' "$@"; }
ready(){ [ "$(curl -s -m 2 -o /dev/null -w '%{http_code}' "http://$1:$HTTP/readyz")" = 200 ]; }
status(){ cluster m1 status > "$S/status" 2>&1; }
well(){ status && said "$S/status" "3 machines, all up."; }
all_well(){ until_ok 90 well && ok "$1: $(head -1 "$S/status")" || ko "$1: $(cat "$S/status")"; }
# sends N: a webhook with the id N; its status is printed
sends(){ curl -s -m 10 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:$IN/ingest/in.a" -d "{\"id\": $1}"; }
taken(){ [ "$(sends "$1")" = 202 ]; }
taken_ids(){ printf '%s\n' "${TAKEN[@]}" | sort -n | xargs; }
out(){ [ "$(tr -dc '0-9\n' < "$S/sink" 2>/dev/null | sort -n | xargs)" = "$(taken_ids)" ]; }
came_out(){ [ ${#TAKEN[@]} -gt 0 ] && until_ok 60 out && ok "$1: each of the ${#TAKEN[@]} webhooks taken came out, once" || ko "$1: taken $(taken_ids), out $(xargs < "$S/sink")"; }

echo "── a cluster of three machines with the smallest store"
mkdir "$S/m1"
cluster m1 init 127.0.0.2 --store 2GB --bus-port $BUS --route-port $ROUTES --http-port $HTTP > "$S/init" 2>&1 \
  && said "$S/init" "keeps 2 GB at most" && ok "$(grep -F 'at most (--store)' "$S/init")" || { ko "init: $(cat "$S/init")"; exit 1; }
value(){ python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["passwords"][sys.argv[2]])' "$S/m1/cluster.json" "$1"; }
PASSWORD=$(value vejas)
TOKEN=$(sed -n 's/^VEJAS_TOKEN=//p' "$S/m1/vejas.env")
W="$S/m1/workspace"
printf '# flow: copy\nTIMES = 1\nsource "vx.in.a"\nemit "vx.out.copy", {id: event.id, times: TIMES}\n' > "$W/flows/copy.vjs"
printf '# flow: mark\napi "POST /mark"\nif seen(event.id):\n  respond 200, {again: true}\nelse:\n  remember event.id for "1h"\n  respond 200, {again: false}\nend\n' > "$W/flows/mark.vjs"
printf '# connector: file\ndriver "exec-sink"\nCMD = "echo \\"$(cat | sed s/,.*//)\\" >> %s"\nSUBJECT = "vx.out.copy"\n' "$S/sink" > "$W/connectors/file.vjs"
printf '# connector: http_in\ndriver "http-in"\nPORT = %s\n' $IN > "$W/connectors/http_in.vjs"
server m1; runtime m1
until_ok 30 said "$S/m1.server.log" "Server is ready" || ko "no server on m1: $(cat "$S/m1.server.log")"
for n in 2 3; do
  : > "$S/invite$n"
  (cd "$S/m1" && trap '' INT && exec "$BIN" cluster invite) > "$S/invite$n" 2>&1 < /dev/null & P[invite]=$!
  until_ok 20 said "$S/invite$n" "Ctrl+C withdraws it." || { ko "no invitation: $(cat "$S/invite$n")"; exit 1; }
  word=$(sed -n 's/^  vejas-runtime cluster join \(vj1.*\)$/\1/p' "$S/invite$n")
  mkdir "$S/m$n"
  cluster "m$n" join "$word" --address 127.0.0.$((n + 1)) > "$S/join$n" 2>&1 || { ko "join: $(cat "$S/join$n")"; exit 1; }
  server "m$n"; runtime "m$n"
  wait "${P[invite]}" || { ko "invite: $(cat "$S/invite$n")"; exit 1; }
  unset "P[invite]"
done
[ "$(grep -h max_file_store "$S"/m?/machine/nats.conf | sort | uniq -c | xargs)" = "3 max_file_store: 2000000000" ] \
  && ok "each server has the same limit written" || ko "limits: $(grep -H max_file_store "$S"/m?/machine/nats.conf)"
[ "$(grep -h ^VEJAS_STREAM_MAX_BYTES "$S"/m?/vejas.env | uniq)" = VEJAS_STREAM_MAX_BYTES=1000000000 ] \
  && ok "and each runtime the stream's, below it" || ko "the stream: $(grep -H STREAM "$S"/m?/vejas.env)"
all_well "the cluster"
limited(){ [ "$(of VEJAS config max_bytes 2>/dev/null) $(of VEJAS config discard 2>/dev/null)" = "1000000000 new" ]; }
until_ok 30 limited && ok "VEJAS holds 1 GB at most, and refuses past it" || ko "VEJAS: $(of VEJAS config)"

declare -a TAKEN=()
for i in 1 2 3; do until_ok 30 taken $i && TAKEN+=($i) || ko "webhook $i is not taken"; done
came_out "before"

echo "── messages of 100 kB until the stream refuses"
head -c 100000 /dev/zero | tr '\0' x > "$S/big"
holds(){ of VEJAS state bytes; }
while [ "$(holds)" -lt 985000000 ]; do
  left=$(( (997000000 - $(holds)) / 100100 ))
  bus pub -J --force-stdin --count $(( left < 1000 ? left : 1000 )) vx.filler < "$S/big" > /dev/null || break
done
refused(){ bus req vx.filler x"$(head -c 99999 "$S/big")" --raw | matches -F '"error"'; }
n=0; until refused || [ $((n += 1)) -gt 200 ]; do :; done
full=$(holds)
[ "$full" -ge 990000000 ] && [ "$full" -le 1000000000 ] && ok "the stream refuses a message of 100 kB: it holds $full bytes" || ko "the stream holds $full bytes"
# a message that does not fit, whatever is left
head -c 100000 /dev/zero | tr '\0' y > "$S/body"
printf '{"id": 900, "pad": "%s"}' "$(head -c 100000 "$S/big")" > "$S/hook"
answer=$(curl -s -m 10 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:$IN/ingest/in.a" --data-binary @"$S/hook")
[ "$answer" = 503 ] && ok "a webhook that does not fit gets 503" || ko "a webhook to the full stream got $answer"
said_full(){ cat "$S"/m?.runtime.log | matches -F "stream VEJAS is full"; }
until_ok 45 said_full && ok "$(grep -h -m1 -o 'stream VEJAS is full: .* it may' "$S"/m?.runtime.log | head -1)" || ko "no line says that the stream is full"
# each runtime looks at the stream by itself: one may take a webhook until it has
n=901; refused_small(){ answer=$(sends $n); case $answer in 503) return 0;; 202) TAKEN+=($n);; esac; n=$((n + 1)); return 1; }
until_ok 45 refused_small && ok "a small webhook gets 503 too: sources wait" || ko "a small webhook got $answer"
api "http://127.0.0.2:$HTTP/metrics" | matches -x "vejas_stream_max_bytes 1000000000" && ok "the metrics have the limit" || ko "no vejas_stream_max_bytes"
[ "$(code -X POST "http://127.0.0.2:$HTTP/surface/set" -d '{"file": "flows/copy.vjs", "name": "TIMES", "value": 2}')" = 200 ] \
  && ok "a version is published" || ko "surface/set: $(cat "$S/answer")"
marked(){ api -X POST "http://127.0.0.2:$HTTP/api/mark" -d '{"id": "k"}' | matches -F "\"again\":$1"; }
marked false && until_ok 10 marked true && ok "a flow remembers a key, and sees it" || ko "seen: $(api -X POST "http://127.0.0.2:$HTTP/api/mark" -d '{"id": "k"}')"
status && ok "status ends with 0: $(head -1 "$S/status")" || ko "status: $(cat "$S/status")"

echo "── m2 is given less than it holds"
# a stream with no limit of its own, which takes the servers past what the stream of the messages reserves
bus stream add FILL --subjects 'fill.>' --replicas 3 --storage file --defaults > /dev/null || ko "no stream to fill the servers with"
bus pub -J --force-stdin --count 6000 fill.a < "$S/big" > /dev/null
ends m2.server
sed -i 's/^  max_file_store: .*/  max_file_store: 1500000000/' "$S/m2/machine/nats.conf"
server m2
past(){ status; [ $? = 1 ] && said "$S/status" "m2 has no room left"; }
until_ok 90 past && ok "$(head -1 "$S/status")" || ko "status: $(cat "$S/status")"
said "$S/status" 'On m2: raise `max_file_store` in machine/nats.conf above ' && said "$S/status" '`docker compose kill -s HUP nats`' \
  && ok "$(grep -F 'max_file_store' "$S/status")" || ko "what to do: $(cat "$S/status")"
said "$S/status" "Wait before another one stops" && ko "status says to wait" || ok "status does not say to wait"
holds_of(){ [ "$(of FILL state messages 2>/dev/null)" = "$1" ]; }
bus pub -J --force-stdin --count 100 fill.a < "$S/big" > /dev/null
until_ok 30 holds_of 6100 && ok "the two others take what comes" || ko "FILL holds $(of FILL state messages)"
sed -i 's/^  max_file_store: .*/  max_file_store: 2000000000/' "$S/m2/machine/nats.conf"
kill -HUP "${P[m2.server]}"
all_well "m2 has room again"
current(){ bus req "\$JS.API.STREAM.INFO.$1" '' --raw | python3 -I -c 'import json, sys
others = json.load(sys.stdin)["cluster"]["replicas"]
sys.exit(not all(one["current"] and not one.get("lag") for one in others))'; }
until_ok 60 current FILL && until_ok 60 current VEJAS && ok "what m2 lacked came" || ko "copies: $(of FILL cluster)"
bus stream rm FILL --force > /dev/null

echo "── the limits are raised, as the guide says"
for n in 1 2 3; do
  sed -i 's/^  max_file_store: .*/  max_file_store: 4000000000/' "$S/m$n/machine/nats.conf"
  kill -HUP "${P[m$n.server]}"
  sed -i 's/"store": 2000000000/"store": 4000000000/' "$S/m$n/cluster.json"
  sed -i 's/^VEJAS_STREAM_MAX_BYTES=.*/VEJAS_STREAM_MAX_BYTES=3000000000/' "$S/m$n/vejas.env"
done
for n in 1 2 3; do
  ends m$n.runtime; runtime m$n
  until_ok 60 ready 127.0.0.$((n + 1)) || ko "m$n is not ready again: $(tail -5 "$S/m$n.runtime.log")"
done
raised(){ [ "$(of VEJAS config max_bytes 2>/dev/null)" = 3000000000 ]; }
until_ok 30 raised && ok "VEJAS holds 3 GB at most" || ko "VEJAS: $(of VEJAS config)"
for i in 4 5 6; do until_ok 30 taken $i && TAKEN+=($i) || ko "webhook $i is not taken"; done
came_out "raised"
[ "$(of VEJAS state first_seq)" = 1 ] && ok "the stream let go of nothing" || ko "the first message of the stream is $(of VEJAS state first_seq)"
all_well "raised"

for value in "$PASSWORD" "$TOKEN"; do cat "$S"/*.log "$S/status" "$S"/join? | matches -F "$value" && ko "a secret is in what was said"; done

if [ $fail != 0 ]; then tail -n 20 "$S"/m?.runtime.log "$S"/m?.server.log; exit 1; fi
echo "✅ the room of a cluster"
