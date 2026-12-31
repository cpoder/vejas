#!/bin/bash
# A deployment on a cluster of three NATS servers goes on when one of them is
# lost, its disk included (ADR-0046). With VEJAS_REPLICAS=3 every stream,
# bucket and object store is made with three copies; what a flow, a sink and a
# detect unit were given is all handled, over the loss of a server; what exists
# with fewer copies is named at the start and left as it is.
#   e2e/three-servers.sh                    (needs nats-server and the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d)
RT=""; NP=(""  "" "" ""); CL=""
trap 'kill -9 $RT $CL ${NP[*]} 2>/dev/null; wait 2>/dev/null; rm -rf "$S"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

# the client ports of the three, their routes', one server alone, then HTTP
C1=32381; C2=32382; C3=32383; ALONE=32387; API=32390; IN=32391; API_B=32392; API_C=32393
ports_free $C1 $C2 $C3 32384 32385 32386 $ALONE $API $IN $API_B $API_C || exit 1
URL="nats://127.0.0.1:$C1,nats://127.0.0.1:$C2,nats://127.0.0.1:$C3"

# server N: n1, n2 or n3 of the cluster, on what its store holds
server(){
  cat > "$S/n$1.conf" <<CONF
server_name: n$1
listen: "127.0.0.1:3238$1"
jetstream { store_dir: "$S/n$1" }
cluster {
  name: three
  listen: "127.0.0.1:$((32383 + $1))"
  routes: ["nats-route://127.0.0.1:32384", "nats-route://127.0.0.1:32385", "nats-route://127.0.0.1:32386"]
}
CONF
  nats-server -c "$S/n$1.conf" >> "$S/n$1.log" 2>&1 & NP[$1]=$!
}
lose(){ kill -9 ${NP[$1]}; wait ${NP[$1]} 2>/dev/null; NP[$1]=""; }

# streams: a line for each stream of the bus: its name, its count of copies,
# how many of the others are current, and its leader
streams(){
  local offset=0
  nats -s "$URL" req '$JS.API.STREAM.LIST' "{\"offset\":$offset}" --raw --timeout 3s 2>/dev/null | python3 -c '
import json, sys
for s in json.load(sys.stdin).get("streams") or []:
    c = s.get("cluster") or {}
    current = sum(1 for r in c.get("replicas") or [] if r.get("current") and not r.get("offline"))
    print(s["config"]["name"], s["config"]["num_replicas"], current, c.get("leader") or "-", s["config"].get("max_age", 0))
' 2>/dev/null
}
# whether each stream has three copies, two of them current beside its leader
all_current(){ local l; l=$(streams) && [ -n "$l" ] && ! echo "$l" | awk '$2 != 3 || $3 != 2 || $4 == "-"' | matches .; }
# whether a stream whose name matches the pattern is there
made(){ streams | matches -E "^$1 "; }
until_ok(){ # seconds command...
  local end=$((SECONDS + $1)); shift
  until "$@"; do [ $SECONDS -lt $end ] || return 1; sleep 0.3; done
}
said(){ matches -F -- "$2" < "$1"; }

# runtime NAME WORKSPACE HTTP-PORT [VARIABLE=VALUE...]
runtime(){
  local log="$S/$1.log" root="$2" http="$3"; shift 3
  : > "$log"
  env NATS_URL="$URL" VEJAS_ROOT="$root" VEJAS_HTTP_ADDR=127.0.0.1:$http VEJAS_ACK_WAIT_SECS=2 VEJAS_LEASE_TTL_SECS=3 "$@" \
    "$BIN" > "$log" 2>&1 & RT=$!
}
stop(){ kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""; }

# the workspace: http-in; a flow that reads it and emits; a sink that writes a
# line a message; a rule A -> B for each id; an api flow that remembers; a flow
# that fails on a message
R="$S/a"; mkdir -p "$R/flows" "$R/connectors" "$R/detects"
printf '# connector: http_in\ndriver "http-in"\nPORT = %s\n' $IN > "$R/connectors/http_in.vjs"
printf '# flow: relay\nsource "vx.orders.raw"\nemit "vx.out.order", {order: event.id}\n' > "$R/flows/relay.vjs"
printf '# connector: file\ndriver "exec-sink"\nCMD = "echo \\"$(cat)\\" >> %s"\nSUBJECT = "vx.out.>"\n' "$S/sink" > "$R/connectors/file.vjs"
printf '# flow: intake\napi "POST /intake"\nif seen(event.key):\n    respond 200, {duplicate: true}\nelse:\n    remember event.key for "1h"\n    respond 202, {duplicate: false}\nend\n' > "$R/flows/intake.vjs"
printf '# flow: odd\nsource "vx.odd"\nbig = event.n.total > 0\n' > "$R/flows/odd.vjs"
cat > "$R/detects/pairs.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event A:
    id: int
event B:
    id: int

stream As = A
    .from(Bus, topic: "vx.pair.a")

stream Bs = B
    .from(Bus, topic: "vx.pair.b")

pattern Both =
    A as a
    -> B where id == a.id
    within 10m
    partition by id

stream Pairs = Both
    .emit(pair: a.id)
    .to(Bus, topic: "vx.out.pair")
VPL

# sends for each id, through http-in, an order, then the two events of its pair,
# each again until it is answered 2xx; notes each once it is, and the longest
# time between two answers
cat > "$S/client.py" <<'PY'
import json, sys, time, urllib.request
port, first, last, noted = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
before, longest = time.monotonic(), 0.0
with open(noted, "a") as out:
    for i in range(first, last):
        for subject, kind in (("orders.raw", "order"), ("pair.a", None), ("pair.b", "pair")):
            url = "http://127.0.0.1:%s/ingest/%s" % (port, subject)
            body = json.dumps({"id": i}).encode()
            end = time.monotonic() + 60
            while True:
                try:
                    request = urllib.request.Request(url, body, {"Content-Type": "application/json"})
                    urllib.request.urlopen(request, timeout=10).read()
                    break
                except Exception:
                    if time.monotonic() > end:
                        sys.exit("id %d was not taken in 60 s" % i)
                    time.sleep(0.2)
            now = time.monotonic()
            longest, before = max(longest, now - before), now
            if kind:
                out.write("%s %d\n" % (kind, i))
                out.flush()
        time.sleep(0.05)
print("%.1f" % longest)
PY
# held NOTED SINK: how many of what was noted the sink's file lacks, how many it
# holds more than once, and one that is lacking
cat > "$S/held.py" <<'PY'
import collections, json, sys
held = collections.Counter()
for line in open(sys.argv[2], errors="replace"):
    try:
        m = json.loads(line)
    except ValueError:
        continue
    for kind in ("order", "pair"):
        if kind in m:
            held["%s %s" % (kind, m[kind])] += 1
noted = open(sys.argv[1]).read().split("\n")[:-1]
missing = [n for n in noted if n not in held]
print(len(missing), sum(1 for n in noted if held[n] > 1), missing[:1])
PY
missing(){ python3 "$S/held.py" "$S/noted" "$S/sink" 2>/dev/null | cut -d' ' -f1; }
none_missing(){ [ "$(missing)" = 0 ]; }
send(){ python3 "$S/client.py" $IN "$1" "$2" "$S/noted"; }
ingest(){ curl -s -m 10 -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d "$2" "http://127.0.0.1:$IN/ingest/$1"; }
taken(){ [ "$(ingest "$1" "$2")" = 202 ]; }
: > "$S/sink"; : > "$S/noted"

echo "── two of the three up: what is not made with three is asked again"
server 1; server 2
sleep 1
runtime first "$R" $API VEJAS_REPLICAS=3
until_ok 60 said "$S/first.log" 'is not made yet with VEJAS_REPLICAS=3' \
  && ok "the log says what is not made yet, and why" || ko "the log: $(grep -i replicas "$S/first.log" | tail -3)"
server 3

echo "── every stream, bucket and store has three copies"
until_ok 90 taken orders.raw '{"id":0}' || { ko "http-in never took an event"; tail -20 "$S/first.log"; exit 1; }
echo "order 0" >> "$S/noted"
api(){ [ "$(curl -s -m 10 -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' -d '{"key":"k"}' "http://127.0.0.1:$API/api/intake")" = 202 ]; }
until_ok 60 api || ko "the api flow never answered 202"
taken odd '{"n":5}' || ko "the message that fails was not taken"
for name in VEJAS KV_VEJAS_LEASES 'KV_VEJAS_SEEN_[^ ]*' OBJ_VEJAS_DETECT_STATE VEJAS_DLQ; do
  until_ok 60 made "$name" || ko "$name was not made"
done
until_ok 30 all_current && ok "$(streams | wc -l) streams, each with three copies" || ko "the streams: $(streams | tr '\n' ';')"
said "$S/first.log" 'and these have fewer' && ko "streams are named as having fewer" || ok "none is named as having fewer"
said "$S/first.log" 'not a cluster' && ko "the bus is said to be no cluster" || true
[ "$(grep -c 'is not made yet' "$S/first.log")" = 1 ] && ok "what is not made was said once" || ko "said $(grep -c 'is not made yet' "$S/first.log") times"

echo "── the leader of the deployment's stream is killed"
send 1 61 > "$S/gap0" || ko "the client: $(cat "$S/gap0")"
send 61 241 > "$S/gap" & CL=$!
sleep 3
LEADER=$(streams | awk '$1 == "VEJAS" { print $4 }')
case "$LEADER" in n[123]) lose ${LEADER#n} ;; *) ko "VEJAS has no leader: '$LEADER'" ;; esac
wait $CL && ok "every event was taken" || ko "the client stopped"
CL=""
until_ok 90 none_missing
read -r LACK TWICE ONE < <(python3 "$S/held.py" "$S/noted" "$S/sink")
[ "$LACK" = 0 ] && ok "all $(wc -l < "$S/noted") orders and pairs taken are in the sink's file" \
  || ko "$LACK are not in the sink's file, $ONE among them: $(tail -15 "$S/first.log")"
echo "    longest silence: $(cat "$S/gap") s; in the file more than once: $TWICE"

echo "── that server comes back with an empty store, then another with its own"
N=${LEADER#n}
rm -rf "$S/n$N"; server $N
START=$SECONDS
until_ok 60 all_current && ok "every stream has three current copies again, after $((SECONDS - START)) s" \
  || ko "the streams: $(streams | tr '\n' ';')"
M=$((N % 3 + 1))
lose $M
send 241 261 >> "$S/gap0" || ko "the client stopped with n$M down"
server $M
START=$SECONDS
until_ok 60 all_current && ok "so with n$M, its store kept, after $((SECONDS - START)) s" || ko "the streams: $(streams | tr '\n' ';')"
until_ok 60 none_missing && ok "nothing is missing" || ko "$(missing) are not in the sink's file"
stop

echo "── what exists keeps its copies, whatever the setting"
runtime again "$R" $API VEJAS_STREAM_MAX_AGE_SECS=3600
aged(){ streams | matches -E "^$1 $2 [0-9]+ [^ ]+ 3600000000000$"; }
until_ok 60 aged VEJAS 3 && ok "the age of the stream is set, and it has three copies" || ko "$(streams | grep '^VEJAS ')"
stop

echo "── a second deployment made without the setting, then started with it"
for d in B C; do
  mkdir -p "$S/$d/flows"
  printf '# flow: keep\nsource "%s.x"\nemit "%s.y", event\n' ${d,} ${d,} > "$S/$d/flows/keep.vjs"
done
beside(){ made $1 && made KV_$1_VERSIONS; }
runtime c "$S/C" $API_C VEJAS_STREAM=C VEJAS_SUBJECT_ROOT=c
until_ok 60 beside C || ko "C was not made: $(tail -5 "$S/c.log")"
stop
runtime b "$S/B" $API_B VEJAS_STREAM=B VEJAS_SUBJECT_ROOT=b
until_ok 60 beside B || ko "B was not made: $(tail -5 "$S/b.log")"
stop
runtime b3 "$S/B" $API_B VEJAS_STREAM=B VEJAS_SUBJECT_ROOT=b VEJAS_REPLICAS=3 VEJAS_STREAM_MAX_AGE_SECS=3600
until_ok 60 said "$S/b3.log" 'and these have fewer' || ko "nothing is named: $(tail -5 "$S/b3.log")"
until_ok 60 aged B 1 && ok "its stream keeps its one copy" || ko "$(streams | grep '^B ')"
sleep 2
stop
LINE=$(grep -F 'and these have fewer' "$S/b3.log")
[ "$(grep -c 'and these have fewer' "$S/b3.log")" = 1 ] && ok "one line names what has fewer" || ko "the log: $LINE"
if echo "$LINE" | matches -E ' B 1[,.]' && echo "$LINE" | matches -F 'KV_B_VERSIONS 1' \
  && ! echo "$LINE" | matches -E 'KV_C_| C |C_TRACES|KV_VEJAS| VEJAS '; then
  ok "its own streams, and no other deployment's"
else
  ko "$LINE"
fi

echo "── one server alone"
nats-server -js -sd "$S/alone" -a 127.0.0.1 -p $ALONE > /dev/null 2>&1 & NP[0]=$!
sleep 0.5
env NATS_URL=nats://127.0.0.1:$ALONE VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$API VEJAS_REPLICAS=3 \
  timeout 6 "$BIN" > "$S/alone.log" 2>&1
[ "$(grep -c 'the bus is one server, not a cluster: it makes no stream with VEJAS_REPLICAS=3' "$S/alone.log")" = 1 ] \
  && ok "the log says once that it makes no stream with three copies" || ko "the log: $(head -20 "$S/alone.log")"
env NATS_URL=nats://127.0.0.1:$ALONE VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$API VEJAS_REPLICAS=2 \
  timeout 10 "$BIN" > "$S/two.log" 2>&1
CODE=$?
[ $CODE != 0 ] && [ $CODE != 124 ] && said "$S/two.log" '1, 3 or 5' && ok "2 copies are refused at the start" \
  || ko "with 2 it ended with $CODE: $(head -5 "$S/two.log")"

[ $fail -eq 0 ] && echo "THREE SERVERS HOLD" || echo "THREE SERVERS REGRESSION — do not ship"
exit $fail
