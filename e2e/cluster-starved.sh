#!/bin/bash
# A server of a cluster that is past its storage limit takes no copy of what the
# streams get, and may go on leading consumers: their units are given nothing.
# The runtime sees it, says which server it is and asks for another leader.
#
# Three machines are made by `cluster init` and `cluster join`. The second one's
# bus may store 18 MB and leads every consumer of the stream. Messages of 120 KB
# fill it past that while webhooks go on, for the flow and for a detect. With no
# hand: every webhook that was taken comes out within 90 s of the last one, none
# twice, no dead letter; a runtime says the line that names the server, and
# /topology says it for as long as it lasts, then no more.
# The second machine leads what two flows remember too. Once it is past its
# limit, each machine still answers a question that reads it.
#
# The machines are network namespaces of a user namespace of their own: no root,
# and nothing outside the script's namespaces and its temporary folder. Where a
# user may not make one (Ubuntu's AppArmor rule), the script says so and fails.
#   e2e/cluster-starved.sh    (needs nats-server, the nats CLI, ip, unshare;
#                              VEJAS_BIN=path/to/vejas-runtime)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
PATH=$PATH:/usr/sbin:/sbin

if [ "${1:-}" != in ]; then
  BIN=$(realpath "${VEJAS_BIN:-${BIN:-core/target/release/vejas-runtime}}")
  [ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
  for tool in nats-server nats ip unshare python3; do
    command -v $tool > /dev/null || { echo "$tool is not installed" >&2; exit 1; }
  done
  unshare -Urmnpf --mount-proc true ||
    { echo "a user may not make a user namespace here (sysctl kernel.apparmor_restrict_unprivileged_userns)" >&2; exit 1; }
  S=$(mktemp -d)
  trap 'rm -rf "$S"' EXIT
  BIN="$BIN" unshare -Urmnpf --mount-proc --kill-child bash e2e/cluster-starved.sh in "$S"
  exit
fi

# from here on: process 1 of namespaces of its own, which take all that it
# starts with them when it ends
S=$2
BUS=32412; ROUTES=32413; HTTP=32414; HOOK=32415
export NATS_URL=nats://127.0.0.1:1 VEJAS_HTTP_ADDR=127.0.0.1:1 VEJAS_ROOT=/nonexistent
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; exit 1; }
until_ok(){ # seconds command...
  local end=$((SECONDS + $1)); shift
  until "$@"; do [ $SECONDS -lt $end ] || return 1; sleep 0.2; done
}

# the machines: 10.77.0.1 to .3 on a bridge, where this script is 10.77.0.100
mount -t tmpfs tmpfs /run && mkdir /run/netns || ko "no /run of its own"
{ ip link set lo up && ip link add br0 type bridge && ip link set br0 up && ip addr add 10.77.0.100/24 dev br0; } ||
  ko "no bridge"
for i in 1 2 3; do
  { ip netns add h$i && ip link add v$i type veth peer name eth0 netns h$i && ip link set v$i master br0 up &&
    ip -n h$i addr add 10.77.0.$i/24 dev eth0 && ip -n h$i link set eth0 up && ip -n h$i link set lo up; } ||
    ko "no machine $i"
done

# the two programs of machine N, as its compose.yml starts them
server(){ (cd "$S/m$1/machine" && exec ip netns exec h$1 nats-server -c nats.conf) >> "$S/m$1.server.log" 2>&1 < /dev/null & }
runtime(){
  (cd "$S/m$1" && set -a && . ./vejas.env && . ./machine/machine.env && set +a && exec ip netns exec h$1 "$BIN") >> "$S/m$1.runtime.log" 2>&1 < /dev/null &
}
cluster(){ local n=$1; shift; (cd "$S/m$n" && timeout -k 5 150 ip netns exec h$n "$BIN" cluster "$@" < /dev/null); }

echo "── three machines"
mkdir "$S/m1"
cluster 1 init 10.77.0.1 --bus-port $BUS --route-port $ROUTES --http-port $HTTP > "$S/init" 2>&1 || ko "init: $(cat "$S/init")"
W="$S/m1/workspace"
mkdir -p "$W/flows" "$W/connectors" "$W/detects"
cat > "$W/flows/once.vjs" <<'VJS'
# flow: once
source "vx.in.a"
if seen(id):
  emit "vx.dup", {id: id}
else:
  remember id for "1h"
  emit "vx.out.a", {id: id}
end
VJS
cat > "$W/flows/asked.vjs" <<'VJS'
# flow: asked
api "GET /asked/{id}"
if id == "first":
  remember id for "1h"
end
respond 200, {seen: seen(id)}
VJS
cat > "$W/detects/pair.vpl" <<'VPL'
event Step:
  k: str
  n: int

connector Bus = nats(url: "nats://127.0.0.1:4222")

stream Steps = Step
  .from(Bus, topic: "vx.in.s")

stream Pair = Steps where n == 1 as a
    -> Steps where n == 2 and k == a.k as b
    .within(1h)
    .emit(k: a.k)
    .to(Bus, topic: "vx.out.pair")
VPL
printf '# connector: hook\ndriver "http-in"\nPORT = %s\n' $HOOK > "$W/connectors/hook.vjs"
for o in a pair; do
  printf '# connector: out_%s\ndriver "exec-sink"\nCMD = "echo \\"$(cat)\\" >> %s"\nSUBJECT = "vx.out.%s"\n' $o "$S/came.$o" $o > "$W/connectors/out_$o.vjs"
  : > "$S/came.$o"
done
# the runtime's own buckets are made small, so that all its streams have their
# place under the second server's limit; the stream itself has no limit
sed -i '/^VEJAS_STREAM_MAX_BYTES=/d' "$S/m1/vejas.env"
printf 'VEJAS_PROPOSALS_PENDING_MAX=1\nVEJAS_PROPOSALS_MAX_BYTES=4000000\nVEJAS_TRACES_MAX_BYTES=3000000\n' >> "$S/m1/vejas.env"
server 1; runtime 1
sleep 2

N=0
# joins N: `invite` on the first machine, `join` on machine N, its two programs
joins(){
  local n=$1 word invite
  N=$((N + 1))
  (cd "$S/m1" && exec ip netns exec h1 "$BIN" cluster invite) > "$S/invite$N" 2>&1 < /dev/null & invite=$!
  until_ok 30 grep -q "Ctrl+C withdraws" "$S/invite$N" || ko "no invitation: $(cat "$S/invite$N")"
  word=$(sed -n 's/^  vejas-runtime cluster join \(vj1.*\)$/\1/p' "$S/invite$N")
  mkdir "$S/m$n"
  cluster $n join "$word" --address 10.77.0.$n > "$S/join$n" 2>&1 || ko "join of m$n: $(cat "$S/join$n")"
  if [ $n = 2 ]; then
    local conf="$S/m2/machine/nats.conf"
    if grep -q '^ *max_file_store:' "$conf"; then
      sed -i 's/^\( *\)max_file_store:.*/\1max_file_store: 18MB/' "$conf"
    else
      sed -i 's/^\( *\)store_dir:.*/&\n\1max_file_store: 18MB/' "$conf"
    fi
    grep -q 'max_file_store: 18MB' "$conf" || ko "the limit is not written in m2's nats.conf"
  fi
  server $n; runtime $n
  until_ok 90 eval "! kill -0 $invite 2>/dev/null" || ko "invite does not end: $(cat "$S/invite$N")"
  wait $invite || ko "invite: $(cat "$S/invite$N")"
}
joins 2
joins 3
well(){ cluster 1 status > "$S/status" 2>&1 && grep -q "3 machines, all up\." "$S/status"; }
until_ok 90 well || ko "status: $(cat "$S/status")"
ok "made: $(head -1 "$S/status")"

value(){ python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["passwords"][sys.argv[2]])' "$S/m1/cluster.json" "$1"; }
PASSWORD=$(value vejas) SYS_PASSWORD=$(value sys)
TOKEN=$(sed -n 's/^VEJAS_TOKEN=//p' "$S/m1/vejas.env")
# the bus as the runtimes see it; the password is in no argument
bus(){ NATS_USER=vejas NATS_PASSWORD=$PASSWORD timeout 10 nats -s "nats://10.77.0.1:$BUS" --timeout 3s "$@" 2>/dev/null; }

# consumers WHAT: `names`, those of the stream; `elsewhere`, those that m2 does
# not lead; `busy`, those that have a message to give or to hear of
consumers(){ bus req '$JS.API.CONSUMER.LIST.VEJAS' '' --raw | python3 -I -c '
import json, sys
for c in json.load(sys.stdin)["consumers"]:
    what = sys.argv[1]
    if what == "names" or (what == "elsewhere" and c["cluster"].get("leader") != "m2") or (what == "busy" and (c["num_pending"] or c["num_ack_pending"])):
        print(c["name"])' "$1"; }

# the webhooks: one every 0.2 s to one machine or another until it is answered
# 202, which is then noted; every fifth sends the two steps of a pair too
cat > "$S/sender.py" <<'PY'
import http.client, json, os, sys, threading, time
folder, port = sys.argv[1], int(sys.argv[2])
lock = threading.Lock()
def post(path, body, first):
    end, i = time.time() + 30, first
    while time.time() < end:
        c = http.client.HTTPConnection(f"10.77.0.{i % 3 + 1}", port, timeout=5)
        try:
            c.request("POST", "/ingest/" + path, json.dumps(body))
            r = c.getresponse(); r.read()
            if 200 <= r.status < 300:
                return True
        except OSError:
            pass
        except http.client.HTTPException:
            pass
        finally:
            c.close()
        i += 1
        time.sleep(0.2)
    return False
def note(file, key):
    with lock, open(os.path.join(folder, file), "a") as f:
        f.write(key + "\n")
def one(i):
    key = f"w{i}"
    if post("in.a", {"id": key}, i):
        note("taken.a", key)
    if i % 5 == 0 and post("in.s", {"k": key, "n": 1}, i):
        time.sleep(1)
        if post("in.s", {"k": key, "n": 2}, i):
            note("taken.pair", key)
i, threads = 0, []
while not os.path.exists(os.path.join(folder, "stop")):
    i += 1
    threads.append(threading.Thread(target=one, args=(i,), daemon=True))
    threads[-1].start()
    time.sleep(0.2)
for t in threads:
    t.join(70)
PY
# what /topology of each machine says of a unit that is given nothing
cat > "$S/watch.py" <<'PY'
import os, re, sys, time, urllib.request
folder, port, token = sys.argv[1], sys.argv[2], os.environ["TOKEN"]
while True:
    now = ""
    for n in (1, 2, 3):
        ask = urllib.request.Request(f"http://10.77.0.{n}:{port}/topology", headers={"Authorization": "Bearer " + token})
        try:
            with urllib.request.urlopen(ask, timeout=3) as answer:
                said = re.findall(r"the bus gives its consumer [^\"]*", answer.read().decode())
        except OSError:
            said = ["no answer"]
        for text in said:
            now += f"m{n}: {text}\n"
            if text != "no answer":
                with open(os.path.join(folder, "said"), "a") as f:
                    f.write(f"m{n}: {text}\n")
    with open(os.path.join(folder, "now.new"), "w") as f:
        f.write(now)
    os.replace(os.path.join(folder, "now.new"), os.path.join(folder, "now"))
    time.sleep(0.5)
PY

# judge KIND WHAT: of the webhooks of KIND that were taken, `never` came out, or
# came out `twice`; the count, then the first few
judge(){ python3 -I -c '
import collections, json, sys
folder, kind, what = sys.argv[1:]
field = {"a": "id", "pair": "k"}[kind]
taken = open(f"{folder}/taken.{kind}").read().split()
came = collections.Counter(json.loads(line)[field] for line in open(f"{folder}/came.{kind}") if line.strip())
found = [k for k in taken if came[k] == 0] if what == "never" else [k for k, n in came.items() if n > 1]
print(len(found), len(taken), " ".join(found[:5]))' "$S" "$1" "$2"; }
all_out(){ local never taken _; for kind in a pair; do read -r never taken _ <<< "$(judge $kind never)"; [ "$never" = 0 ] || return 1; done; }

echo "── the second machine leads every consumer, then passes its limit"
hook(){ python3 -I -c 'import sys, urllib.request
urllib.request.urlopen(urllib.request.Request(f"http://10.77.0.1:{sys.argv[1]}/ingest/in.a", data=sys.argv[2].encode()), timeout=5)' $HOOK "$1" 2>/dev/null; }
until_ok 60 hook '{"id": "w0"}' || ko "no webhook is taken"
until_ok 60 grep -q w0 "$S/came.a" || ko "a first webhook does not come out: $(tail -n 5 "$S/m1.runtime.log")"
# the two sinks, the flow and the detect
all_units(){ [ "$(consumers names 2>/dev/null | grep -cE '^(connector_out_a|connector_out_pair|flow_once|detect-pair-.*)$')" = 4 ]; }
until_ok 60 all_units || ko "the units have no consumer: $(consumers names | xargs)"
leads_all(){
  local name others
  others=$(consumers elsewhere) || return 1
  [ -z "$others" ] && return 0
  for name in $others; do
    bus req "\$JS.API.CONSUMER.LEADER.STEPDOWN.VEJAS.$name" '{"placement":{"preferred":"m2"}}' --raw > /dev/null
  done
  sleep 1
  return 1
}
until_ok 60 leads_all || ko "m2 does not lead: $(consumers elsewhere | xargs)"
ok "m2 leads $(consumers names | xargs)"

# asked N [KEY]: what machine N answers to a request that reads what its flow remembers
asked(){ TOKEN=$TOKEN timeout 20 python3 -I -c 'import os, sys, urllib.request
ask = urllib.request.Request(f"http://10.77.0.{sys.argv[1]}:{sys.argv[2]}/api/asked/{sys.argv[3]}", headers={"Authorization": "Bearer " + os.environ["TOKEN"]})
try:
    with urllib.request.urlopen(ask, timeout=15) as answer:
        print(answer.status, answer.read().decode())
except OSError as why:
    print(why)' "$1" $HTTP "${2:-x}"; }
# memory FLOW: the stream of what the flow remembers
memory(){ bus req '$JS.API.STREAM.NAMES' '' --raw | python3 -I -c 'import json, sys
print(next(name for name in json.load(sys.stdin)["streams"] if name.startswith("KV_VEJAS_SEEN_flow_" + sys.argv[1])))' "$1" 2>/dev/null; }
# moved STREAM SERVER: whether SERVER leads STREAM; asks for it when not
leader_of(){ bus req "\$JS.API.STREAM.INFO.$1" '' --raw | python3 -I -c 'import json, sys
print(json.load(sys.stdin)["cluster"].get("leader", ""))' 2>/dev/null; }
moved(){
  [ "$(leader_of "$1")" = "$2" ] && return 0
  bus req "\$JS.API.STREAM.LEADER.STEPDOWN.$1" "{\"placement\":{\"preferred\":\"$2\"}}" --raw > /dev/null
  sleep 1
  return 1
}
# the request for `first` makes the memory of the flow that answers it
answered(){ asked 1 first | matches -F '200 '; }
until_ok 60 answered || ko "no answer of the flow asked: $(asked 1)"
made(){ [ -n "$(memory once)" ] && [ -n "$(memory asked)" ]; }
until_ok 60 made || ko "the two flows have no memory"
ONCE=$(memory once) ASKED=$(memory asked)
for stream in "$ONCE" "$ASKED"; do
  until_ok 60 moved "$stream" m2 || ko "m2 does not lead $stream: $(leader_of "$stream")"
done
ok "m2 leads what the two flows remember"

: > "$S/taken.a"; : > "$S/taken.pair"; : > "$S/said"; : > "$S/now"
TOKEN=$TOKEN python3 -I "$S/watch.py" "$S" $HTTP > "$S/watch.log" 2>&1 &
python3 -I "$S/sender.py" "$S" $HOOK > "$S/sender.log" 2>&1 & SENDER=$!
some_out(){ [ "$(wc -l < "$S/came.a")" -ge 30 ]; }
until_ok 60 some_out || ko "the webhooks do not come out before the limit: $(wc -l < "$S/came.a")"

# `past`: what m2 stores and what it may, once the first is over the second
past(){ NATS_USER=sys NATS_PASSWORD=$SYS_PASSWORD timeout 10 nats -s "nats://10.77.0.1:$BUS" --timeout 3s req --raw '$SYS.REQ.SERVER.PING.JSZ' '{"server_name":"m2"}' 2>/dev/null |
  python3 -I -c 'import json, sys
data = json.loads(sys.stdin.readline())["data"]
print(data["storage"], "of", data["config"]["max_storage"])
sys.exit(data["storage"] <= data["config"]["max_storage"])'; }
BIG=$(head -c 120000 /dev/zero | tr '\0' x)
full=
for i in $(seq 400); do
  bus req "vx.keep.b$i" "$BIG" --raw > /dev/null
  [ $((i % 5)) = 0 ] && full=$(past) && break
  full=
done
[ -n "$full" ] || ko "m2 is not past its limit after 400 messages"
ok "m2 is past its limit: $full bytes; webhooks go on"

# m2 has a copy of what the flow asked remembers, and no longer leads it
until_ok 60 moved "$ASKED" m1 || ko "m1 does not lead $ASKED: $(leader_of "$ASKED")"
sleep 5
for n in 1 2 3; do
  good=0 bad=
  for _ in $(seq 20); do
    at=$(date +%T) began=$(now_ms) answer=$(asked $n)
    case $answer in '200 '*false*) good=$((good + 1));; *) bad+=$'\n'"      $at, in $(( $(now_ms) - began )) ms: $answer";; esac
  done
  [ $good = 20 ] || ko "m$n answers $good of 20 requests that read what a flow remembers:$bad
      $ASKED is led by $(leader_of "$ASKED")
$(grep -i 'seen\|remember\|available\|lead\|bus\]' "$S/m$n.runtime.log" | tail -n 30)"
done
ok "each machine answers 20 of 20 requests that read what a flow remembers"

sleep 90
touch "$S/stop"
until_ok 120 eval "! kill -0 $SENDER 2>/dev/null" || ko "the sender does not end"
read -r _ TAKEN _ <<< "$(judge a never)"
read -r _ PAIRS _ <<< "$(judge pair never)"
[ "$TAKEN" -ge 100 ] && [ "$PAIRS" -ge 20 ] || ko "too little traffic: $TAKEN webhooks and $PAIRS pairs taken"

# where KEY...: of each webhook, whether a dead letter holds it, with its reason,
# or the stream, or neither
where(){ NATS_USER=vejas NATS_PASSWORD=$PASSWORD timeout 300 python3 -I -c 'import base64, json, subprocess, sys
def ask(stream, query):
    said = subprocess.run(["nats", "-s", sys.argv[1], "--timeout", "3s", "req", "--raw", f"$JS.API.STREAM.MSG.GET.{stream}", json.dumps(query)], capture_output=True, text=True, timeout=10).stdout
    return json.loads(said).get("message")
def kept(stream, subject):
    seq = 1
    while message := ask(stream, {"seq": seq, "next_by_subj": subject}):
        yield message["seq"], json.loads(base64.b64decode(message["data"]))
        seq = message["seq"] + 1
def read(stream, subject):
    try:
        return list(kept(stream, subject))
    except (OSError, ValueError, subprocess.SubprocessError) as why:
        print(f"\n      {stream} is not read: {why}", end="")
        return []
letters, stored = read("VEJAS_DLQ", ">"), read("VEJAS", "vx.in.a")
for key in sys.argv[2:]:
    held = ["a dead letter of " + str(letter.get("unit")) + ": " + str(letter.get("last_error")) for _, letter in letters if json.dumps(key) in letter.get("payload", "")]
    held += [f"in the stream at {seq}" for seq, body in stored if body.get("id") == key]
    print(f"\n      {key}: " + ("; ".join(held) or "nowhere"), end="")' "nats://10.77.0.1:$BUS" "$@"; }

echo "── what came of it, with no hand"
if ! until_ok 90 all_out; then
  read -r never _ first <<< "$(judge a never)"
  read -r nopair _ _ <<< "$(judge pair never)"
  ko "never out, 90 s after the last one: $never of $TAKEN webhooks ($first ...), $nopair of $PAIRS pairs$(where $first)"
fi
ok "every webhook that was taken came out: $TAKEN, and $PAIRS pairs"
settled(){ local busy; busy=$(consumers busy) && [ -z "$busy" ]; }
until_ok 90 settled || ko "a consumer has messages still: $(consumers busy | xargs)"
sleep 3
for kind in a pair; do
  read -r twice _ first <<< "$(judge $kind twice)"
  [ "$twice" = 0 ] || ko "$twice of vx.out.$kind came out twice: $first"
done
ok "none came out twice"
# the stream of the dead letters is made with the first one: none of it is none
letters(){ bus req '$JS.API.STREAM.INFO.VEJAS_DLQ' '' --raw | python3 -I -c 'import json, sys
said = json.load(sys.stdin)
if "error" in said:
    if said["error"]["err_code"] != 10059:
        sys.exit(1)
    print(0)
else:
    print(said["state"]["messages"])'; }
LETTERS=$(letters) || ko "the dead letters cannot be counted"
[ "$LETTERS" = 0 ] && ok "no dead letter" || ko "$LETTERS dead letters"
LINE=$(cat "$S"/m?.runtime.log | grep -E 'the bus gives its consumer [^ ]+, which m2 leads, nothing' | head -1)
[ -n "$LINE" ] && ok "a runtime said: $LINE" || ko "no runtime says that the bus gives a consumer of m2 nothing"
grep -q 'led by m2, nothing' "$S/said" && ok "/topology said it: $(grep -m1 'led by m2' "$S/said")" || ko "/topology never said it"
# what it led beside a consumer that it starved was led elsewhere at that look
none_left(){ local all elsewhere; all=$(consumers names) && elsewhere=$(consumers elsewhere) && [ -n "$all" ] && [ "$all" = "$elsewhere" ]; }
until_ok 30 none_left && ok "m2 leads no consumer of the stream any more" || ko "m2 still leads some: all $(consumers names | xargs), elsewhere $(consumers elsewhere | xargs)"
quiet(){ [ ! -s "$S/now" ]; }
until_ok 90 quiet && ok "and says it no more" || ko "/topology says still: $(head -3 "$S/now")"

echo
echo "a server past its limit starves no unit: all good"
