#!/bin/bash
# A cluster of three machines is made by its commands alone (ADR-0046, point 6):
# `cluster init` on the first, then `cluster invite` there and `cluster join` on
# each other one, from the folders that they write. A message that comes in goes
# out once. A machine is lost, its folder too, and another takes its place with
# `--in-place-of`, under a name of its own: the lost one is forgotten, the copies
# are current again, and nothing is lost. The former one is started again: it
# comes as one more machine, and `forget` takes it away once it is stopped: no
# stream counts it, and another machine can stop. Each message comes out once all
# along. An invitation serves once: used, withdrawn, past its time, cut or of
# another cluster, it writes nothing. No password is in what a command, a server
# or a runtime says.
#
# The machines are 127.0.0.2 to 127.0.0.5, with the same ports and no container.
#   e2e/cluster-join.sh      (needs nats-server and the nats CLI; BIN=path/to/vejas-runtime)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN=$(realpath "${BIN:-core/target/release/vejas-runtime}")
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
BUS=32412; ROUTES=32413; HTTP=32414
ports_free $BUS $ROUTES $HTTP || exit 1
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
  until "$@"; do [ $SECONDS -lt $end ] || return 1; sleep 0.2; done
}
said(){ matches -F -- "$2" < "$1"; }
gone(){ ! kill -0 "$1" 2>/dev/null; }

# cluster FOLDER COMMAND...: a command run in the folder of a machine
cluster(){ local dir="$S/$1"; shift; (cd "$dir" && timeout -k 5 150 "$BIN" cluster "$@" < /dev/null); }
# the two programs of a machine, as its compose.yml starts them
server(){ (cd "$S/$1/machine" && exec nats-server -c nats.conf) >> "$S/$1.server.log" 2>&1 < /dev/null & P[$1.server]=$!; }
runtime(){
  (cd "$S/$1" && set -a && . ./vejas.env && . ./machine/machine.env && set +a && exec "$BIN") >> "$S/$1.runtime.log" 2>&1 < /dev/null &
  P[$1.runtime]=$!
}
starts(){ server "$1"; runtime "$1"; }
lose(){ local p; for p in "$1.runtime" "$1.server"; do kill -9 "${P[$p]}"; wait "${P[$p]}" 2>/dev/null; unset "P[$p]"; done; }

# asks_one FOLDER [OPTION...]: `invite` waits in the background; its output goes
# to OUT, and WORD is the invitation. Fails when it is refused.
N=0 WORDS=()
asks_one(){
  local dir="$1"; shift
  N=$((N + 1)); OUT="$S/invite$N"; : > "$OUT.out"
  # as a script starts it: what is started aside does not hear Ctrl+C by itself
  (cd "$S/$dir" && trap '' INT && exec "$BIN" cluster invite "$@") > "$OUT.out" 2> "$OUT.err" < /dev/null & INVITE=$!; P[invite$N]=$INVITE
  until_ok 20 printed_or_gone; printed || { wait "$INVITE"; return 1; }
  WORD=$(sed -n 's/^  vejas-runtime cluster join \(vj1.*\)$/\1/p' "$OUT.out"); WORDS+=("$WORD")
}
printed(){ said "$OUT.out" "Ctrl+C withdraws it."; }
printed_or_gone(){ printed || gone "$INVITE"; }
invites(){ asks_one "$@" || { ko "no invitation: $(cat "$OUT.out" "$OUT.err")"; return 1; }; }
# ends PID STATUS: this command ends by itself with that status
ends(){
  local code
  until_ok 90 gone "$1" || { ko "a command that should end is still there"; return 1; }
  wait "$1"; code=$?
  [ $code = "$2" ] || { ko "a command ended with $code, not $2"; return 1; }
}

# joins FOLDER ADDRESS UMASK: `join` with WORD in a new folder. What it writes
# is what m1 has, whatever the umask: the names, the modes and the bytes
same(){ (cd "$S/$1" && find workspace compose.yml vejas.env cluster.json -printf '%m %y %p\n' | sort && find workspace compose.yml vejas.env cluster.json -type f -exec sha256sum {} + | sort -k2 && grep -v ^OWNER= .env); }
joins(){
  mkdir "$S/$1"
  (umask "$3"; cluster "$1" join "$WORD" --address "$2") > "$S/$1.join" 2>&1 || { ko "join: $(cat "$S/$1.join")"; return 1; }
  ok "join: $(sed -n 's/^\(m.*\) is in this folder, with \(.*\)\.$/\1 has \2/p' "$S/$1.join")"
  [ "$(same "$1")" = "$(same m1)" ] && ok "they are those of m1, with their modes, under umask $3" || ko "other files: $(diff <(same m1) <(same "$1") | head -5)"
  [ "$(cd "$S/$1" && stat -c %a cluster.json vejas.env machine/nats.conf machine/machine.env machine | xargs)" = "600 600 600 600 700" ] \
    && ok "what holds a password is its owner's alone" || ko "modes: $(stat -c '%a %n' "$S/$1"/* "$S/$1"/machine/*)"
}
# in_the_cluster ADDRESS NAME FOLDER [LINE]: the last `invite` saw this machine
# come. LINE is what it says between the server and the runtime; RUNS, what it
# may say of the runtime, which is ready once no machine is missing
WAITS="runs, and waits for another machine"
in_the_cluster(){
  ends "$INVITE" 0 || { cat "$OUT.out" "$OUT.err"; return 1; }
  local runs; runs=$(sed -n "s/^$2: its runtime //p" "$OUT.out")
  local steps="$1 asks to join: it is $2
sent: $(sed -n 's/^m.* is in this folder, with \(.*\)\.$/\1/p' "$S/$3.join")
$2: its server is in the cluster${4:+
$4}
$2: its runtime $runs"
  [ "$(sed -n '/asks to join/,/: its runtime /p' "$OUT.out")" = "$steps" ] && [[ $runs =~ ^(${RUNS:-is ready})$ ]] && ok "invite says each step, and ends: $(sed -n '/: its runtime /,$p' "$OUT.out" | sed -n 3p)" \
    || ko "invite said: $(tail -n +10 "$OUT.out")"
}
# refused TEXT WHAT ARGUMENT...: `join` in a new folder ends with 1, says TEXT
# and leaves nothing
J=0
refused(){
  local text="$1" what="$2" code; shift 2
  J=$((J + 1)); mkdir "$S/empty$J"
  cluster "empty$J" join "$@" > "$S/refused$J" 2>&1; code=$?
  [ $code = 1 ] && said "$S/refused$J" "$text" && [ -z "$(ls -A "$S/empty$J")" ] && ok "$what: $text" \
    || ko "$what: $code, $(cat "$S/refused$J"), files: $(ls -A "$S/empty$J")"
}

# the bus as the runtimes see it; the password is in no argument
bus(){ NATS_USER=vejas NATS_PASSWORD=$PASSWORD nats -s "nats://127.0.0.2:$BUS" --timeout 3s "$@" 2>/dev/null; }
stored(){ bus req vx.in.a "{\"id\": $1}" -H "Nats-Msg-Id:in-$1" --raw | matches -F '"stream"'; }
# sends FROM TO: a message for each number, each until the stream says that it
# has it. One whose answer was lost goes again, and its id keeps it from being
# stored twice
sends(){ local i; for i in $(seq "$1" "$2"); do until_ok 30 stored "$i" || { ko "message $i is not stored"; return 1; }; done; }
out(){ [ "$(tr -dc '0-9\n' < "$S/sink" | sort -n | xargs)" = "$(seq "$1" | xargs)" ]; }
# came_out N WHAT: the messages 1 to N have all come out, each once
came_out(){ until_ok 60 out "$1" && ok "$2: the $1 messages came out, each once" || ko "$2: $(wc -l < "$S/sink") lines for $1 messages, of which again: $(sort "$S/sink" | uniq -d | xargs); the stream holds $(held)"; }
# how many of the messages that came in the stream holds
held(){ bus stream subjects VEJAS vx.in.a --json | python3 -I -c 'import json, sys; print(json.load(sys.stdin)["vx.in.a"])'; }
holds(){ [ "$(held 2>/dev/null)" = "$1" ]; }
# settled: no machine has a message in hand. One that is stopped with a message
# that it wrote and did not ack has it given to another, and it comes out again
settled(){ bus req '$JS.API.CONSUMER.LIST.VEJAS' '' --raw | python3 -I -c 'import json, sys
units = json.load(sys.stdin)["consumers"]
sys.exit(not units or any(unit["num_pending"] or unit["num_ack_pending"] for unit in units))' 2>/dev/null; }
well(){ cluster "$1" status > "$S/status" 2>&1 && said "$S/status" "3 machines, all up."; }
all_well(){ until_ok 90 well "$1" && ok "$2: $(head -1 "$S/status")" || ko "$2: $(cat "$S/status")"; }

echo "── the first machine"
mkdir "$S/m1"
cluster m1 init 127.0.0.2 --bus-port $BUS --route-port $ROUTES --http-port $HTTP > "$S/init" 2>&1 && ok "$(head -1 "$S/init")" || { ko "init: $(cat "$S/init")"; exit 1; }
value(){ python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["passwords"][sys.argv[2]])' "$S/m1/cluster.json" "$1"; }
PASSWORD=$(value vejas)
W="$S/m1/workspace"
printf '# flow: copy\nsource "vx.in.a"\nemit "vx.out.copy", {id: event.id}\n' > "$W/flows/copy.vjs"
printf '# connector: file\ndriver "exec-sink"\nCMD = "echo \\"$(cat)\\" >> %s"\nSUBJECT = "vx.out.copy"\n' "$S/sink" > "$W/connectors/file.vjs"
# hidden files, one that nobody writes, a program, an empty folder, some bytes
mkdir -p "$W/.git/refs/tags"; echo 'ref: refs/heads/main' > "$W/.git/HEAD"; chmod 444 "$W/.git/HEAD"
echo '#!/bin/sh' > "$W/services/run.sh"; chmod 755 "$W/services/run.sh"
head -c 3000000 /dev/urandom > "$W/services/model.bin"
: > "$S/sink"
starts m1
alone(){ well m1; said "$S/status" "1 machine of 3 is up."; }
until_ok 30 alone && ok "status: $(head -1 "$S/status")" || { ko "status: $(cat "$S/status")"; exit 1; }

echo "── the second and the third"
invites m1 || exit 1
USED=$WORD
[ "$(tr '\0' ' ' < "/proc/$INVITE/cmdline")" = "$BIN cluster invite " ] && ok "no argument of invite has the invitation" || ko "its arguments: $(tr '\0' ' ' < "/proc/$INVITE/cmdline" | cut -c1-80)"
joins m2 127.0.0.3 000 && starts m2 && RUNS=$WAITS in_the_cluster 127.0.0.3 m2 m2 || exit 1
# any machine of the cluster invites; what `join` refuses by itself leaves the
# invitation as it was
invites m2 || exit 1
refused "a program listens on 127.0.0.2:$BUS already. If it is the bus of a machine of the cluster, this is not the new machine; otherwise stop it." \
  "the address of a machine that is there" "$WORD" --address 127.0.0.2
# the line pasted on the machine that invites: nothing is to be stopped there
refused "this is the machine that invites: run \`join\` on the new machine, or give its own address with --address" \
  "the machine that invites" "$WORD" --address 127.0.0.3
refused "0.0.0.0 is not the address of one machine: give the one that the others reach this one at" "an address of them all" "$WORD" --address 0.0.0.0
joins m3 127.0.0.4 077 && starts m3 && in_the_cluster 127.0.0.4 m3 m3 || exit 1
for m in m1 m2 m3; do all_well $m "status on $m"; done
sends 1 20; came_out 20 "three machines"

echo "── an invitation serves once"
NOBODY="nobody waits for this invitation at 127.0.0.2"
refused "$NOBODY" "one that was used" "$USED" --address 127.0.0.5
refused "this invitation is not whole: copy it again" "one that was cut" "${USED:0:70}" --address 127.0.0.5
# the same but for a byte, which its check says is right
of_another(){ python3 -I -c '
import base64, hashlib, sys
said = bytearray(base64.urlsafe_b64decode(sys.argv[1][3:] + "==")[:-4])
said[int(sys.argv[2])] ^= 1
print("vj1" + base64.urlsafe_b64encode(said + hashlib.sha256(said).digest()[:4]).decode().rstrip("="))' "$USED" "$1"; }
refused "$NOBODY" "one of another key" "$(of_another 40)" --address 127.0.0.5
refused "127.0.0.2:$BUS does not take this invitation" "one of another cluster" "$(of_another 10)" --address 127.0.0.5
# this one waits for its time to be over while the others go on
invites m3 --for 1m; LATE=$INVITE; LATE_OUT=$OUT; LATE_WORD=$WORD
invites m1; kill -INT "$INVITE"
ends "$INVITE" 130 && [ "$(cat "$OUT.err")" = "stopped: the invitation serves nobody now" ] && ok "Ctrl+C: $(cat "$OUT.err")" || ko "Ctrl+C: $(cat "$OUT.err")"
refused "$NOBODY" "one that was withdrawn" "$WORD" --address 127.0.0.5

echo "── what keeps a machine from coming"
# the files are looked at before there is an invitation
ln -s /etc/hostname "$W/services/host"
asks_one m1 && ko "a workspace with a link is sent: $(cat "$OUT.out")" || { said "$OUT.err" "workspace/services/host" && ok "invite: $(cut -c1-90 "$OUT.err")" || ko "invite: $(cat "$OUT.err")"; }
rm "$W/services/host"
# a port of the new machine is taken, which it reads in the files that came
invites m1; : > "$S/held"
python3 -I -c 'import socket, sys, time
held = socket.create_server((sys.argv[1], int(sys.argv[2]))); print("held", flush=True); time.sleep(60)' 127.0.0.5 $HTTP > "$S/held" & P[held]=$!
until_ok 10 said "$S/held" held
refused "a program listens on 127.0.0.5:$HTTP already" "a port of it is taken" "$WORD" --address 127.0.0.5
kill "${P[held]}"; wait "${P[held]}" 2>/dev/null; unset "P[held]"
kill -INT "$INVITE"; ends "$INVITE" 130

echo "── join is stopped as it writes"
mkdir "$W/many"; (cd "$W/many" && seq 4000 | split -l 1 -a 4 -); chmod -R go-rwx "$W/many"
invites m1; mkdir "$S/cut"
(cd "$S/cut" && trap '' INT && exec "$BIN" cluster join "$WORD" --address 127.0.0.5) > "$S/cut.join" 2>&1 < /dev/null & CUT=$!; P[cut]=$CUT
writes(){ [ -e "$S/cut/.cluster.new/workspace/many" ] || gone "$CUT"; }
# with no pause: on a fast disk the rest takes less than a tenth of a second
until writes; do :; done; kill -INT "$CUT" 2>/dev/null
ends "$CUT" 130 && [ -z "$(ls -A "$S/cut")" ] && ok "$(tail -1 "$S/cut.join"); the folder is empty" || ko "$(cat "$S/cut.join"), files: $(ls -A "$S/cut")"
kill -INT "$INVITE"; ends "$INVITE" 130; rm -r "$W/many"

echo "── a machine is lost, its folder too"
mv "$S/m2" "$S/former"
lose m2
until_ok 30 stored 21 && ok "the two others take a message" || ko "no message is taken"
cluster m1 invite > "$S/plain" 2>&1 && ko "a new machine is invited while one is down" || {
  said "$S/plain" "vejas-runtime cluster invite --in-place-of m2" && ok "invite: $(cat "$S/plain" | cut -c1-90)..." || ko "invite: $(cat "$S/plain")"; }
cluster m1 status > "$S/status" 2>&1
said "$S/status" 'Replace m2, if it is lost: `vejas-runtime cluster invite --in-place-of m2`.' && ok "status gives the command too" || ko "status: $(cat "$S/status")"
cluster m1 invite --in-place-of m3 > "$S/plain" 2>&1; said "$S/plain" "m3 is up. If it is to be replaced" && ok "a machine that is up keeps its place" || ko "$(cat "$S/plain")"
# forget_says TEXT NAME: `forget` is refused, and says why
forget_says(){ ! cluster m1 forget "$2" > "$S/forget" 2>&1 && said "$S/forget" "$1" && ok "forget: $(cut -c1-90 "$S/forget")" || ko "forget $2: $(cat "$S/forget")"; }
forget_says "m1 is the machine of this folder" m1
forget_says "m3 is up. If it is to go, there first" m3
# right after a loss the servers may be choosing a leader, and say to ask again
until_ok 30 eval '! cluster m1 forget m7 > "$S/forget" 2>&1 && ! said "$S/forget" "ask again in a few seconds"'
forget_says "the bus knows no machine m7, only m1, m2 and m3" m7
sends 22 40
# with two machines up, the copies of m2 have nowhere to go
until_ok 30 eval '! cluster m1 forget m2 > "$S/forget" 2>&1 && said "$S/forget" "a new machine first"' \
  && ok "forget: $(cut -c1-90 "$S/forget")..." || ko "forget m2: $(cat "$S/forget")"
# it is refused for as long as a copy of the others is late, and says so
later(){ asks_one m1 --in-place-of m2 || { said "$OUT.err" "ask again in a few seconds" || { ko "invite: $(cat "$OUT.err")"; exit 1; }; return 1; }; }
until_ok 60 later || { ko "no invitation for a successor: $(cat "$OUT.err")"; exit 1; }
said "$OUT.out" "The new machine will be m4, in the place of m2: m2 is forgotten once m4 is there." && ok "its successor will be m4" || ko "$(cat "$OUT.out")"
joins m4 127.0.0.5 022 && starts m4 && in_the_cluster 127.0.0.5 m4 m4 "m2 is forgotten: its copies go to m4" || exit 1
all_well m3 "status on m3"
said "$S/status" "m4  127.0.0.5  up" && ! said "$S/status" "m2" && ok "m4 is there, and m2 is not" || ko "$(cat "$S/status")"
sends 41 60; came_out 60 "after the loss"

echo "── the former m2 is started again"
starts former
# the servers may count it, or not, for the streams that it had: `status` says
# which, and what to do
four(){
  cluster m1 status > "$S/status" 2>&1 && { said "$S/status" "4 machines, all up."; return; }
  said "$S/status" "4 machines are up, but some streams wait if one stops." && said "$S/status" "too, which has no copy of" &&
    said "$S/status" 'On m2: `docker compose down`, then `vejas-runtime cluster forget m2` here.'
}
until_ok 60 four && ok "it is one more machine: $(head -1 "$S/status")" || ko "status: $(cat "$S/status")"
sends 61 70
until_ok 30 settled || ko "a message is in hand still"
lose former
forgotten(){ cluster m1 forget m2 > "$S/forget" 2>&1; }
until_ok 60 forgotten && said "$S/forget" "m2 is forgotten." && said "$S/forget" "3 machines, all up." \
  && ok "once it is stopped, forget takes it away" || ko "forget: $(cat "$S/forget")"
all_well m1 "then"
# groups SERVERS WHAT [ACCOUNT]: of each group of the streams and the consumers,
# as each of so many servers has it, WHAT of it, and how many say the same. SYS
# has one, that of the servers themselves
groups(){
  NATS_USER=sys NATS_PASSWORD=$(value sys) nats -s "nats://127.0.0.2:$BUS" --timeout 3s req --raw --replies "$1" '$SYS.REQ.SERVER.PING.RAFTZ' "{\"account\": \"${3:-VEJAS}\"}" 2>/dev/null |
    python3 -I -c 'import json, sys
for line in filter(str.strip, sys.stdin):
    for group in json.loads(line)["data"]["'"${3:-VEJAS}"'"].values(): print('"$2"')' | sort | uniq -c | tr -s ' \n' ' '
}
COUNTS=$(groups 3 'len(group["peers"]) + 1'); [[ "$COUNTS" =~ ^\ [1-9][0-9]*\ 3\ $ ]] && ok "each group of servers counts three of them" || ko "groups, and how many servers they count: $COUNTS"
lose m3
sends 71 80; came_out 80 "after all this, with m3 stopped"
starts m3
all_well m1 "m3 is back"

echo "── an invitation past its time"
ends "$LATE" 1 && said "$LATE_OUT.err" "nobody used the invitation in 1 minute: it is withdrawn" && ok "invite ends by itself: $(cat "$LATE_OUT.err")" || ko "$(cat "$LATE_OUT.out" "$LATE_OUT.err")"
refused "nobody waits for this invitation at 127.0.0.4" "one whose time is over" "$LATE_WORD" --address 127.0.0.6

echo "── two machines of three are lost for good"
holds 80 || ko "the stream holds $(held) messages, not 80"
lose m3; lose m4; rm -rf "$S/m3" "$S/m4"
WAY='If m3 and m4 are lost for good: `vejas-runtime cluster invite --in-place-of m3 --with-its-name`, then the same for m4.'
way(){ cluster m1 status > "$S/status" 2>&1; said "$S/status" "$WAY"; }
until_ok 30 way && ok "status: $(head -1 "$S/status")" || ko "status: $(cat "$S/status")"
forget_says "$WAY" m3
# for some seconds m1 still leads what it led: a machine that comes back by
# then is enough, and m4 gets a successor as any lost machine does
state='group["state"]' STATES=
leads_nothing(){ STATES="$(groups 1 "$state" SYS),$(groups 1 "$state")"; [[ $STATES =~ ^[^,]+,[^,]+$ && $STATES != *LEADER* ]]; }
until_ok 60 leads_nothing && ok "m1 leads nothing by itself:$STATES" || ko "m1 alone, and its groups:$STATES"
# again NAME ADDRESS: a new machine takes the name of a lost one
again(){ invites m1 --in-place-of "$1" --with-its-name && joins "$1" "$2" 022 && starts "$1" && in_the_cluster "$2" "$1" "$1"; }
# whether m3 can read the published versions before m4 has come depends on who
# leads them
RUNS="is ready|$WAITS" again m3 127.0.0.4 || exit 1
said "$OUT.out" "Nothing goes on before m4 has come too" && ok "invite: nothing goes on before m4 has come" || ko "invite said: $(tail -n 5 "$OUT.out")"
again m4 127.0.0.5 || exit 1
all_well m1 "both are there again"
holds 80 && ok "the stream holds the 80 messages" || ko "the stream holds $(held) messages, not 80"
sends 81 90; came_out 90 "after the way back"

echo "── no secret is said"
# everything that a command, a server or a runtime wrote
shown=("$S"/init "$S"/plain "$S"/status "$S"/forget "$S"/*.join "$S"/refused* "$S"/*.out "$S"/*.err "$S"/*.log)
# lines TEXT: how many lines of all this have it
lines(){ cat "${shown[@]}" | grep -cF -e "$1"; }
[ "$(lines "asks to join: it is m4")" = 4 ] && ok "a text that is there is found" || ko "the search finds $(lines "asks to join: it is m4") of 4 lines"
found=0
nowhere(){ [ ${#1} -ge 16 ] && [ "$(lines "$1")" = 0 ] || { ko "$2: ${#1} letters, on $(lines "$1") lines"; found=1; }; }
for name in vejas sys route join; do nowhere "$(value $name)" "the password of $name"; done
for name in VEJAS_TOKEN VEJAS_READ_TOKEN; do nowhere "$(sed -n "s/^$name=//p" "$S/m1/vejas.env")" "$name"; done
for word in "${WORDS[@]}"; do
  # its end alone: the beginning of each is the same
  [ "$(lines "${word: -40}")" = 2 ] || { ko "an invitation is on $(lines "${word: -40}") lines, not on the two that are copied"; found=1; }
done
[ $found = 0 ] && ok "no password and no token in $(cat "${shown[@]}" | wc -l) lines, and each of ${#WORDS[@]} invitations on its two lines alone"
[ -z "$(find "$S"/m[134] -name '.cluster*')" ] && ok "nothing is left of the moves" || ko "left: $(find "$S"/m[134] -name '.cluster*')"

echo
[ $fail = 0 ] && echo "a cluster of three machines is made, and made again: all good" || { echo "FAILED"; exit 1; }
