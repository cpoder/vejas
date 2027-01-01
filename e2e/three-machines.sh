#!/bin/bash
# docs/book/src/guides/three-machines.md, played with containers: three machines
# from nothing, one of them killed, one lost with its folder, then the move from
# one machine that runs. The long commands and the Caddyfile are read from the
# guide itself; a machine is a folder and an address of 127.0.0.0/8 (Linux).
#   docker build -t vejas:ci . && VEJAS_IMAGE=vejas:ci e2e/three-machines.sh
# It needs Docker with Compose, curl, and the ports 4222, 6222 and 8686 free on
# 127.0.0.2 to 127.0.0.6. NATS_IMAGE and PROJECT, which starts the name of all
# it makes, may be set. VEJAS_IMAGE must have bash, as the published one does.
set -uo pipefail
cd "$(dirname "$0")/.."
REPO=$PWD
. e2e/lib.sh
GUIDE=$REPO/docs/book/src/guides/three-machines.md
IMAGE="${VEJAS_IMAGE:-vejas:ci}"
NATS="${NATS_IMAGE:-nats:2.14-alpine}"
PROJECT="${PROJECT:-v3m-e2e}"
unset VEJAS_IMAGE NATS_IMAGE COMPOSE_FILE COMPOSE_PROJECT_NAME NATS_URL VEJAS_TOKEN VEJAS_ROOT

for a in 2 3 4 5 6; do
  for p in 4222 6222 8686; do
    if (exec 3<>"/dev/tcp/127.0.0.$a/$p") 2>/dev/null; then
      echo "port $p is already taken on 127.0.0.$a" >&2; exit 1
    fi
  done
done

S=$(mktemp -d)
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
# is WANT GOT WHAT
is() { [ "$2" = "$1" ] && ok "$3 ($2)" || ko "$3: $2, not $1"; }
stop_here() { ko "$1"; exit 1; }

# the machines made so far: each is a folder of $S, and a project of its own
MADE=()
# on MACHINE COMMAND...: the command, typed in the folder of that machine
on() { local m=$1; shift; (cd "$S/$m" && COMPOSE_PROJECT_NAME="$PROJECT-$m" "$@" </dev/null); }
down() {
  local m
  docker rm -f "$PROJECT-caddy" >/dev/null 2>&1
  docker ps -aq --filter "name=^$PROJECT-invite" | xargs -r docker rm -f >/dev/null 2>&1
  for m in ${MADE[@]+"${MADE[@]}"}; do
    [ -f "$S/$m/compose.yml" ] && on "$m" docker compose down -v -t 5 >/dev/null 2>&1
  done
}
finish() {
  if [ $fail -ne 0 ]; then
    for m in ${MADE[@]+"${MADE[@]}"}; do
      [ -f "$S/$m/compose.yml" ] && { echo "── logs of $m"; on "$m" docker compose logs --tail 30; } >&2
    done
  fi
  down
  rm -rf "$S"
}
trap finish EXIT
trap 'exit 1' INT TERM

# printed WORDS: the first block of the guide that holds WORDS, as printed, with
# this run's images and addresses in the place of the guide's
printed() {
  local block
  block=$(awk -v words="$1" '
    /^ *```/ {
      if (inside) { inside = 0; if (index(block, words)) { printf "%s", block; exit } }
      else { inside = 1; block = ""; match($0, /^ */); indent = RLENGTH }
      next
    }
    inside { block = block substr($0, indent + 1) "\n" }' "$GUIDE")
  [ -n "$block" ] || { echo "the guide has no block with: $1" >&2; return 1; }
  sed "s#ghcr.io/cpoder/vejas-runtime:latest#$IMAGE#g; s#10\.0\.0\.1#127.0.0.2#g; s#10\.0\.0\.2#$ADDRESS2#g; s#10\.0\.0\.3#$ADDRESS3#g" <<<"$block"
}
ADDRESS2=127.0.0.3 ADDRESS3=127.0.0.4
# type_in MACHINE WORDS: that block, typed in the folder of the machine
type_in() {
  local block
  block=$(printed "$2") || return 1
  on "$1" bash -ec "$block"
}

# init MACHINE: the guide's first command, then this run's images in .env
init() {
  local block
  mkdir -p "$S/$1"; MADE+=("$1")
  block=$(printed "cluster init" | sed '/^mkdir /d') || stop_here "no init command in the guide"
  on "$1" bash -ec "$block" > "$S/init.out" 2>&1 || { cat "$S/init.out"; stop_here "cluster init failed"; }
  sed -i "s#^VEJAS_IMAGE=.*#VEJAS_IMAGE=$IMAGE#; s#^NATS_IMAGE=.*#NATS_IMAGE=$NATS#" "$S/$1/.env"
}
up() { on "$1" docker compose up -d >"$S/up.out" 2>&1 || { cat "$S/up.out"; stop_here "$1 did not start"; }; }
# joins NEW ADDRESS FROM [OPTIONS]: invites from FROM, runs the printed line in
# the empty folder NEW, and starts it
joins() {
  local new=$1 address=$2 from=$3 line invite
  shift 3
  mkdir -p "$S/$new"; MADE+=("$new")
  # just after a machine is lost, invite says to ask again in a few seconds
  for _ in $(seq 10); do
    : > "$S/invite.out"
    on "$from" timeout 120 docker compose run --name "$PROJECT-invite-$new" --rm -T cluster invite "$@" > "$S/invite.out" 2>&1 &
    invite=$!
    line=""
    for _ in $(seq 300); do
      line=$(sed -n 's/^ *\(docker run .*\)$/\1/p' "$S/invite.out")
      { [ -n "$line" ] || ! kill -0 "$invite" 2>/dev/null; } && break
      sleep 0.1
    done
    [ -n "$line" ] && break
    wait "$invite"
    matches -F "ask again" < "$S/invite.out" || break
    sleep 3
  done
  [ -n "$line" ] || { cat "$S/invite.out"; stop_here "no line to run on $new"; }
  on "$new" timeout 60 bash -c "$line --address $address" > "$S/join.out" 2>&1 || { cat "$S/join.out" "$S/invite.out"; stop_here "$new did not join"; }
  up "$new"
  wait "$invite" || { cat "$S/invite.out"; stop_here "the invitation of $new did not end well"; }
}
status() { on "$1" docker compose run --rm -T cluster status >"$S/status" 2>&1; }
# well MACHINE WHAT: status ends with 0 within a minute
well() {
  local i
  for i in $(seq 40); do status "$1" && { ok "$2: status ends with 0"; return; }; sleep 1; done
  cat "$S/status"; ko "$2: status does not end with 0"
}
token() { sed -n 's/^VEJAS_TOKEN=//p' "$S/$1/vejas.env" | tail -n1; }
call() { local token=$1; shift; curl -s -m 10 -H "Authorization: Bearer $token" "$@"; }
# post TOKEN ID URL...: posts the message, to the next address while one fails
post() {
  local token=$1 id=$2 url
  shift 2
  for _ in $(seq 30); do
    for url in "$@"; do
      [ "$(call "$token" -o /dev/null -w '%{http_code}' -d "{\"id\":$id}" "$url/api/take")" = 200 ] && return 0
    done
    sleep 1
  done
  ko "message $id was taken by no machine"
}
# bus MACHINE SCRIPT: the script, by the nats command on that machine's bus
bus() {
  docker run --rm --network host --env-file "$S/$1/machine/machine.env" natsio/nats-box:0.20.2 sh -ec "$2" 2>/dev/null
}
# the ids that SUBJECT holds, sorted, one a line
ids() {
  bus "$1" "n=\$(nats stream subjects VEJAS $2 --json | jq '.[\"$2\"] // 0')
    [ \"\$n\" = 0 ] || timeout 20 nats sub $2 --stream VEJAS --all --raw --count=\"\$n\" | jq .id | sort -n"
}
# once MACHINE SUBJECT LAST WHAT: waits for the ids 1 to LAST, each once
once() {
  local got="" want
  want=$(seq "$3")
  for _ in $(seq 40); do
    got=$(ids "$1" "$2")
    [ "$(sort -nu <<<"$got")" = "$want" ] && break
    sleep 1
  done
  [ "$got" = "$want" ] && ok "$4: 1 to $3, each once" ||
    ko "$4: $(grep -c . <<<"$got") messages, $(sort -nu <<<"$got" | grep -c .) ids of $3"
}
# the two flows of every part: one takes a message over HTTP, one does it once
flows() {
  mkdir -p "$1/flows"
  printf '# flow: take\napi "POST /take"\nemit "vx.orders.in", {id: id}\nrespond 200, {taken: id}\n' > "$1/flows/take.vjs"
  printf '# flow: once\nsource "vx.orders.in"\nif not seen(f"o:{id}"):\n    remember f"o:{id}" for "1d"\n    emit "vx.orders.done", {id: id}\nend\n' > "$1/flows/once.vjs"
}

echo "── the first machine"
init m1
flows "$S/m1/workspace"
echo "VEJAS_HOSTS=vejas.example" >> "$S/m1/vejas.env"
up m1
for _ in $(seq 40); do status m1; matches -F "1 machine of 3" < "$S/status" && break; sleep 1; done
matches -F "1 machine of 3" < "$S/status" && ok "status says one machine of three" || { cat "$S/status"; ko "one machine"; }

echo "── the second and the third"
joins m2 127.0.0.3 m1
joins m3 127.0.0.4 m1
well m1 "three machines"
matches -F "3 machines, all up." < "$S/status" && ok "and says so" || { cat "$S/status"; ko "three machines"; }
is "" "$(find "$S/m1" "$S/m2" "$S/m3" -not -user "$(id -u)" | head -n3)" "every file is the user's who ran the commands"
is "600 600 600 600 600 600 600 600 600 600 600 600" \
  "$(stat -c %a "$S"/m{1,2,3}/{vejas.env,cluster.json,machine/nats.conf,machine/machine.env} | tr '\n' ' ' | sed 's/ $//')" \
  "the files with secrets are their owner's alone"
TOKEN=$(token m1)
ALL=(http://127.0.0.2:8686 http://127.0.0.3:8686 http://127.0.0.4:8686)

echo "── one address"
printed "reverse_proxy" | sed 's#^:80 {#{\n\tadmin off\n}\n:8686 {\n\tbind 127.0.0.6#' > "$S/Caddyfile"
docker run -d --name "$PROJECT-caddy" --network host -v "$S/Caddyfile:/etc/caddy/Caddyfile:ro" caddy:2.11.9-alpine >/dev/null ||
  stop_here "Caddy did not start"
through() { call "$TOKEN" -o /dev/null -w '%{http_code}' -H 'Host: vejas.example' -d '{"id":1}' http://127.0.0.6:8686/api/take; }
for _ in $(seq 40); do [ "$(through)" = 200 ] && break; sleep 0.5; done
is 200 "$(through)" "a request through Caddy, by the name in VEJAS_HOSTS"

echo "── change a flow"
for m in m1 m2 m3; do printf '# flow: ping\napi "GET /ping"\nrespond 200, {ok: true}\n' > "$S/$m/workspace/flows/ping.vjs"; done
type_in m1 "/reload" >/dev/null && ok "the printed loop" || ko "the printed loop failed"
for url in "${ALL[@]}"; do is '{"ok":true}' "$(call "$TOKEN" "$url/api/ping")" "$url runs the new flow"; done

echo "── change a setting"
echo "VEJAS_API_TITLE=Orders" >> "$S/m2/vejas.env"
up m2
well m2 "m2 with its new setting"

echo "── a machine is killed, then started again"
for i in $(seq 2 10); do post "$TOKEN" "$i" "${ALL[$((i % 3))]}" "${ALL[$(((i + 1) % 3))]}"; done
on m3 docker compose kill >/dev/null 2>&1
for i in $(seq 11 30); do post "$TOKEN" "$i" "${ALL[$((i % 3))]}" "${ALL[$(((i + 1) % 3))]}" "${ALL[$(((i + 2) % 3))]}"; done
status m1; is 1 "$?" "status while m3 is gone ends with"
up m3
well m1 "m3 is back"
for i in $(seq 31 36); do post "$TOKEN" "$i" "${ALL[$((i % 3))]}" "${ALL[$(((i + 1) % 3))]}"; done
once m1 vx.orders.done 36 "posted through the three addresses"

echo "── a machine is lost with its folder"
on m2 docker compose kill >/dev/null 2>&1
on m2 docker compose rm -f >/dev/null 2>&1
mv "$S/m2" "$S/former-m2"
LEFT=(http://127.0.0.2:8686 http://127.0.0.4:8686)
for i in $(seq 37 45); do post "$TOKEN" "$i" "${LEFT[@]}"; done
joins m4 127.0.0.5 m1 --in-place-of m2
well m1 "m4 in the place of m2"
matches -F "m4" < "$S/status" && ok "the new machine is m4" || { cat "$S/status"; ko "no m4"; }
post "$TOKEN" 46 http://127.0.0.5:8686
once m1 vx.orders.done 46 "with the machine that took its place"

echo "── the lost machine is started again"
mv "$S/former-m2" "$S/m2"
up m2
for _ in $(seq 40); do status m1; matches -E '^ +m2 ' < "$S/status" && break; sleep 1; done
matches -E '^ +m2 ' < "$S/status" && ok "it is one machine more" || { cat "$S/status"; ko "m2 is not seen"; }
on m2 docker compose down -t 15 >/dev/null 2>&1
forgot=1
for _ in $(seq 20); do type_in m1 "cluster forget" > "$S/forget.out" 2>&1 && { forgot=0; break; }; sleep 2; done
[ $forgot = 0 ] && ok "cluster forget takes it away" || { cat "$S/forget.out"; ko "cluster forget"; }
well m1 "without it"
matches -E '^ +m2 ' < "$S/status" && { cat "$S/status"; ko "m2 is still counted"; } || ok "m2 is no longer counted"
down
MADE=()
rm -rf "$S"/m[1-4] "$S/invite.out"

echo "── from one machine that runs"
# the former machine: its bus published to no one, its runtime on 127.0.0.6
mkdir -p "$S/old/root/detects"; MADE+=(old)
flows "$S/old/root"
cat > "$S/old/root/detects/pair.vpl" <<'EOF'
connector Bus = nats (
    url: "the bus is NATS_URL"
)

event A:
    id: int

event B:
    id: int

stream As = A
    .from(Bus, topic: "vx.pair.a")

stream Bs = B
    .from(Bus, topic: "vx.pair.b")

stream Pair = A as a
    -> B where id == a.id as b
    .within(1h)
    .partition_by(id)
    .emit(rule: "pair", id: a.id)
    .to(Bus, topic: "vx.alerts.pair")
EOF
cat > "$S/old/compose.yml" <<EOF
services:
  nats:
    image: $NATS
    command: ["-js", "-sd", "/data"]
    volumes: ["bus:/data"]
  vejas:
    image: $IMAGE
    init: true
    command: ["vejas-runtime"]
    environment:
      NATS_URL: nats://nats:4222
      VEJAS_ROOT: /root-of-vejas
      VEJAS_HTTP_ADDR: 0.0.0.0:8686
      VEJAS_HOSTS: 127.0.0.6
      VEJAS_TOKEN: the-token-of-one-machine
    volumes: ["./root:/root-of-vejas"]
    ports: ["127.0.0.6:8686:8686"]
    depends_on: [nats]
volumes:
  bus:
EOF
up old
OLD_TOKEN=the-token-of-one-machine
pair() { call "$OLD_TOKEN" -o /dev/null -w '%{http_code}' "$@"; }
for _ in $(seq 60); do [ "$(pair http://127.0.0.6:8686/readyz)" = 200 ] && break; sleep 0.5; done
for i in $(seq 1 10); do post "$OLD_TOKEN" "$i" http://127.0.0.6:8686; done
# old_bus SCRIPT: by the nats command beside the former bus
old_bus() { docker run --rm --network "container:$(on old docker compose ps -q nats)" natsio/nats-box:0.20.2 sh -ec "$1"; }
old_bus 'for i in 1 2 3; do nats pub vx.pair.a "{\"id\":$i}" --jetstream; done' >/dev/null 2>&1 || ko "the first events of the rule"
done_there=0
for _ in $(seq 40); do
  # shellcheck disable=SC2016
  done_there=$(old_bus 'nats stream subjects VEJAS vx.orders.done --json | jq ".[\"vx.orders.done\"] // 0"' 2>/dev/null)
  [ "$done_there" = 10 ] && break; sleep 0.5
done
is 10 "$done_there" "messages done on the former machine"

echo "── the cluster beside it, with nothing in workspace/"
init m1
echo "VEJAS_TOKEN=$OLD_TOKEN" >> "$S/m1/vejas.env"
up m1
joins m2 127.0.0.3 m1

on old docker compose stop vejas >/dev/null 2>&1
# what a producer stores on the bus once Vejas is stopped
old_bus 'for i in 11 12 13; do nats pub vx.orders.in "{\"id\":$i}" --jetstream; done' >/dev/null 2>&1 || ko "the waiting messages"
type_in old "account backup" > "$S/backup.out" 2>&1 || { cat "$S/backup.out"; stop_here "the printed backup failed"; }
ok "the bus is saved"
cp -r "$S/old/backup" "$S/m1/backup"
# the former machine is the third
on old docker compose down >/dev/null 2>&1
joins m3 127.0.0.6 m1
well m1 "the third on the former machine's address"
for m in m1 m2 m3; do on "$m" docker compose stop vejas >/dev/null 2>&1 || ko "$m did not stop"; done
type_in m1 "stream restore" > "$S/restore.out" 2>&1 || { cat "$S/restore.out"; stop_here "the printed restore failed"; }
ok "the streams are put back"
for m in m1 m2 m3; do cp -r "$S/old/root/flows" "$S/old/root/detects" "$S/$m/workspace/"; done
for m in m1 m2 m3; do up "$m"; done
well m1 "after the move"
NEW=(http://127.0.0.2:8686 http://127.0.0.3:8686 http://127.0.0.6:8686)
# sent again: remembered, so not done again
for i in 8 9 10; do post "$OLD_TOKEN" "$i" "${NEW[$((i % 3))]}" "${NEW[$(((i + 1) % 3))]}"; done
for i in 14 15 16; do post "$OLD_TOKEN" "$i" "${NEW[$((i % 3))]}" "${NEW[$(((i + 1) % 3))]}"; done
once m1 vx.orders.done 16 "before, during and after the move"
bus m1 'for i in 1 2 3; do nats pub vx.pair.b "{\"id\":$i}" --jetstream; done' >/dev/null || ko "the second events of the rule"
once m1 vx.alerts.pair 3 "alerts of the rule that saw the first event before the move"

[ $fail -eq 0 ] && echo "THREE MACHINES HOLD" || echo "THREE MACHINES REGRESSION — do not ship"
exit $fail
