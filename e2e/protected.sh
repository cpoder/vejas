#!/bin/bash
# The protected deployment (examples/protected), started from a copy of those
# very files, with a name under .localhost and Caddy's own certificates. One row
# for each thing docs/book/src/guides/protected-deployment.md says it does, with
# the guide's commands.
#   VEJAS_IMAGE=vejas:ci e2e/protected.sh
# VEJAS_IMAGE is the runtime's image (the compose file's when empty),
# HTTPS_PORT, HTTP_PORT and COMPOSE_PROJECT_NAME may be set, PROTECTED_OVERRIDE
# is one more compose file.
set -uo pipefail
cd "$(dirname "$0")/.."
REPO=$PWD
. e2e/lib.sh
HTTPS_PORT="${HTTPS_PORT:-8743}"; HTTP_PORT="${HTTP_PORT:-8780}"
ports_free "$HTTPS_PORT" "$HTTP_PORT" || exit 1

unset VEJAS_SITE VEJAS_ADMIN_ADDRESSES VEJAS_TOKEN VEJAS_READ_TOKEN BUS_USER BUS_PASSWORD BUS_KEY \
  VEJAS_TLS VEJAS_BIND VEJAS_HTTPS_PORT VEJAS_HTTP_PORT COMPOSE_FILE
IMAGE="${VEJAS_IMAGE:-}"; unset VEJAS_IMAGE
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-vejas-protected-e2e}"
FILES=docker-compose.yml
[ -n "${PROTECTED_OVERRIDE:-}" ] && FILES="$FILES:$PROTECTED_OVERRIDE"
export COMPOSE_FILE=$FILES

S=$(mktemp -d)
D=$S/vejas
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
# is WANT GOT WHAT
is() { [ "$2" = "$1" ] && ok "$3 ($2)" || ko "$3: $2, not $1"; }
# gives the folders a user 10001 wrote in back to this one, so they can go
give_back() {
  docker run --rm --network none -v "$D:/d" --entrypoint chown caddy:2.11.9-alpine -R "$(id -u):$(id -g)" /d
}
finish() {
  [ $fail -eq 0 ] || (cd "$D" && docker compose logs --tail 30) >&2
  (cd "$D" 2>/dev/null && docker compose down -v >/dev/null 2>&1 && give_back)
  rm -rf "$S"
}
trap finish EXIT

# ── the guide's five commands, with this machine's name and ports
cp -r "$REPO/examples/protected" "$D" && cd "$D"
install -m 600 .env.example .env
sed -i "s/^VEJAS_SITE=.*/VEJAS_SITE=vejas.localhost/; s/^BUS_USER=.*/BUS_USER=vejas/" .env
for n in VEJAS_TOKEN VEJAS_READ_TOKEN BUS_PASSWORD BUS_KEY; do sed -i "s/^$n=.*/$n=k$(openssl rand -hex 32)/" .env; done
# what only this run changes
sed -i "s/^VEJAS_TLS=.*/VEJAS_TLS=tls internal/; s/^VEJAS_BIND=.*/VEJAS_BIND=127.0.0.1/;
  s/^VEJAS_HTTPS_PORT=.*/VEJAS_HTTPS_PORT=$HTTPS_PORT/; s/^VEJAS_HTTP_PORT=.*/VEJAS_HTTP_PORT=$HTTP_PORT/;
  s|^VEJAS_IMAGE=.*|VEJAS_IMAGE=$IMAGE|" .env

echo "── a start with a value missing"
sed 's/^BUS_KEY=.*/BUS_KEY=/' .env > "$S/no-key.env"
if out=$(docker compose --env-file "$S/no-key.env" config -q 2>&1); then ko "an empty BUS_KEY is taken"; else
  matches -F "set BUS_KEY in .env" <<< "$out" && ok "an empty BUS_KEY stops the start" || ko "stopped, saying: $out"
fi

sed 's/^VEJAS_BIND=.*/VEJAS_BIND=/' .env > "$S/open.env"
is "0.0.0.0 0.0.0.0" "$(docker compose --env-file "$S/open.env" config | grep host_ip | awk '{print $2}' | tr '\n' ' ' | sed 's/ $//')" "published on IPv4 only, unless VEJAS_BIND says otherwise"

docker compose up -d --wait || { ko "the deployment did not come up"; exit 1; }
ok "up, the runtime healthy"

value() { sed -n "s/^$1=//p" .env; }
READ=$(value VEJAS_READ_TOKEN); WRITE=$(value VEJAS_TOKEN)
SITE=https://vejas.localhost:$HTTPS_PORT
curl() { command curl -s -m 10 --cacert "$S/root.crt" --resolve "vejas.localhost:$HTTPS_PORT:127.0.0.1" "$@"; }
code() { curl -o /dev/null -w '%{http_code}' "$@"; }
certificate() {
  for _ in $(seq 100); do
    docker compose cp caddy:/data/caddy/pki/authorities/local/root.crt "$S/root.crt" >/dev/null 2>&1 &&
      curl -o /dev/null "$SITE/healthz" && return 0
    sleep 0.2
  done
  ko "no answer over HTTPS"; exit 1
}
certificate
# lists the address this machine's requests come from, as a reader lists theirs
list_me() {
  local mine
  mine=$(docker network inspect "${COMPOSE_PROJECT_NAME}_edge" -f '{{range .IPAM.Config}}{{.Gateway}}{{end}}')
  sed -i "s#^VEJAS_ADMIN_ADDRESSES=.*#VEJAS_ADMIN_ADDRESSES=$mine#" .env
  docker compose up -d --wait >/dev/null 2>&1 || ko "not up with the address listed"
  certificate
}

echo "── HTTPS, and nothing but Caddy published"
is "308" "$(command curl -s -m 10 -o /dev/null -w '%{http_code}' -H 'Host: vejas.localhost' "http://127.0.0.1:$HTTP_PORT/")" "HTTP is redirected"
published=$(docker compose ps --format '{{.Service}} {{.Ports}}' | grep -F -e '->' | cut -d' ' -f1 | sort -u | tr '\n' ' ')
is "caddy " "$published" "the services that publish a port"
BUS=$(docker compose exec -T nats hostname -i)
if docker compose exec -T caddy nc -w 3 "$BUS" 4222 </dev/null >/dev/null 2>&1; then
  ko "from the edge network the bus answers"
else
  ok "from the edge network nothing answers on 4222"
fi
said=$(docker compose exec -T vejas bash -c 'exec 3<>/dev/tcp/nats/4222; head -n1 <&3 >/dev/null; printf "CONNECT {}\r\nPING\r\n" >&3; timeout 5 head -n1 <&3')
matches -F "Authorization Violation" <<< "$said" && ok "the bus refuses a client without the password" || ko "without the password the bus said: $said"

echo "── from an address that is not listed"
is 200 "$(code "$SITE/healthz")" "/healthz without a token"
is 401 "$(code "$SITE/api/status")" "an API flow without a token"
is 200 "$(code -H "Authorization: Bearer $READ" "$SITE/api/status")" "an API flow with the read token"
is 200 "$(code -H "Authorization: Bearer $READ" "$SITE/api/openapi.json")" "/api/openapi.json with the read token"
for path in / /panel /topology /mcp; do
  is 404 "$(code -H "Authorization: Bearer $WRITE" "$SITE$path")" "$path, with VEJAS_TOKEN"
done
is 404 "$(code -X POST -H "Authorization: Bearer $WRITE" "$SITE/reload")" "POST /reload, with VEJAS_TOKEN"
is 404 "$(code --path-as-is -H "Authorization: Bearer $WRITE" "$SITE/api/../topology")" "/api/../topology"

echo "── a webhook"
WORD=quetzalcoatlus
is 202 "$(code -d "{\"id\":\"o1\",\"email\":\"$WORD@example.test\"}" "$SITE/ingest/shop.orders")" "posted to /ingest/shop.orders"
is 403 "$(code -d '{"id":"axolotl"}' "$SITE/ingest/billing.orders")" "posted to a suffix that ALLOW does not list"

echo "── from a listed address"
list_me
is 200 "$(code "$SITE/")" "the panel's page"
is 401 "$(code "$SITE/topology")" "a read without a token"
is 200 "$(code -H "Authorization: Bearer $READ" "$SITE/topology")" "a read with the read token"
is 401 "$(code -X POST -H "Authorization: Bearer $READ" "$SITE/reload")" "a write with the read token"
is 200 "$(code -X POST -H "Authorization: Bearer $WRITE" "$SITE/reload")" "a write with VEJAS_TOKEN"

# the trace of the webhook's message, as the flow left it
trace_of_the_order() {
  curl -H "Authorization: Bearer $READ" "$SITE/traces?search=vx.erp.orders" | grep -o '"trace_id":"[0-9a-f]*"' | head -n1 | cut -d'"' -f4
}
id=""
for _ in $(seq 50); do id=$(trace_of_the_order); [ -n "$id" ] && break; sleep 0.2; done
[ -n "$id" ] && ok "the flow ran and emitted vx.erp.orders" || ko "no trace of the flow's emit"
holds_word() { curl -H "Authorization: Bearer $READ" "$SITE/traces/$id" | matches -i -F "$WORD"; }
holds_word && ok "the bus holds the payload" || ko "the trace does not show the payload"
code -H "X-Approval-Token: ptarmigan-ptarmigan" "$SITE/proposals" >/dev/null
mine=$(sed -n 's/^VEJAS_ADMIN_ADDRESSES=//p' .env)
docker compose logs caddy | grep -o '"remote_ip":"[^"]*"' | sort -u | matches -F "\"$mine\"" && ok "Caddy's log gives the caller's address" || ko "no $mine in Caddy's log"
docker compose logs caddy | matches -F '"uri":"/proposals"' && ok "and each request" || ko "the request is not logged"
docker compose logs caddy | matches -F ptarmigan && ko "a header is in Caddy's log" || ok "and no header"

curl -H "Authorization: Bearer $READ" "$SITE/events" > "$S/events"
matches -F "vx.shop.orders" < "$S/events" && ok "the bus's messages show the webhook" || ko "no webhook in /events"
matches -F axolotl < "$S/events" && ko "the refused request is on the bus" || ok "and nothing of the refused one"

echo "── the runtime's process"
of_runtime=$(docker compose exec -T vejas bash -c 'for p in /proc/[0-9]*; do grep -qx "Name:.vejas-runtime" $p/status && grep -E "^(Uid|CapEff|CapBnd|NoNewPrivs):" $p/status; done' | tr -s '\t' ' ')
is "Uid: 10001 10001 10001 10001" "$(grep '^Uid' <<< "$of_runtime")" "not root"
is "CapEff: 0000000000000000" "$(grep '^CapEff' <<< "$of_runtime")" "no capability"
is "CapBnd: 0000000000000000" "$(grep '^CapBnd' <<< "$of_runtime")" "none to be had"
is "NoNewPrivs: 1" "$(grep '^NoNewPrivs' <<< "$of_runtime")" "cannot gain any"
for f in /usr/x /workspace/x /workspace/flows/x; do
  said=$(docker compose exec -T vejas touch "$f" 2>&1)
  matches -F "Read-only file system" <<< "$said" && ok "cannot write $f" || ko "touch $f: $said"
done
docker compose exec -T vejas touch /tmp/x && ok "writes in /tmp" || ko "cannot write in /tmp"
is "1073741824 1024" "$(docker inspect -f '{{.HostConfig.Memory}} {{.HostConfig.PidsLimit}}' "$(docker compose ps -q vejas)")" "memory and processes are bounded"

echo "── the other two containers"
# confined SERVICE CAPABILITIES FOLDER...: what its first process holds, and that it writes in these folders and not in its image
confined() {
  local service=$1 caps=$2 said folder; shift 2
  is "CapEff: $caps" "$(docker compose exec -T "$service" grep '^CapEff' /proc/1/status | tr -s '\t' ' ')" "$service: its capabilities"
  said=$(docker compose exec -T "$service" touch /usr/x 2>&1)
  matches -F "Read-only file system" <<< "$said" && ok "$service: cannot write /usr/x" || ko "$service, touch /usr/x: $said"
  for folder in "$@"; do
    docker compose exec -T "$service" touch "$folder/x" && ok "$service: writes in $folder" || ko "$service cannot write in $folder"
  done
}
confined nats 0000000000000000 /data
confined caddy 0000000000000400 /data /config

echo "── on the disk and in the logs"
[ "$(docker compose exec -T nats sh -c 'find /data -type f -size +0 | wc -l')" -gt 0 ] && ok "the bus has files" || ko "the bus has no file"
said=$(docker compose exec -T nats sh -c "grep -ril $WORD /data; echo grep \$?")
is "grep 1" "$said" "the payload's word is in none of them"
docker compose logs > "$S/logs" 2>&1
matches -F "Server is ready" < "$S/logs" && ok "the logs are read" || ko "no logs"
for n in VEJAS_TOKEN VEJAS_READ_TOKEN BUS_PASSWORD BUS_KEY; do
  matches -F "$(value $n)" < "$S/logs" && ko "$n is in the logs" || ok "$n is not in the logs"
done

echo "── down, then up"
docker compose down >/dev/null 2>&1
docker compose up -d --wait >/dev/null 2>&1 || { ko "not up again"; exit 1; }
list_me
holds_word && ok "what the bus held is there" || ko "the trace is gone"

echo "── new values"
for name in VEJAS_TOKEN VEJAS_READ_TOKEN BUS_PASSWORD; do
  sed -i "s/^$name=.*/$name=k$(openssl rand -hex 32)/" .env
done
docker compose up -d --wait >/dev/null 2>&1 || { ko "not up with new values"; exit 1; }
certificate
is 401 "$(code -H "Authorization: Bearer $READ" "$SITE/topology")" "the old read token"
is 401 "$(code -X POST -H "Authorization: Bearer $WRITE" "$SITE/reload")" "the old write token"
READ=$(value VEJAS_READ_TOKEN); WRITE=$(value VEJAS_TOKEN)
is 200 "$(code -H "Authorization: Bearer $READ" "$SITE/topology")" "the new read token"
is 200 "$(code -X POST -H "Authorization: Bearer $WRITE" "$SITE/reload")" "the new write token"
holds_word && ok "with the new password the bus gives what it held" || ko "the trace is gone with the new password"

# post PATH BODY: the status, the answer in $S/answer
post() { curl -o "$S/answer" -w '%{http_code}' -H "Authorization: Bearer $WRITE" -d "$2" "$SITE$1"; }
NEW_FLOW='{"path":"flows/status.vjs","content":"api \"GET /status\"\nrespond 200, {ok: false}\n"}'
SET='{"ref":"slack/webhook","value":"walrus-walrus"}'

echo "── a secrets file, read-only"
mkdir secrets
echo '{"slack/webhook":"narwhal-narwhal"}' > secrets/secrets.json
chmod 600 secrets/secrets.json
printf 'source "vx.never"\nk = secret("slack/webhook")\n' > flows/uses.vjs
# the guide's override file
cat > docker-compose.override.yml <<'EOF'
services:
  vejas:
    environment:
      VEJAS_SECRETS_FILE: /secrets/secrets.json
    volumes:
      - ./secrets:/secrets:ro
EOF
export COMPOSE_FILE="$FILES:docker-compose.override.yml"
docker run --rm --network none -v "$D:/d" --entrypoint chown caddy:2.11.9-alpine -R 10001:10001 /d/secrets
docker compose up -d --wait >/dev/null 2>&1 || { ko "not up with a secrets file"; exit 1; }
certificate
curl -H "Authorization: Bearer $READ" "$SITE/secrets" > "$S/answer"
matches -E '"ref":"slack/webhook"[^}]*"status":"ok"' < "$S/answer" &&
  ok "the runtime reads the file" || ko "the secret is not read: $(head -c 300 "$S/answer")"
is 422 "$(post /secrets/set "$SET")" "a secret set through the runtime is refused"

echo "── folders the runtime writes in"
sed -i 's#:/workspace/flows:ro#:/workspace/flows#; s#:/workspace/connectors:ro#:/workspace/connectors#' docker-compose.yml
sed -i 's#:/secrets:ro#:/secrets#' docker-compose.override.yml
# the guide: sudo chown -R 10001:10001 flows connectors secrets
docker run --rm --network none -v "$D:/d" --entrypoint chown caddy:2.11.9-alpine -R 10001:10001 /d/flows /d/connectors /d/secrets
docker compose up -d --wait >/dev/null 2>&1 || { ko "not up with writable folders"; exit 1; }
certificate
is 200 "$(post /secrets/set "$SET")" "a secret is set"
is 200 "$(post /file/set "$NEW_FLOW")" "a flow is written"
is '{"ok":false}' "$(curl -H "Authorization: Bearer $READ" "$SITE/api/status")" "and it runs"
docker compose logs 2>&1 | matches -F "walrus-walrus" && ko "the secret is in the logs" || ok "the secret is not in the logs"

[ $fail -eq 0 ] && echo "PROTECTED DEPLOYMENT HOLDS" || echo "PROTECTED DEPLOYMENT REGRESSION — do not ship"
exit $fail
