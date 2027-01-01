#!/bin/bash
# A flow calls a PostgreSQL database through a declared service
# (`driver "sql-rpc"`, ADR-0055).
#
#   PGPORT=5432 PGPASSWORD=… PG_CONTAINER=pg e2e/sql.sh
#   BIN=path/to/vejas-runtime e2e/sql.sh     (core/target/debug by default)
#
# It needs nats-server, the nats CLI, curl, python3, docker, and a PostgreSQL
# in a container of its own: PGHOST and PGPORT say where the runtime reaches
# it, PGUSER and PGPASSWORD are a superuser's, PG_CONTAINER is its name, for
# psql (run inside it) and for the stops. It restarts and freezes that
# container, turns TLS on in its server and off again, and makes the databases
# shop and vejas_e2e_sql and the roles vejas, e2e_writer, e2e_pool and
# e2e_turner: it drops those that it made before, and stops when somebody else
# made one.
# It binds NATS_PORT (28411) and HTTP_PORT (28412), and NOWHERE_PORT (28413)
# must have nothing listening. What it shows:
#   - every block of the guide (docs/book/src/guides/databases.md), played in
#     the order of the page on an empty database, answers letter for letter
#     what the page prints, the server's version aside;
#   - a flow on the bus writes each message once while the server is
#     restarted, while it is frozen for longer than TIMEOUT_MS and while the
#     runtime is killed between a commit and the acknowledgement: every
#     message is one row, no letter is dead, each has its result on the bus;
#   - while its role has another password than the one that it gives, a flow
#     holds its messages, and writes them once the secret is changed;
#   - an api caller meanwhile gets 502 or 504 with a reason within the call's
#     time, and 200 at the next call once the server is back;
#   - twenty calls at once with CONNECTIONS_MAX = 2 are all answered over two
#     connections, which are closed once idle;
#   - a value that reads like SQL is stored as it is;
#   - a wrong password, a missing database and a server that is not there are
#     said with their reason, and neither a password nor a database's address
#     is in the log, the answers or the trace record;
#   - a call is over TLS unless the declaration says otherwise, to a server
#     whose certificate the authority of CA signed, and to no other;
#   - a tool's call is made once a person has approved it, once, and what the
#     database refuses is told as refused.
set -euo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-$PWD/core/target/debug/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
PGHOST="${PGHOST:-127.0.0.1}"; PGPORT="${PGPORT:-5432}"; PGUSER="${PGUSER:-postgres}"
: "${PGPASSWORD:?the superuser\'s password}" "${PG_CONTAINER:?the name of the server\'s container}"
NP_PORT="${NATS_PORT:-28411}"; HP="${HTTP_PORT:-28412}"; NOWHERE="${NOWHERE_PORT:-28413}"
NURL=nats://127.0.0.1:$NP_PORT; H=http://127.0.0.1:$HP
PAGE=docs/book/src/guides/databases.md
GUIDE_DB=shop         # the database that the page's declarations name
DB=vejas_e2e_sql
ports_free "$NP_PORT" "$HP" "$NOWHERE" || exit 1

S=$(mktemp -d); R=$S/root
mkdir -p "$R/flows" "$R/services" "$S/bus"
RT=""; NP=""; SUBS=""; SAMPLER=""; FROZEN=""; fail=0
ok(){ echo "✓ $1"; }
ko(){ echo "✗ $1"; fail=1; }

# psql in the server's container, as the superuser
sql(){ docker exec -i "$PG_CONTAINER" psql -X -U "$PGUSER" -d "$1" -v ON_ERROR_STOP=1 -qAt -c "$2" < /dev/null; }
# a signal to every process of the container but its first. One of the health
# check that is being started can refuse it: the others have it, the command
# fails, and it is sent again
signal_all(){
  for _ in $(seq 9); do docker exec "$PG_CONTAINER" sh -c "kill -$1 -1" 2> /dev/null && return; sleep 0.1; done
  docker exec "$PG_CONTAINER" sh -c "kill -$1 -1"
}
# one from outside reaches the first process alone, whose children would go on
# serving
freeze(){
  FROZEN=1
  docker kill -s STOP "$PG_CONTAINER" > /dev/null
  signal_all STOP
}
thaw(){
  signal_all CONT
  docker kill -s CONT "$PG_CONTAINER" > /dev/null
  FROZEN=""
}
cleanup(){
  [ -z "$FROZEN" ] || thaw || true
  kill $RT $NP $SUBS $SAMPLER 2>/dev/null || true
  wait $RT $NP $SUBS $SAMPLER 2>/dev/null || true
  rm -rf "$S"
}
trap cleanup EXIT

# wait_for SECONDS CMD...: until CMD succeeds, or SECONDS have passed
wait_for(){
  local until=$(($(now_ms) + $1 * 1000)); shift
  while ! "$@" > /dev/null 2>&1; do
    [ "$(now_ms)" -lt "$until" ] || return 1
    sleep 0.1
  done
}
server_up(){ sql postgres 'select 1'; }
wait_for 60 server_up || { echo "no server in the container $PG_CONTAINER" >&2; exit 1; }
VERSION=$(sql postgres 'show server_version' | cut -d' ' -f1)

# ---- the databases, the roles, the declarations -------------------------

# what this script makes says so: nothing else of that name is touched
MADE='made by e2e/sql.sh'
# own KIND NAME CATALOG COLUMN: NAME is not there, or is of this script
own(){
  local by
  by=$(sql postgres "select coalesce(shobj_description(oid, '$3'), 'somebody else') from $3 where $4 = '$2'")
  [ -z "$by" ] || [ "$by" = "$MADE" ] \
    || { echo "the server has a $1 $2 that this script did not make: give it a server of its own" >&2; exit 1; }
}
for d in $GUIDE_DB $DB; do own database $d pg_database datname; done
for r in vejas e2e_writer e2e_pool e2e_turner; do own role $r pg_authid rolname; done
for d in $GUIDE_DB $DB; do sql postgres "drop database if exists $d with (force)"; done
for r in vejas e2e_writer e2e_pool e2e_turner; do sql postgres "drop role if exists $r"; done
for d in $GUIDE_DB $DB; do
  sql postgres "create database $d"
  sql postgres "comment on database $d is '$MADE'"
done

# the page's statements, and its declarations as the page says to write them
# for a database on this machine without TLS
python3 - "$PAGE" "$S" "$R" "postgres://$PGHOST:$PGPORT/$GUIDE_DB" <<'PY'
import re, sys
page, out, root, url = sys.argv[1:]
book = open(page, encoding="utf-8").read()
statements = re.findall(r"^```sql\n(.*?)^```", book, re.M | re.S)
open(out + "/guide.sql", "w", encoding="utf-8").write("".join(statements))
for block in re.findall(r"^```(?:vjs)?\n(# (?:flow|service): .*?)^```", book, re.M | re.S):
    kind, name = re.match(r"# (\w+): (\w+)", block).groups()
    block = block.replace("postgres://db.example:5432/shop", url)
    block = block.replace('USERNAME = "vejas"\n', 'USERNAME = "vejas"\nTLS = false\n')
    open(f"{root}/{kind}s/{name}.vjs", "w", encoding="utf-8").write(block)
PY
docker exec -i "$PG_CONTAINER" psql -X -U "$PGUSER" -d $GUIDE_DB -v ON_ERROR_STOP=1 -q < "$S/guide.sql"

RIGHT="right-e2e-$$-Zq7"; WRONG="wrong-e2e-$$-Xv3"; PERSON="person-e2e-$$-Lk5"
FIRST="first-e2e-$$-Mj2"; SECOND="second-e2e-$$-Wd8"
sql $DB "create table orders (id text primary key, v text);
  create table pool_calls (n int);
  create role e2e_writer login password '$RIGHT';
  create role e2e_pool login password '$RIGHT';
  create role e2e_turner login password '$FIRST';
  grant select, insert on orders to e2e_writer, e2e_turner;
  grant insert on pool_calls to e2e_pool"
for r in vejas e2e_writer e2e_pool e2e_turner; do sql postgres "comment on role $r is '$MADE'"; done

# service NAME URL USERNAME SECRET LINE...
service(){
  local name=$1 url=$2 user=$3 secret=$4; shift 4
  {
    printf 'driver "sql-rpc"\nURL = "%s"\nUSERNAME = "%s"\nPASSWORD = secret("%s")\nTLS = false\n' "$url" "$user" "$secret"
    printf '%s\n' "$@"
  } > "$R/services/$name.vjs"
}
flow(){ cat > "$R/flows/$1.vjs"; }
AT="postgres://$PGHOST:$PGPORT"
HOLD=('TIMEOUT_MS = 1500' 'ATTEMPTS = 2' 'DELAY_MS = 200' 'PROBE_MAX_MS = 500')
service e2e_keep $AT/$DB e2e_writer e2e/right "${HOLD[@]}" \
  'SQL = "insert into orders (id, v) values ({id}, {v}) on conflict (id) do nothing"'
service e2e_turn $AT/$DB e2e_turner e2e/turn "${HOLD[@]}" \
  'SQL = "insert into orders (id, v) values ({id}, {v}) on conflict (id) do nothing"'
service e2e_linger $AT/$DB e2e_writer e2e/right 'TIMEOUT_MS = 5000' 'DELAY_MS = 200' 'PROBE_MAX_MS = 500' \
  'READS = true' 'SQL = "select pg_sleep({secs}::float8)"'
service e2e_read $AT/$DB e2e_writer e2e/right 'TIMEOUT_MS = 1500' 'READS = true' \
  'SQL = "select id, v from orders where id = {id}"'
service e2e_pool $AT/$DB e2e_pool e2e/right 'CONNECTIONS_MAX = 2' \
  'SQL = "insert into pool_calls select {n}::int from pg_sleep(0.2)"'
service e2e_login $AT/$DB e2e_writer e2e/wrong 'SQL = "select 1 as one"'
service e2e_database $AT/e2e_no_such_database e2e_writer e2e/right 'SQL = "select 1 as one"'
service e2e_nowhere postgres://127.0.0.1:$NOWHERE/$DB e2e_writer e2e/right 'SQL = "select 1 as one"'
service e2e_insert $AT/$DB e2e_writer e2e/right 'SQL = "insert into orders (id, v) values ({id}, {v})"'
# two over TLS, as a service is that does not say TLS = false
OVER='SQL = "select ssl, version from pg_stat_ssl where pid = pg_backend_pid()"'
service e2e_tls $AT/$DB e2e_writer e2e/right 'READS = true' "$OVER" "CA = \"$PWD/core/src/tests/tls/ca.pem\""
service e2e_stranger $AT/$DB e2e_writer e2e/right 'READS = true' "$OVER"
sed -i '/^TLS = false$/d' "$R/services/e2e_tls.vjs" "$R/services/e2e_stranger.vjs"

flow e2e_keeps <<'V'
# flow: e2e_keeps
source "vx.sqle2e.in"

invoke e2e_keep(id: id, v: v)
invoke e2e_linger(secs: secs)
emit "vx.sqle2e.out", {id: id}
V
flow e2e_turns <<'V'
# flow: e2e_turns
source "vx.sqle2e.turn"

invoke e2e_turn(id: id, v: v)
emit "vx.sqle2e.out", {id: id}
V
flow e2e_one <<'V'
# flow: e2e_one
api "GET /e2e/rows/{id}"

respond 200, invoke e2e_read(id: id)
V
flow e2e_add <<'V'
# flow: e2e_add
api "POST /e2e/rows"

respond 200, invoke e2e_keep(id: id, v: v)
V
flow e2e_pooled <<'V'
# flow: e2e_pooled
api "GET /e2e/pool/{n}"

respond 200, invoke e2e_pool(n: n)
V
flow e2e_order <<'V'
# flow: e2e_order
tool "Adds an order."

emit "vx.sqle2e.added", {id: event.id}
o = invoke e2e_insert(id: event.id, v: "by a tool")
respond 200, {added: o.count}
V
for f in login database nowhere tls stranger; do
  flow e2e_$f <<V
# flow: e2e_$f
api "GET /e2e/bad/$f"

respond 200, invoke e2e_$f()
V
done

# ---- the bus and the runtime --------------------------------------------

nats-server -js -sd "$S/bus" -a 127.0.0.1 -p "$NP_PORT" > "$S/nats.log" 2>&1 & NP=$!
wait_for 20 nats -s $NURL server check connection || { echo "no bus" >&2; exit 1; }
nats -s $NURL sub 'vx.sqle2e.out' > "$S/results" 2>&1 & SUBS="$!"
nats -s $NURL sub 'vxtrace.>' > "$S/record" 2>&1 & SUBS="$SUBS $!"
wait_for 10 grep -q Subscribing "$S/results" && wait_for 10 grep -q Subscribing "$S/record" \
  || { echo "no subscription" >&2; exit 1; }
healthy(){ curl -sf -o /dev/null -m 2 $H/healthz; }
consuming(){ [ "$(grep -cE 'consuming vx.sqle2e.(in|turn)' "$S/rt.log")" -ge 2 ]; }
printf '{"shop/password": "change-me", "e2e/right": "%s", "e2e/wrong": "%s", "e2e/turn": "%s"}' \
  "$RIGHT" "$WRONG" "$FIRST" > "$S/secrets.json"
start(){
  NATS_URL=$NURL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$HP VEJAS_ACK_WAIT_SECS=4 VEJAS_DLQ_EVENT_SECS=0 \
    VEJAS_SECRETS_FILE="$S/secrets.json" VEJAS_APPROVAL_TOKEN="$PERSON" \
    "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  wait_for 30 healthy && wait_for 30 consuming || { echo "✗ the runtime does not start"; tail -30 "$S/rt.log"; exit 1; }
}
start

# answer PATH [CURL ARGUMENT...]: "status body", kept with every other answer
answer(){
  local path=$1 out code; shift
  out=$(curl -s -m 20 -w '\n%{http_code}' "$@" "$H$path") || true
  code=${out##*$'\n'}
  printf '%s %s\n' "$code" "${out%$'\n'*}" | tee -a "$S/answers"
}
post(){ local path=$1 body=$2; answer "$path" -H 'Content-Type: application/json' -d "$body"; }

# ---- the connections: twenty calls at once over two -----------------------

echo "── twenty calls at once with CONNECTIONS_MAX = 2"
# the most connections of the role at any look, until the twenty have written
sql $DB "create function e2e_most() returns int language plpgsql as \$\$
  declare most int := 0; now_open int;
  begin
    loop
      perform pg_stat_clear_snapshot();
      select count(*) into now_open from pg_stat_activity where usename = 'e2e_pool';
      most := greatest(most, now_open);
      exit when (select count(*) from pool_calls) >= 20 or clock_timestamp() > statement_timestamp() + interval '30 s';
      perform pg_sleep(0.005);
    end loop;
    return most;
  end \$\$"
sql $DB "set application_name = 'e2e_sampler'; select e2e_most()" > "$S/most" & SAMPLER=$!
sampling(){ [ "$(sql $DB "select count(*) from pg_stat_activity where application_name = 'e2e_sampler'")" = 1 ]; }
wait_for 20 sampling || ko "the sampler does not start"
CALLS=""
for n in $(seq 1 20); do
  curl -s -m 20 -o /dev/null -w '%{http_code}\n' "$H/api/e2e/pool/$n" > "$S/pool.$n" & CALLS="$CALLS $!"
done
wait $CALLS || true
wait "$SAMPLER" || true; SAMPLER=""
ANSWERED=$(cat "$S"/pool.* | grep -cx 200 || true)
MOST=$(cat "$S/most")
[ "$ANSWERED" = 20 ] && [ "$(sql $DB 'select count(distinct n) from pool_calls')" = 20 ] \
  && ok "all twenty are answered 200 and wrote their row" || ko "answered 200: $ANSWERED of 20"
[ "$MOST" = 2 ] && ok "pg_stat_activity never shows more than 2 connections of the role" \
  || ko "connections of the role at most: $MOST, not 2"
pooled(){ sql $DB "select count(*) from pg_stat_activity where usename = 'e2e_pool'"; }
KEPT=$(pooled)
[ "$KEPT" -ge 1 ] && ok "they stay open for the next call: $KEPT idle" || ko "no connection is kept: $KEPT"
CALLED=$(now_ms)
# that they are closed once idle is looked at further down, after other work

# ---- the guide ------------------------------------------------------------

echo "── guides/databases.md, block by block"
: > "$S/guide.out"
python3 - "$PAGE" "$H" "$VERSION" "$S/answers" > "$S/guide.out" 2>&1 <<'PY' || true
import re, sys, urllib.request, urllib.error
page, base, version, answers = sys.argv[1:]
book = open(page, encoding="utf-8").read()
def call(method, path, body):
    headers = {"Content-Type": "application/json"} if body else {}
    req = urllib.request.Request(base + path, data=body.encode() if body else None, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return f"{r.status} {r.read().decode()}"
    except urllib.error.HTTPError as e:
        return f"{e.code} {e.read().decode()}"
request = re.compile(r"(GET|POST) (/\S*)(?: (.*))?$")
compared = 0
for block in re.findall(r"^```text\n((?:GET|POST) /.*?)\n```", book, re.M | re.S):
    lines = block.split("\n")
    compared += 1
    for asked, printed in zip(lines[0::2], lines[1::2]):
        method, path, body = request.match(asked).groups()
        printed = re.sub(r"PostgreSQL [0-9.]+,", f"PostgreSQL {version},", printed)
        got = call(method, path, body)
        open(answers, "a", encoding="utf-8").write(got + "\n")
        if got == printed:
            print(f"✓ {method} {path}")
        else:
            print(f"✗ {method} {path}: the page prints\n    {printed}\n  and the answer is\n    {got}")
    if len(lines) % 2:
        print(f"✗ a request of the page has no printed answer: {lines[-1]}")
fences = len(re.findall(r"^```text$", book, re.M))
if compared and compared == fences:
    print(f"✓ all {compared} text blocks of the page are compared")
else:
    print(f"✗ {compared} blocks compared of {fences} text blocks in the page")
PY
cat "$S/guide.out"
if matches '^✗' < "$S/guide.out" || ! matches '^✓ all ' < "$S/guide.out"; then ko "the guide is not what the runtime does"; fi

# ---- what a value cannot do -------------------------------------------------

echo "── a value that reads like SQL"
EVIL="'); drop table orders; --"
GOT=$(post /api/e2e/rows "{\"id\": \"evil\", \"v\": \"$EVIL\"}")
[[ "$GOT" == 200\ * ]] && [ "$(sql $DB "select v from orders where id = 'evil'")" = "$EVIL" ] \
  && ok "stored as it is: $EVIL" || ko "the value: $GOT"
[ "$(sql $DB "select to_regclass('orders') is not null")" = t ] && ok "the table is there afterwards" || ko "the table is gone"

# ---- a login, a database and a server that are not ----------------------------

echo "── a wrong password, a missing database, no server"
# bad NAME STATUS REASON
bad(){
  local name=$1 status=$2 reason=$3 got
  got=$(answer "/api/e2e/bad/$name")
  [[ "$got" == "$status "* ]] && [[ "$got" == *"$reason"* ]] \
    && ok "$name: the call says $got" || ko "$name: the call says $got"
  got=$(post /connectors/test "{\"file\": \"services/e2e_$name.vjs\"}")
  [[ "$got" == 200\ * ]] && [[ "$got" == *'"ok":false'* ]] && [[ "$got" == *"$reason"* ]] \
    && ok "$name: the connector's test says $reason" || ko "$name: the connector's test says $got"
}
bad login 502 'Postgres 28P01: password authentication failed for user \"e2e_writer\"'
bad database 502 'Postgres 3D000: database \"e2e_no_such_database\" does not exist'
bad nowhere 502 'Connection refused'

# ---- TLS --------------------------------------------------------------------

echo "── a call is over TLS unless the declaration says otherwise"
# turn on|off: the server's TLS
turned(){ [ "$(sql postgres 'show ssl')" = "$1" ]; }
turn(){
  sql postgres "alter system set ssl = $1"
  sql postgres "select pg_reload_conf()" > /dev/null
  wait_for 20 turned "$1" || ko "the server does not turn TLS $1"
}
turn off
bad tls 502 'the server speaks no TLS'
for f in server.pem server-key.pem; do
  docker exec -i -u root "$PG_CONTAINER" sh -c \
    'cat > "$PGDATA/e2e-$1" && chown postgres "$PGDATA/e2e-$1" && chmod 600 "$PGDATA/e2e-$1"' sh $f < core/src/tests/tls/$f
done
sql postgres "alter system set ssl_cert_file = 'e2e-server.pem'"
sql postgres "alter system set ssl_key_file = 'e2e-server-key.pem'"
turn on
GOT=$(answer /api/e2e/bad/tls)
[[ "$GOT" == 200\ *'"ssl":true,"version":"TLSv1.3"'* ]] \
  && ok "a server whose certificate the authority of CA signed: $GOT" || ko "over TLS: $GOT"
bad stranger 502 'its certificate is signed by no authority this runtime knows'
turn off

# ---- a tool's call that waits for a person ------------------------------------

echo "── a tool's call is made once a person has approved it"
# the value at the path of keys given, of the JSON read
at(){ python3 -c 'import json, sys
v = json.load(sys.stdin)
for key in sys.argv[1:]: v = v[int(key)] if isinstance(v, list) else v[key]
print(v if isinstance(v, str) else json.dumps(v))' "$@" 2> /dev/null || true; }
# agent TOOL ARGUMENTS: what the tool answers
agent(){
  curl -s -m 20 -H 'Content-Type: application/json' \
    -d "{\"jsonrpc\": \"2.0\", \"id\": 1, \"method\": \"tools/call\", \"params\": {\"name\": \"$1\", \"arguments\": $2}}" \
    $H/mcp | at result content 0 text
}
action(){ agent vejas_proposals "{\"id\": \"$1\"}" | at proposals 0 "${@:2}"; }
# ordered ID STATUS WENT: the tool's call for ID, approved, comes to STATUS and
# WENT; its action in ACT
ordered(){
  local sha code before after
  before=$(sql $DB "select count(*) from orders where id = '$1'")
  ACT=$(agent flow_e2e_order "{\"id\": \"$1\"}" | at action)
  sha=$(action "$ACT" change sha256)
  [ -n "$sha" ] && [ "$(sql $DB "select count(*) from orders where id = '$1'")" = "$before" ] \
    && ok "$1: the call waits, and nothing is written" || ko "$1: no action waits, or it is done already"
  code=$(curl -s -m 30 -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' -H "X-Approval-Token: $PERSON" \
    -d "{\"diff_sha256\": \"$sha\"}" "$H/proposals/$ACT/approve")
  after=$(sql $DB "select count(*) from orders where id = '$1' and v = 'by a tool'")
  [ "$(action "$ACT" status) $(action "$ACT" outcome call went) $after" = "$2 $3 1" ] \
    && ok "$1: approved ($code), $2: the database $3 it, and the order is there once" \
    || ko "$1: approved ($code): $(action "$ACT" outcome), $after orders"
}
ordered act-1 done accepted
ordered act-1 failed refused
ERROR=$(action "$ACT" outcome call error)
[[ "$ERROR" == *'Postgres 23505: '* ]] && ok "with its reason: $ERROR" || ko "no reason: $ERROR"

# ---- the connections, once idle ----------------------------------------------

echo "── an idle connection is closed after 60 s"
none_pooled(){ [ "$(pooled)" = 0 ]; }
LEFT=$((90 - ($(now_ms) - CALLED) / 1000))
wait_for $LEFT none_pooled \
  && ok "none of the role is left, $((($(now_ms) - CALLED) / 1000)) s after the calls" \
  || ko "$(pooled) connections of the role are still open 90 s after the calls"

# ---- the bus, and a server that stops -----------------------------------------

# publish PREFIX FROM TO [SLOW]: messages PREFIX-FROM..PREFIX-TO, each 0.1 s in
# the database, the one numbered SLOW 2 s. TO: the last word of their subject
publish(){
  python3 - "$NP_PORT" "${TO:-in}" "$@" <<'PY'
import json, socket, sys
port, to, prefix, first, last = int(sys.argv[1]), sys.argv[2].encode(), sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
slow = int(sys.argv[6]) if len(sys.argv) > 6 else None
s = socket.create_connection(("127.0.0.1", port), timeout=5)
f = s.makefile("rb")
f.readline()
out = b'CONNECT {"verbose":false,"pedantic":false}\r\n'
for n in range(first, last + 1):
    data = json.dumps({"id": f"{prefix}-{n}", "v": f"value {n}", "secs": 2 if n == slow else 0.1}).encode()
    out += b"PUB vx.sqle2e.%s %d\r\n%s\r\n" % (to, len(data), data)
s.sendall(out + b"PING\r\n")
while True:
    line = f.readline()
    if not line or line.startswith(b"PONG"):
        break
PY
}
rows(){ sql $DB "select count(*) from orders where id like '$1-%'"; }
rows_reach(){ [ "$(rows "$1")" -ge "$2" ]; }
# the ids that have their result on the bus
results(){ grep -o "\"id\":\"$1-[0-9]*\"" "$S/results" | sort -u | wc -l || true; }
results_reach(){ [ "$(results "$1")" -ge "$2" ]; }
held(){ curl -s -m 5 $H/topology | python3 -c 'import json,sys
sys.exit(0 if any(f["name"] == "flow:" + sys.argv[1] and f["status"] == "held" for f in json.load(sys.stdin)["flows"]) else 1)' "$1"; }
# all PREFIX COUNT: every message is a row and has its result
all(){
  wait_for 40 rows_reach "$1" "$2" && wait_for 40 results_reach "$1" "$2" \
    && ok "$1: $2 messages, $(rows "$1") rows, $(results "$1") results" \
    || ko "$1: $2 messages, $(rows "$1") rows, $(results "$1") results"
}

echo "── the server is restarted"
GOT=$(answer /api/e2e/rows/evil)
[[ "$GOT" == 200\ * ]] && ok "before: an api call is answered 200" || ko "before: $GOT"
STARTED=$(sql postgres 'select pg_postmaster_start_time()')
publish restart 1 40
wait_for 20 rows_reach restart 5 || ko "restart: the flow does not write"
AT_STOP=$(rows restart)
docker restart "$PG_CONTAINER" > /dev/null
wait_for 60 server_up || ko "the server does not come back"
[ "$AT_STOP" -lt 40 ] && [ "$(sql postgres 'select pg_postmaster_start_time()')" != "$STARTED" ] \
  && ok "restarted with $((40 - AT_STOP)) of 40 messages not yet written" || ko "the restart missed the messages: $AT_STOP written"
GOT=$(answer /api/e2e/rows/evil)
[[ "$GOT" == 200\ * ]] && ok "the next api call is answered 200" || ko "the next api call after the restart: $GOT"
all restart 40

echo "── the server is frozen for longer than TIMEOUT_MS"
publish frozen 1 30
wait_for 20 rows_reach frozen 5 || ko "frozen: the flow does not write"
AT_STOP=$(rows frozen)
freeze
STOPPED=$(docker exec "$PG_CONTAINER" sh -c 'cat /proc/[0-9]*/status 2>/dev/null | grep -c "^State:.T"')
[ "$AT_STOP" -lt 30 ] && [ "$STOPPED" -ge 2 ] \
  && ok "frozen ($STOPPED processes) with $((30 - AT_STOP)) of 30 messages not yet written" \
  || ko "the freeze missed: $AT_STOP written, $STOPPED processes stopped"
wait_for 20 held e2e_keeps && ok "the flow holds its message" || ko "the flow is not held"
BEGAN=$(now_ms)
GOT=$(answer /api/e2e/rows/evil)
TOOK=$(($(now_ms) - BEGAN))
[[ "$GOT" =~ ^50[24]\ \{\"error\":\"e2e_read:\ .*timeout\ after\ 1500\ ms ]] && [ "$TOOK" -lt 2400 ] \
  && ok "an api caller meanwhile: $GOT ($TOOK ms)" || ko "an api caller meanwhile, after $TOOK ms: $GOT"
thaw
wait_for 60 server_up || ko "the server does not come back"
GOT=$(answer /api/e2e/rows/evil)
[[ "$GOT" == 200\ * ]] && ok "the next api call is answered 200" || ko "the next api call after the freeze: $GOT"
all frozen 30

echo "── the role gets another password, and the secret later"
TO=turn publish turned 1 5
wait_for 20 rows_reach turned 5 || ko "turned: the flow does not write"
sql postgres "alter role e2e_turner password '$SECOND'"
# a connection that is open would go on
sql postgres "select pg_terminate_backend(pid) from pg_stat_activity where usename = 'e2e_turner'" > /dev/null
TO=turn publish turned 6 20
wait_for 20 held e2e_turns && [ "$(rows turned)" = 5 ] \
  && ok "the login is refused, and the flow holds its message" || ko "the flow is not held: $(rows turned) rows"
GOT=$(post /secrets/set "{\"ref\": \"e2e/turn\", \"value\": \"$SECOND\"}")
[[ "$GOT" == 200\ * ]] && ok "the secret is changed" || ko "the secret is not changed: $GOT"
all turned 20

echo "── the runtime is killed between a commit and the acknowledgement"
publish killed 1 20 8
# the row of killed-8 is committed, and its run is still in the second call
lingering(){
  [ "$(sql $DB "select (select count(*) from orders where id = 'killed-8') = 1 and exists(select 1 from pg_stat_activity
       where usename = 'e2e_writer' and state = 'active' and query like 'select pg_sleep%')")" = t ]
}
wait_for 20 lingering || ko "killed-8 is not seen between its calls"
ACKLESS=$((20 - $(results killed)))
kill -9 "$RT"; wait "$RT" 2>/dev/null || true
[ "$(results killed)" -lt 8 ] && [ "$(rows killed)" = 8 ] && ! healthy \
  && ok "killed with killed-8 written and no result of it, $ACKLESS of 20 messages under way" \
  || ko "the kill missed: $(rows killed) rows, $(results killed) results"
start
all killed 20

LETTERS=$(curl -s -m 5 $H/dlq | python3 -c 'import json,sys
for d in json.load(sys.stdin)["dead_letters"]: print(d.get("error"), d.get("payload"))')
[ -z "$LETTERS" ] && ok "no letter is dead" || ko "dead letters:
$LETTERS"
SENT=$(sql $DB "select count(*) from orders where id ~ '^(restart|frozen|turned|killed)-'")
[ "$SENT" = 110 ] && ok "110 messages sent, 110 rows: none is missing" || ko "rows: $SENT for 110 messages"

# ---- what is never written ---------------------------------------------------

echo "── no password, no address of a database"
# the record has the failures it would have to mask them in
for reason in 'password authentication failed' 'e2e_no_such_database' 'Connection refused'; do
  wait_for 20 grep -q -- "$reason" "$S/record" && ok "the trace record holds the failure: $reason" \
    || ko "the trace record has no failure: $reason"
done
matches -F 'password authentication failed' < "$S/rt.log" && ok "the log holds the failure of the login" \
  || ko "the log does not say the failure of the login"
for f in rt.log answers record; do
  found=""
  for text in "$RIGHT" "$WRONG" "$FIRST" "$SECOND" "$PERSON" "$AT/" "postgres://127.0.0.1:$NOWHERE"; do
    if matches -F -- "$text" < "$S/$f"; then found="$found $text"; fi
  done
  [ -z "$found" ] && ok "$f: neither a password nor a database's URL" || ko "$f holds:$found"
done

if [ $fail = 0 ]; then
  echo "A FLOW CALLS A DATABASE AS THE GUIDE SAYS"
else
  tail -40 "$S/rt.log"
  echo "SQL REGRESSION — do not ship"
fi
exit $fail
