#!/bin/bash
# A connector writes each message of a subject in a PostgreSQL database
# (`driver "sql-out"`, ADR-0058).
#
#   PGPORT=5432 PGPASSWORD=… PG_CONTAINER=pg e2e/sql-out.sh
#   BIN=path/to/vejas-runtime e2e/sql-out.sh     (core/target/debug by default)
#
# It needs nats-server, the nats CLI, curl, jq, python3, docker, and a
# PostgreSQL in a container of its own, said as for e2e/sql.sh. It restarts and
# freezes that container, and makes the databases sales and vejas_e2e_sqlout and
# the roles orders_writer and e2e_sink: it drops those that it made before, and
# stops when somebody else made one.
# It binds NATS_PORT (28421) and HTTP_PORT (28422). What it shows:
#   - every block of the guide (docs/book/src/guides/messages-to-a-database.md),
#     played in the order of the page on an empty database, gives letter for
#     letter what the page prints, and its flow removes the old rows of ONCE;
#   - 2,000 messages, with the ONCE of the guide, into a table that only adds,
#     while the server is restarted, while it is frozen for longer than
#     TIMEOUT_MS during a commit and while the runtime is killed, during a commit
#     and before one: each message is one row, no letter is dead, and the trace
#     says which ones were there when they came again;
#   - three messages among them that the database or the SQL refuses (a wrong
#     type, a missing parent row, a text that is no JSON): three letters with
#     their reasons, and nothing of them in the tables;
#   - while its role has another password, the connector holds its messages,
#     and writes them once the secret is changed;
#   - neither a password nor the database's address is in the log, the letters
#     or the trace record.
# PAGE=file plays another copy of the guide.
set -euo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-$PWD/core/target/debug/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
PGHOST="${PGHOST:-127.0.0.1}"; PGPORT="${PGPORT:-5432}"; PGUSER="${PGUSER:-postgres}"
: "${PGPASSWORD:?the superuser\'s password}" "${PG_CONTAINER:?the name of the server\'s container}"
NP_PORT="${NATS_PORT:-28421}"; HP="${HTTP_PORT:-28422}"
NURL=nats://127.0.0.1:$NP_PORT; H=http://127.0.0.1:$HP
PAGE="${PAGE:-docs/book/src/guides/messages-to-a-database.md}"
GUIDE_DB=sales        # the database that the page's declarations name
DB=vejas_e2e_sqlout
ports_free "$NP_PORT" "$HP" || exit 1

S=$(mktemp -d)
mkdir -p "$S/bus" "$S/guide/connectors" "$S/guide/flows" "$S/guide/services" "$S/history/connectors"
RT=""; NP=""; SUBS=""; FROZEN=""; fail=0
ok(){ echo "✓ $1"; }
ko(){ echo "✗ $1"; fail=1; }
cleanup(){
  [ -z "$FROZEN" ] || thaw || true
  kill $RT $NP $SUBS 2>/dev/null || true
  wait $RT $NP $SUBS 2>/dev/null || true
  rm -rf "$S"
}
trap cleanup EXIT

server_up(){ sql postgres 'select 1'; }
wait_for 60 server_up || { echo "no server in the container $PG_CONTAINER" >&2; exit 1; }

MADE='made by e2e/sql-out.sh'
for d in $GUIDE_DB $DB; do own database $d pg_database datname; done
for r in orders_writer e2e_sink; do own role $r pg_authid rolname; done
for d in $GUIDE_DB $DB; do sql postgres "drop database if exists $d with (force)"; done
for r in orders_writer e2e_sink; do sql postgres "drop role if exists $r"; done
for d in $GUIDE_DB $DB; do
  sql postgres "create database $d"
  sql postgres "comment on database $d is '$MADE'"
done

FIRST="first-e2e-$$-Mj2"; SECOND="second-e2e-$$-Wd8"
printf '{"sales/password": "change-me", "e2e/sink": "%s"}' "$FIRST" > "$S/secrets.json"

nats-server -js -sd "$S/bus" -a 127.0.0.1 -p "$NP_PORT" > "$S/nats.log" 2>&1 & NP=$!
wait_for 20 nats -s $NURL server check connection || { echo "no bus" >&2; exit 1; }
nats -s $NURL sub 'vxtrace.>' > "$S/record" 2>&1 & SUBS=$!
wait_for 10 grep -q Subscribing "$S/record" || { echo "no subscription" >&2; exit 1; }

healthy(){ curl -sf -o /dev/null -m 2 $H/readyz; }
# how many times the connector $1 has started, by its line on the log
starts(){ grep -c "^\[connector:$1\] sql-out " "$S/rt.log" || true; }
started(){ [ "$(starts "$1")" -gt "$2" ]; }
# start ROOT CONNECTOR
start(){
  local before=0
  [ ! -f "$S/rt.log" ] || before=$(starts "$2")
  NATS_URL=$NURL VEJAS_ROOT="$1" VEJAS_HTTP_ADDR=127.0.0.1:$HP VEJAS_ACK_WAIT_SECS=4 VEJAS_DLQ_EVENT_SECS=0 \
    VEJAS_SECRETS_FILE="$S/secrets.json" "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  wait_for 30 healthy && { [ -z "$2" ] || wait_for 30 started "$2" "$before"; } \
    || { echo "✗ the runtime does not start"; tail -30 "$S/rt.log"; exit 1; }
}
stop(){ kill "$@" "$RT" 2>/dev/null || true; wait "$RT" 2>/dev/null || true; RT=""; }

# ---- the guide ------------------------------------------------------------

echo "── guides/messages-to-a-database.md, block by block"
start "$S/guide" ""
python3 - "$PAGE" "$S" "$H" "$NURL" "$PG_CONTAINER" "$PGUSER" "postgres://$PGHOST:$PGPORT/$GUIDE_DB" > "$S/guide.out" 2>&1 <<'PY' || true
import os, re, subprocess, sys, time, urllib.request
page, out, base, nats, container, user, url = sys.argv[1:]
root, log = out + "/guide", out + "/rt.log"
book = open(page, encoding="utf-8").read()
blocks = re.findall(r"^```(\w*)\n(.*?)^```$", book, re.M | re.S)

def psql(statements):
    return subprocess.run(["docker", "exec", "-i", container, "psql", "-X", "-U", user, "-d", "sales", "-v", "ON_ERROR_STOP=1"],
                          input=statements, capture_output=True, text=True, timeout=30)
def shell(commands):
    commands = commands.replace("http://localhost:8686", base)
    return subprocess.run(["bash", "-euo", "pipefail", "-c", commands], capture_output=True, text=True, timeout=30,
                          env={**os.environ, "NATS_URL": nats})
def said(line):
    return open(log, encoding="utf-8", errors="replace").read().count(line)
def wait(what, line, before):
    end = time.time() + 30
    while said(line) <= before:
        if time.time() > end:
            print(f"✗ {what}: the log never says {line!r}")
            return
        time.sleep(0.1)
def plain(text):
    return "\n".join(line.rstrip() for line in text.strip("\n").split("\n")).rstrip()

connector, compared, played = None, 0, 0
def load(path, text):
    line = "[connector:orders-db] sql-out "
    before = said(line)
    flows = said("consuming vx.shop.forget")
    open(path, "w", encoding="utf-8").write(text)
    urllib.request.urlopen(urllib.request.Request(base + "/reload", data=b"", method="POST"), timeout=30).read()
    if path.endswith("connectors/orders-db.vjs"):
        wait("the connector", line, before)
    if "/flows/" in path:
        wait("the flow", "consuming vx.shop.forget", flows)

for at, (language, body) in enumerate(blocks):
    if language == "text":
        continue
    expected = blocks[at + 1][1] if at + 1 < len(blocks) and blocks[at + 1][0] == "text" else None
    if language == "":
        named = re.match(r"# (connector|service|flow): ([\w-]+)\n", body)
        if named:
            kind, name = named.groups()
            text = body.replace("postgres://db.example:5432/sales", url)
            text = text.replace('USERNAME = "orders_writer"\n', 'USERNAME = "orders_writer"\nTLS = false\n')
            path = f"{root}/{kind}s/{name}.vjs"
            if kind == "connector" and 'driver "sql-out"' in text:
                connector = path
            load(path, text)
        elif connector:
            # a line to add to the connector
            load(connector, open(connector, encoding="utf-8").read() + body)
        else:
            print(f"✗ a block that is no file and follows no connector:\n{body}")
        played += 1
        continue
    if language not in ("sql", "bash"):
        print(f"✗ a block of {language!r} is not played")
        continue
    run = psql if language == "sql" else shell
    played += 1
    if expected is None:
        done = run(body)
        if done.returncode:
            print(f"✗ {body}{done.stderr}")
        continue
    compared += 1
    end = time.time() + 20
    while True:
        done = run(body)
        if done.returncode == 0 and plain(done.stdout) == plain(expected):
            print(f"✓ {body.strip()}")
            break
        if time.time() > end:
            print(f"✗ {body.strip()}\n  the page prints\n{expected}  and the answer is\n{done.stdout}{done.stderr}")
            break
        time.sleep(0.2)
fences = len(re.findall(r"^```text$", book, re.M))
if compared and compared == fences:
    print(f"✓ all {compared} text blocks of the page are compared, {played} blocks played")
else:
    print(f"✗ {compared} blocks compared of {fences} text blocks in the page")
PY
cat "$S/guide.out"
# the page makes the role
sql postgres "comment on role orders_writer is '$MADE'" || ko "the page makes no role orders_writer"
if matches '^✗' < "$S/guide.out" || ! matches '^✓ all ' < "$S/guide.out"; then ko "the guide is not what the runtime does"; fi

# the page's flow, on a row that is eight days old and one of today
sql $GUIDE_DB "insert into vejas_done values ('orders-db', 'old', now() - interval '8 days'),
  ('orders-db', 'new', now())" || ko "no table of ONCE"
nats -s $NURL pub vx.shop.forget '{}' > /dev/null 2>&1
forgotten(){ [ "$(sql $GUIDE_DB "select count(*) from vejas_done where message = 'old'")" = 0 ]; }
wait_for 20 forgotten && [ "$(sql $GUIDE_DB "select count(*) from vejas_done where message = 'new'")" = 1 ] \
  && ok "the flow removes the row of eight days ago, and not that of today" || ko "the old row of ONCE is not removed"
stop
# its letter has been sent again: the queue is empty for what follows
nats -s $NURL stream purge VEJAS_DLQ -f > /dev/null 2>&1 || true

# ---- 2,000 messages and what happens meanwhile ------------------------------

echo "── 2,000 messages with ONCE, while the server and the runtime are stopped"
BEGAN=$(now_ms)
# the ONCE of the page, and its table, as printed
ONCE_LINE=$(grep -m1 '^ONCE = ' "$PAGE" || true)
TABLE=$(sed -n '/^create table vejas_done (/,/^);/p' "$PAGE")
sql $DB "create table customers (id int primary key);
  create table ledger (n int not null, customer int not null references customers);
  insert into customers values (1);
  $TABLE
  create role e2e_sink login password '$FIRST';
  grant select, insert on ledger, vejas_done to e2e_sink;
  grant select on customers to e2e_sink;
  create function at_commit() returns trigger language plpgsql as
    'begin perform pg_advisory_xact_lock_shared(1); return null; end';
  create constraint trigger at_commit after insert on ledger deferrable initially deferred
    for each row execute function at_commit();
  create function at_insert() returns trigger language plpgsql as
    'begin perform pg_sleep(0.008), pg_advisory_xact_lock_shared(2); return new; end';
  create trigger at_insert before insert on ledger for each row execute function at_insert()"
sql postgres "comment on role e2e_sink is '$MADE'"
cat > "$S/history/connectors/ledger-db.vjs" <<V
driver "sql-out"
SUBJECT = "vx.sqlout.in"
URL = "postgres://$PGHOST:$PGPORT/$DB"
USERNAME = "e2e_sink"
PASSWORD = secret("e2e/sink")
TLS = false
TIMEOUT_MS = 2000
ATTEMPTS = 2
DELAY_MS = 200
PROBE_MAX_MS = 500
SQL = "insert into ledger (n, customer) values ({n}, {customer})"
$ONCE_LINE
V
start "$S/history" ledger-db

# publish FROM TO: the messages numbered FROM..TO, three bad ones among them
publish(){
  python3 - "$NP_PORT" "$1" "$2" <<'PY'
import socket, sys
port, first, last = map(int, sys.argv[1:])
bad = {300: b'{"n": "three", "customer": 1}', 900: b'{"n": 9001, "customer": 999}', 1500: b'no JSON at all'}
s = socket.create_connection(("127.0.0.1", port), timeout=10)
f = s.makefile("rb")
f.readline()
out = b'CONNECT {"verbose":false,"pedantic":false}\r\n'
for n in range(first, last + 1):
    for data in ([bad[n]] if n in bad else []) + [b'{"n": %d, "customer": 1}' % n]:
        out += b"PUB vx.sqlout.in %d\r\n%s\r\n" % (len(data), data)
s.sendall(out + b"PING\r\n")
while True:
    line = f.readline()
    if not line or line.startswith(b"PONG"):
        break
PY
}
rows(){ sql $DB 'select count(*) from ledger'; }
reach(){ [ "$(rows)" -ge "$1" ]; }
# hold LOCK: from now on the connector waits, at its commit for lock 1, at its
# next insert for lock 2, until let_go
hold(){
  docker exec -d "$PG_CONTAINER" psql -X -U "$PGUSER" -d $DB -c "select pg_advisory_lock($1), pg_sleep(600)"
  wait_for 20 waiting
}
waiting(){ [ "$(sql $DB "select count(*) from pg_stat_activity where usename = 'e2e_sink' and wait_event = 'advisory'")" != 0 ]; }
let_go(){ sql $DB "select pg_terminate_backend(pid) from pg_locks where locktype = 'advisory' and mode = 'ExclusiveLock'" > /dev/null; }
gone(){ [ "$(sql $DB "select count(*) from pg_stat_activity where usename = 'e2e_sink'")" = 0 ]; }
held(){ curl -s -m 5 $H/topology | python3 -c 'import json,sys
sys.exit(0 if any(f["name"] == "connector:ledger-db" and f["status"] == "held" for f in json.load(sys.stdin)["connectors"]) else 1)'; }
# kill_at LOCK ROWS: with ROWS rows written, the runtime is killed while the
# connector waits for LOCK. BEFORE and AFTER: the rows then, and once the server
# has done with its session
kill_at(){
  wait_for 40 reach "$2" || ko "no $2 rows are written: $(rows)"
  hold "$1" || ko "the connector does not come to lock $1"
  BEFORE=$(rows)
  stop -9
  let_go
  wait_for 20 gone || ko "the session of the connector does not end"
  AFTER=$(rows)
  start "$S/history" ledger-db
}

publish 1 2000
kill_at 1 100
[ "$BEFORE" -lt "$AFTER" ] && [ "$AFTER" -lt 2000 ] \
  && ok "the runtime is killed during a commit, which the server does: $BEFORE rows, then $AFTER" \
  || ko "no kill during a commit: $BEFORE rows, then $AFTER"

wait_for 40 reach 500 || ko "no 500 rows: $(rows)"
BOOTED=$(sql postgres 'select pg_postmaster_start_time()')
AT=$(rows)
docker restart "$PG_CONTAINER" > /dev/null
wait_for 60 server_up || ko "the server does not come back"
[ "$AT" -lt 2000 ] && [ "$(sql postgres 'select pg_postmaster_start_time()')" != "$BOOTED" ] \
  && ok "the server is restarted with $AT rows written" || ko "the restart came too late: $AT rows"

wait_for 40 reach 900 || ko "no 900 rows: $(rows)"
hold 1 || ko "no commit is seen"
AT=$(rows)
freeze
wait_for 20 held && [ "$AT" -lt 2000 ] \
  && ok "the server is frozen during a commit, with $AT rows written, and the connector holds" \
  || ko "the connector does not hold: $AT rows"
thaw
wait_for 60 server_up || ko "the server does not come back"
let_go

kill_at 2 1300
[ "$BEFORE" = "$AFTER" ] && [ "$AFTER" -lt 2000 ] \
  && ok "the runtime is killed before a commit: $AFTER rows" || ko "no kill before a commit: $BEFORE rows, then $AFTER"

# nothing waits on the bus and nothing is in hand
drained(){
  local name
  for name in $(nats -s $NURL consumer ls VEJAS -n); do
    nats -s $NURL consumer info VEJAS "$name" -j \
      | jq -e '.num_pending == 0 and .num_ack_pending == 0' > /dev/null || return 1
  done
}
wait_for 60 drained || ko "messages are still waiting or in hand"
GOT=$(sql $DB "select count(*) || ' rows, ' || count(distinct n) || ' numbers, ' || min(n) || ' to ' || max(n) from ledger")
[ "$GOT" = "2000 rows, 2000 numbers, 1 to 2000" ] && ok "each message is one row: $GOT" || ko "the ledger has $GOT"
[ "$(sql $DB 'select count(*) from vejas_done' 2>/dev/null || true)" = 2000 ] \
  && ok "the table of ONCE has their 2000 names and no other" || ko "the names of ONCE: $(sql $DB 'select count(*) from vejas_done')"
wait_for 20 grep -qF 'already written (vejas_done)' "$S/record" \
  && ok "the trace says: already written (vejas_done)" || ko "no trace says that a message was already written"

echo "── three messages that are refused"
letters(){ curl -s -m 10 $H/dlq; }
GOT=$(letters | jq -r '.dead_letters[].last_error' | sort)
[ "$(letters | jq '.letters')" = 3 ] && ok "three letters" || ko "letters: $(letters | jq '.letters')"
for reason in 'Postgres 22P02: invalid input syntax for type integer' 'Postgres 23503: ' 'the message is no JSON document'; do
  matches -F -- "$reason" <<<"$GOT" && ok "a letter says: $reason" || ko "no letter says $reason: $GOT"
done
letters > "$S/letters"

echo "── the role has another password, and the secret later"
sql postgres "alter role e2e_sink password '$SECOND'"
# a connection that is open would go on
sql postgres "select pg_terminate_backend(pid) from pg_stat_activity where usename = 'e2e_sink'" > /dev/null
publish 2001 2020
wait_for 20 held && [ "$(rows)" = 2000 ] \
  && ok "the login is refused, and the connector holds its messages" || ko "the connector does not hold: $(rows) rows"
GOT=$(curl -s -m 10 -H 'Content-Type: application/json' -d "{\"ref\": \"e2e/sink\", \"value\": \"$SECOND\"}" \
  -o /dev/null -w '%{http_code}' $H/secrets/set)
[ "$GOT" = 200 ] && ok "the secret is changed" || ko "the secret is not changed: $GOT"
wait_for 40 reach 2020 && wait_for 20 drained && [ "$(rows)" = 2020 ] \
  && ok "the 20 messages are written: $(rows) rows" || ko "rows: $(rows) of 2020"
[ "$(letters | jq '.letters')" = 3 ] && ok "no other letter" || ko "letters: $(letters | jq -r '.dead_letters[].last_error')"
echo "   ($((($(now_ms) - BEGAN) / 1000)) s for the messages)"

echo "── no password, no address of a database"
wait_for 20 grep -q 'password authentication failed' "$S/record" && ok "the trace record holds the failure of the login" \
  || ko "the trace record has no failure of the login"
matches -F 'password authentication failed' < "$S/rt.log" && ok "the log holds the failure of the login" \
  || ko "the log does not say the failure of the login"
for f in rt.log letters record; do
  found=""
  for text in "$FIRST" "$SECOND" "postgres://$PGHOST:$PGPORT"; do
    if matches -F -- "$text" < "$S/$f"; then found="$found $text"; fi
  done
  [ -z "$found" ] && ok "$f: neither a password nor a database's URL" || ko "$f holds:$found"
done

if [ $fail = 0 ]; then
  echo "A CONNECTOR WRITES A DATABASE AS THE GUIDE SAYS"
else
  tail -40 "$S/rt.log"
  echo "SQL-OUT REGRESSION — do not ship"
fi
exit $fail
