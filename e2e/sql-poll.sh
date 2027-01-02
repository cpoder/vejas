#!/bin/bash
# A connector makes a message of each row that it takes from a PostgreSQL
# table (`driver "sql-poll"`, ADR-0059).
#
#   PGPORT=5432 PGPASSWORD=… PG_CONTAINER=pg e2e/sql-poll.sh
#   BIN=path/to/vejas-runtime e2e/sql-poll.sh     (core/target/debug by default)
#
# It needs nats-server, the nats CLI, curl, jq, python3, docker, and a
# PostgreSQL in a container of its own, said as for e2e/sql.sh. It restarts and
# freezes that container, and makes the databases store and vejas_e2e_sqlpoll
# and the roles order_feed, order_reader and e2e_poller: it drops those that it
# made before, and stops when somebody else made one.
# It binds NATS_PORT (28431) and HTTP_PORT (28432). What it shows:
#   - every block of the guide (docs/book/src/guides/rows-of-a-table.md), played
#     in the order of the page on an empty database, gives letter for letter
#     what the page prints;
#   - 2,000 rows written by three sessions, some in transactions that commit
#     late, while the runtime is killed with its take at a commit, which is then
#     undone or done, and while the server is restarted and then frozen for
#     longer than TIMEOUT_MS: each row that was committed is one message, none
#     of a transaction that was rolled back is one, and the table is empty;
#   - a row that is larger than a message is named, the rows behind it wait, and
#     all of them are published once it is shorter;
#   - a statement that only reads is refused, and nothing is published;
#   - while its role has another password the connector takes nothing, and takes
#     its rows once the secret is changed;
#   - neither a password nor the database's address is in the log, the events,
#     the topology or the trace record.
# PAGE=file plays another copy of the guide.
set -euo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-$PWD/core/target/debug/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
PGHOST="${PGHOST:-127.0.0.1}"; PGPORT="${PGPORT:-5432}"; PGUSER="${PGUSER:-postgres}"
: "${PGPASSWORD:?the superuser\'s password}" "${PG_CONTAINER:?the name of the server\'s container}"
NP_PORT="${NATS_PORT:-28431}"; HP="${HTTP_PORT:-28432}"
NURL=nats://127.0.0.1:$NP_PORT; H=http://127.0.0.1:$HP
PAGE="${PAGE:-docs/book/src/guides/rows-of-a-table.md}"
GUIDE_DB=store        # the database that the page's declarations name
DB=vejas_e2e_sqlpoll
ports_free "$NP_PORT" "$HP" || exit 1

S=$(mktemp -d)
mkdir -p "$S/bus" "$S/guide/connectors" "$S/guide/flows" "$S/guide/services" "$S/history/connectors"
RT=""; NP=""; SUBS=""; WRITERS=""; FROZEN=""; fail=0
ok(){ echo "✓ $1"; }
ko(){ echo "✗ $1"; fail=1; }
cleanup(){
  [ -z "$FROZEN" ] || thaw || true
  kill $RT $NP $SUBS $WRITERS 2>/dev/null || true
  wait $RT $NP $SUBS $WRITERS 2>/dev/null || true
  rm -rf "$S"
}
trap cleanup EXIT

server_up(){ sql postgres 'select 1'; }
wait_for 60 server_up || { echo "no server in the container $PG_CONTAINER" >&2; exit 1; }

MADE='made by e2e/sql-poll.sh'
for d in $GUIDE_DB $DB; do own database $d pg_database datname; done
for r in order_feed order_reader e2e_poller; do own role $r pg_authid rolname; done
for d in $GUIDE_DB $DB; do sql postgres "drop database if exists $d with (force)"; done
for r in order_feed order_reader e2e_poller; do sql postgres "drop role if exists $r"; done
for d in $GUIDE_DB $DB; do
  sql postgres "create database $d"
  sql postgres "comment on database $d is '$MADE'"
done

FIRST="first-e2e-$$-Qf7"; SECOND="second-e2e-$$-Lm3"; IN_URL="url-e2e-$$-Rt9"
printf '{"store/password": "change-me", "e2e/poller": "%s"}' "$FIRST" > "$S/secrets.json"

nats-server -js -sd "$S/bus" -a 127.0.0.1 -p "$NP_PORT" > "$S/nats.log" 2>&1 & NP=$!
wait_for 20 nats -s $NURL server check connection || { echo "no bus" >&2; exit 1; }
nats -s $NURL sub 'vxtrace.>' > "$S/record" 2>&1 & SUBS=$!
wait_for 10 grep -q Subscribing "$S/record" || { echo "no subscription" >&2; exit 1; }

healthy(){ curl -sf -o /dev/null -m 2 $H/readyz; }
# how many times the connector $1 has started, by its line on the log
starts(){ grep -c "^\[connector:$1\] sql-poll " "$S/rt.log" || true; }
started(){ [ "$(starts "$1")" -gt "$2" ]; }
# start ROOT CONNECTOR
start(){
  local before=0
  [ ! -f "$S/rt.log" ] || before=$(starts "$2")
  NATS_URL=$NURL VEJAS_ROOT="$1" VEJAS_HTTP_ADDR=127.0.0.1:$HP VEJAS_LEASE_TTL_SECS=4 \
    VEJAS_SECRETS_FILE="$S/secrets.json" "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  wait_for 30 healthy && { [ -z "$2" ] || wait_for 30 started "$2" "$before"; } \
    || { echo "✗ the runtime does not start"; tail -30 "$S/rt.log"; exit 1; }
}
stop(){ kill "$@" "$RT" 2>/dev/null || true; wait "$RT" 2>/dev/null || true; RT=""; }
# how many messages the stream has on the subject $1
messages(){ nats -s $NURL stream subjects VEJAS "$1" --json 2>/dev/null | jq -r --arg s "$1" '.[$s] // 0' 2>/dev/null || echo 0; }
logged(){ matches -F -- "$1" < "$S/rt.log"; }

# ---- the guide ------------------------------------------------------------

echo "── guides/rows-of-a-table.md, block by block"
start "$S/guide" ""
play_page "$PAGE" "$S" "$H" "$NURL" $GUIDE_DB "postgres://$PGHOST:$PGPORT/$GUIDE_DB" > "$S/guide.out" 2>&1 || true
cat "$S/guide.out"
# the page makes the roles
for r in order_feed order_reader; do sql postgres "comment on role $r is '$MADE'" || ko "the page makes no role $r"; done
if matches '^✗' < "$S/guide.out" || ! matches '^✓ all ' < "$S/guide.out"; then ko "the guide is not what the runtime does"; fi
# the page's flow looks every second, and publishes a shipment once
sleep 3
[ "$(messages vx.shop.shipments)" = 1 ] && ok "the shipment is published once, after several ticks" \
  || ko "the shipment is published $(messages vx.shop.shipments) times"
stop

# ---- 2,000 rows and what happens meanwhile ------------------------------

echo "── 2,000 rows, while the server and the runtime are stopped"
BEGAN=$(now_ms)
sql $DB "create table outbox (id bigserial primary key, n int not null, body text, gate int);
  create table reading (id int primary key);
  insert into reading values (1), (2);
  create role e2e_poller login password '$FIRST';
  grant select, update, delete on outbox to e2e_poller;
  grant select on reading to e2e_poller;
  create function at_commit() returns trigger language plpgsql as
    'begin if old.gate is not null then perform pg_advisory_xact_lock_shared(old.gate); end if; return null; end';
  create constraint trigger at_commit after delete on outbox deferrable initially deferred
    for each row execute function at_commit()"
sql postgres "comment on role e2e_poller is '$MADE'"
cat > "$S/history/connectors/queue-db.vjs" <<V
driver "sql-poll"
URL = "postgres://$PGHOST:$PGPORT/$DB"
USERNAME = "e2e_poller"
PASSWORD = secret("e2e/poller")
TLS = false
TIMEOUT_MS = 10000
SQL = "with taken as (
  delete from outbox where id in (select id from outbox order by id limit 50 for update skip locked)
  returning id, n, body)
select id, n, body from taken order by id"
SUBJECT = "vx.sqlpoll.out"
KEY_FIELD = "n"
INTERVAL_SECS = 1
V
start "$S/history" queue-db

# insert FROM TO PER [GATE]: statements that write the numbers FROM..TO, PER to
# a transaction, the first one with a gate if one is given
insert(){
  local from=$1 to=$2 per=$3 gate=${4:-null} a b
  for ((a = from; a <= to; a += per)); do
    b=$((a + per - 1)); [ "$b" -le "$to" ] || b=$to
    echo "insert into outbox (n, gate) select n, case when n = $from then $gate::int end from generate_series($a, $b) n;"
  done
}
session(){ docker exec -i "$PG_CONTAINER" psql -X -q -U "$PGUSER" -d $DB -v ON_ERROR_STOP=1; }
# write PHASE: 500 rows from three sessions. The first one takes its numbers
# first and commits last, and one of its rows is the gate of the phase
write(){
  local base=$((($1 - 1) * 500))
  { echo 'begin;'; insert $((base + 1)) $((base + 100)) 100 "$1"; echo 'select pg_sleep(1.5); commit;'; } | session > /dev/null & local late=$!
  sleep 0.3
  insert $((base + 101)) $((base + 300)) 20 | session & local b=$!
  insert $((base + 301)) $((base + 500)) 25 | session & local c=$!
  WRITERS="$late $b $c"
  wait $late $b $c || ko "a writer of phase $1 failed"
  WRITERS=""
}
locks(){ sql $DB "select count(*) from pg_locks where locktype = 'advisory' and classid = 0 and objid = $1 and granted = $2"; }
held_by_us(){ [ "$(locks "$1" true)" != 0 ]; }
waits_at(){ [ "$(locks "$1" false)" != 0 ]; }
# hold PHASE: from now on the take that holds the phase's gate waits at its commit
hold(){
  docker exec -d "$PG_CONTAINER" psql -X -U "$PGUSER" -d $DB -c "select pg_advisory_lock($1), pg_sleep(600)"
  wait_for 20 held_by_us "$1" || ko "the script does not get lock $1"
}
let_go(){ sql $DB "select pg_terminate_backend(pid) from pg_locks where locktype = 'advisory' and classid = 0 and objid = $1 and granted and mode = 'ExclusiveLock'" > /dev/null; }
rows(){ sql $DB 'select count(*) from outbox'; }
emptied(){ [ "$(rows)" = 0 ]; }
at_most(){ [ "$(rows)" -le "$1" ]; }
at_the_gate(){ wait_for 40 waits_at "$1" || ko "no take comes to the gate of phase $1: $(rows) rows"; }
no_poller(){ [ "$(sql $DB "select count(*) from pg_stat_activity where usename = 'e2e_poller'")" = 0 ]; }

# 1: the runtime is killed, and the server ends the session of its take, whose
# rows are published and not committed
hold 1; write 1; at_the_gate 1
SENT=$(messages vx.sqlpoll.out)
stop -9
start "$S/history" queue-db
# the take of the new runtime waits for the one that is still there
wait_for 3 at_most 50 || true
ENDED=$(sql $DB "select count(pg_terminate_backend(pid)) from pg_locks where locktype = 'advisory' and classid = 0 and objid = 1 and not granted")
let_go 1
wait_for 40 emptied || ko "rows are left after phase 1: $(rows)"
[ "$ENDED" = 1 ] && [ "$SENT" -ge 100 ] \
  && ok "killed at a commit that is then undone, with $SENT messages on the bus" \
  || ko "no kill at a commit that is undone: $ENDED session ended, $SENT messages"

# 2: the server is restarted while a take waits at its commit; a transaction
# that wrote 50 rows is rolled back
hold 2
{ echo 'begin;'; insert 9001 9050 50; echo 'rollback;'; } | session
write 2; at_the_gate 2
BOOTED=$(sql postgres 'select pg_postmaster_start_time()')
docker restart "$PG_CONTAINER" > /dev/null
wait_for 60 server_up || ko "the server does not come back"
wait_for 40 emptied || ko "rows are left after phase 2: $(rows)"
[ "$(sql postgres 'select pg_postmaster_start_time()')" != "$BOOTED" ] \
  && ok "the server is restarted with a take at its commit" || ko "the server was not restarted"

# 3: the server is frozen during a commit, for longer than TIMEOUT_MS
hold 3; write 3; at_the_gate 3
BEFORE=$(grep -c 'published, and not committed' "$S/rt.log" || true)
unanswered(){ [ "$(grep -c 'published, and not committed' "$S/rt.log" || true)" -gt "$BEFORE" ]; }
freeze
wait_for 30 unanswered && ok "the server is frozen during a commit, and the unit says that nothing is committed" \
  || ko "the unit does not say that its commit has no answer"
thaw
wait_for 60 server_up || ko "the server does not come back"
let_go 3
wait_for 40 emptied || ko "rows are left after phase 3: $(rows)"

# 4: the runtime is killed during a commit, which the server then does
hold 4; write 4; at_the_gate 4
LEFT=$(rows)
stop -9
let_go 4
wait_for 20 no_poller || ko "the session of the connector does not end"
[ "$(rows)" -lt "$LEFT" ] && ok "killed at a commit that the server then does: $LEFT rows, then $(rows)" \
  || ko "the server does not do the commit: $LEFT rows, then $(rows)"
start "$S/history" queue-db
wait_for 40 emptied || ko "rows are left after phase 4: $(rows)"

# judge SUBJECT FROM TO [all]: each number FROM..TO is in one message of the
# subject, no two messages have one id, and with `all` no other number is in one
judge(){
  python3 - "$NP_PORT" "$@" <<'PY'
import base64, collections, json, socket, sys
port, subject, first, last = int(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
every = sys.argv[5:] == ["all"]
s = socket.create_connection(("127.0.0.1", port), timeout=20)
f = s.makefile("rb")
f.readline()
s.sendall(b'CONNECT {"verbose":false,"pedantic":false,"headers":true}\r\nSUB _INBOX.judge 1\r\n')
def ask(request):
    body = json.dumps(request).encode()
    s.sendall(b"PUB $JS.API.STREAM.MSG.GET.VEJAS _INBOX.judge %d\r\n%s\r\n" % (len(body), body))
    while True:
        words = f.readline().split()
        if words[:1] == [b"MSG"]:
            return json.loads(f.read(int(words[-1]) + 2)[:-2])
seen, ids, at = collections.Counter(), set(), 1
while True:
    answer = ask({"seq": at, "next_by_subj": subject})
    if "message" not in answer:
        break
    message = answer["message"]
    at = message["seq"] + 1
    n = json.loads(base64.b64decode(message["data"]))["n"]
    headers = base64.b64decode(message.get("hdrs", "")).decode()
    ids.add(next(line for line in headers.split("\r\n") if line.startswith("Nats-Msg-Id:")))
    if every or first <= n <= last:
        seen[n] += 1
wanted = set(range(first, last + 1))
lost = sorted(wanted - set(seen))
twice = sorted(n for n, count in seen.items() if count > 1)
others = sorted(set(seen) - wanted)
total = sum(seen.values())
print(f"{total} messages, {len(seen)} numbers, {len(lost)} lost {lost[:5]}, {len(twice)} twice {twice[:5]}, {len(others)} not committed {others[:5]}")
sys.exit(0 if not (lost or twice or others) and len(ids) >= total else 1)
PY
}
GOT=$(judge vx.sqlpoll.out 1 2000 all) && ok "each committed row is one message: $GOT" || ko "the stream has: $GOT"
[ "$(rows)" = 0 ] && ok "the table is empty" || ko "$(rows) rows are left"
echo "   ($((($(now_ms) - BEGAN) / 1000)) s for the rows)"

echo "── a row that is larger than a message"
SENT=$(messages vx.sqlpoll.out)
sql $DB "insert into outbox (n, body) select n, case when n = 5001 then repeat('x', 2000000) end from generate_series(5001, 5021) n"
wait_for 30 logged 'a message of the bus takes' && ok "the unit says which row is too large" || ko "nothing says that a row is too large"
logged 'row 1 of the take (n "5001") is ' && ok "by its place in the take and its key" || ko "the row is not named"
sleep 2
[ "$(messages vx.sqlpoll.out)" = "$SENT" ] && [ "$(rows)" = 21 ] \
  && ok "the 20 rows behind it wait, and nothing of the take is published" || ko "rows: $(rows) of 21"
sql $DB "update outbox set body = 'short' where n = 5001"
wait_for 30 emptied || ko "the rows are left: $(rows)"
GOT=$(judge vx.sqlpoll.out 5001 5021) && ok "all of them pass once it is shorter: $GOT" || ko "the stream has: $GOT"

echo "── a statement that only reads"
cat > "$S/history/connectors/reads-db.vjs" <<V
driver "sql-poll"
URL = "postgres://$PGHOST:$PGPORT/$DB"
USERNAME = "e2e_poller"
PASSWORD = secret("e2e/poller")
TLS = false
SQL = "select id from reading order by id"
SUBJECT = "vx.sqlpoll.read"
INTERVAL_SECS = 1
V
curl -s -m 30 -X POST $H/reload > /dev/null
wait_for 30 logged 'SQL gives rows and writes nothing' && sleep 2 && [ "$(messages vx.sqlpoll.read)" = 0 ] \
  && ok "it is refused, with the two forms, and nothing is published" \
  || ko "a statement that only reads: $(messages vx.sqlpoll.read) messages"
rm "$S/history/connectors/reads-db.vjs"
curl -s -m 30 -X POST $H/reload > /dev/null

echo "── the role has another password, and the secret later"
sql postgres "alter role e2e_poller password '$SECOND'"
# a connection that is open would go on
sql postgres "select pg_terminate_backend(pid) from pg_stat_activity where usename = 'e2e_poller'" > /dev/null
sql $DB "insert into outbox (n) select generate_series(2001, 2020)"
wait_for 20 logged 'password authentication failed' && sleep 1 && [ "$(rows)" = 20 ] \
  && ok "the login is refused, and the rows wait" || ko "the rows do not wait: $(rows)"
curl -s -m 10 $H/events > "$S/events"
curl -s -m 10 $H/topology > "$S/topology"
matches -F 'password authentication failed' < "$S/events" && ok "the events hold the failure of the login" \
  || ko "the events have no failure of the login"
GOT=$(curl -s -m 10 -H 'Content-Type: application/json' -d "{\"ref\": \"e2e/poller\", \"value\": \"$SECOND\"}" \
  -o /dev/null -w '%{http_code}' $H/secrets/set)
[ "$GOT" = 200 ] && ok "the secret is changed" || ko "the secret is not changed: $GOT"
wait_for 60 emptied && ok "the 20 rows are taken" || ko "rows are left: $(rows)"
GOT=$(judge vx.sqlpoll.out 2001 2020) || true
matches -F '0 lost [], 0 twice []' <<<"$GOT" && ok "each is one message" || ko "the stream has: $GOT"

echo "── no password, no address of a database"
cat > "$S/history/connectors/url-db.vjs" <<V
driver "sql-poll"
URL = "postgres://e2e_poller:$IN_URL@$PGHOST:$PGPORT/$DB"
USERNAME = "e2e_poller"
TLS = false
SQL = "delete from outbox returning n"
SUBJECT = "vx.sqlpoll.url"
V
curl -s -m 30 -X POST $H/reload > /dev/null
wait_for 20 logged 'URL holds a user or a password' && ok "a password in the URL is refused" \
  || ko "a password in the URL is not refused"
curl -s -m 10 $H/events >> "$S/events"
curl -s -m 10 $H/topology >> "$S/topology"
for f in rt.log events topology record; do
  found=""
  for text in "$FIRST" "$SECOND" "$IN_URL" "postgres://$PGHOST:$PGPORT"; do
    if matches -F -- "$text" < "$S/$f"; then found="$found $text"; fi
  done
  [ -s "$S/$f" ] && [ -z "$found" ] && ok "$f: neither a password nor a database's URL" || ko "$f is empty or holds:$found"
done

if [ $fail = 0 ]; then
  echo "A CONNECTOR TAKES THE ROWS OF A TABLE AS THE GUIDE SAYS"
else
  tail -40 "$S/rt.log"
  echo "SQL-POLL REGRESSION — do not ship"
fi
exit $fail
