#!/bin/bash
# Turns at the times of a calendar: a tick at the next minute, what was missed
# ("last", "all", "none"), what an edit keeps and what starts again, a poll's
# turn that fails and is taken again (it waits a minute for that), and each
# block of the guide "Work at given times". Records with an old `due` are put
# in the bucket before a start: nothing waits for a given hour.
#   e2e/calendar.sh            (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; RT2=""; NP=""; SUB=""; WEB=""
trap 'kill $RT $RT2 $NP $SUB $WEB 2>/dev/null; wait $RT $RT2 $NP $SUB $WEB 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

URL=nats://127.0.0.1:32700; H=127.0.0.1:32701; H2=127.0.0.1:32702
ports_free 32700 32701 32702 32703 || exit 1
mkdir -p "$R/connectors" "$R/flows"
ZONE=Europe/Paris
# an hour of the zone that is half a day away, so that no turn comes while this runs
HOUR=$(python3 -c 'import datetime, zoneinfo; print((datetime.datetime.now(zoneinfo.ZoneInfo("Europe/Paris")).hour + 12) % 24)')

unit(){ # NAME MORE...
  local name=$1; shift
  { echo "# connector: $name"; echo 'driver "timer"'; echo "SUBJECT = \"vx.e2e.$name\""; printf '%s\n' "$@"; } > "$R/connectors/$name.vjs"
}
daily(){ unit "$1" "CRON = \"0 $HOUR * * *\"" "TIMEZONE = \"$ZONE\"" "${@:2}"; }
daily last
daily all 'MISSED = "all"' 'PAYLOAD = {"job": "orders"}'
daily none 'MISSED = "none"'
daily other 'MISSED = "all"'
unit every 'CRON = "* * * * *"' "TIMEZONE = \"$ZONE\""
# once a year: its calendar cannot be what takes a turn again a minute later
year=('CRON = "0 0 1 1 *"' "TIMEZONE = \"$ZONE\"")
{ printf '%s\n' '# connector: yearpoll' 'driver "http-poll"' 'URL = "http://127.0.0.1:32703/"' 'SUBJECT = "vx.e2e.yearpoll"' "${year[@]}"; } > "$R/connectors/yearpoll.vjs"
{ printf '%s\n' '# connector: yearrun' 'driver "exec-source"' "CMD = \"echo run >> $S/runs; exit 1\"" 'SUBJECT = "vx.e2e.yearrun"' "${year[@]}"; } > "$R/connectors/yearrun.vjs"
unit bad 'CRON = "0 6 * *"' "TIMEZONE = \"$ZONE\""
# the blocks of the guide: its manifests and its flow
guide=docs/book/src/guides/calendar.md
block(){ awk -v want="$1" '/^```vjs$/{n++; on=(n==want); next} /^```$/{on=0} on' "$guide"; }
[ "$(grep -c '^```vjs$' "$guide")" = 3 ] || ko "the guide has $(grep -c '^```vjs$' "$guide") blocks of vjs, this script plays 3"
block 1 > "$R/connectors/orders_timer.vjs"
block 2 > "$R/flows/yesterdays_orders.vjs"
mkdir -p "$S/in"; block 3 | sed "s|file:///data/in|file://$S/in|" > "$R/connectors/partner_files.vjs"

# a system that does not answer the first request, and does the next ones
python3 -I -c '
import http.server, sys, time
class Answer(http.server.BaseHTTPRequestHandler):
    asked = 0
    def do_GET(self):
        Answer.asked += 1
        with open(sys.argv[1], "a") as log:
            log.write(f"{int(time.time())}\n")
        self.send_response(503 if Answer.asked == 1 else 200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b"{}")
    def log_message(self, *args):
        pass
http.server.HTTPServer(("127.0.0.1", 32703), Answer).serve_forever()' "$S/asked" & WEB=$!
: > "$S/asked"; : > "$S/runs"
nats-server -js -sd "$S/n" -a 127.0.0.1 -p 32700 > /dev/null 2>&1 & NP=$!
for _ in $(seq 1 50); do nats -s $URL server check connection > /dev/null 2>&1 && break; sleep 0.1; done
# one line for each message of a unit's subject
for name in last all none other every yearpoll; do
  nats -s $URL sub --raw "*.e2e.$name" > "$S/$name.bus" 2> /dev/null & SUB="$SUB $!"
done

start(){
  NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=$H "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 1 100); do curl -sf -m 1 -o /dev/null "http://$H/readyz" && return; sleep 0.1; done
}
stop(){ kill $RT 2>/dev/null; wait $RT 2>/dev/null; RT=""; }
said(){ grep -aF "[connector:$1] " "$S/rt.log" | matches -F -- "$2"; }
bucket(){ nats -s $URL kv ls --names 2>/dev/null | grep -m1 '_OFFSETS$'; }
key(){ nats -s $URL kv ls "$(bucket)" 2>/dev/null | grep -m1 "^schedule\..*$1\$"; }
record(){ nats -s $URL kv get "$(bucket)" "$(key "$1")" --raw 2>/dev/null; }
# the ticks of a unit, as their dates
dates(){ grep -ao '"date":"[0-9-]*"' "$S/$1.bus" | cut -d'"' -f4 | tr '\n' ' '; }

echo "── the first start waits for the calendar"
: > "$S/rt.log"
start
for name in last all none other yearpoll yearrun; do wait_for 20 record $name || ko "no record for $name: $(grep -a "$name" "$S/rt.log" | tail -2 | cut -c1-200)"; done
said every 'timer "* * * * *" (Europe/Paris) -> ' && said every ', next 20' && said every ' +0' \
  && ok "the line of a start says the calendar and the next turn" || ko "line: $(grep -a 'connector:every' "$S/rt.log" | head -2 | cut -c1-200)"
grep -aF 'connector:bad: CRON "0 6 * *": 4 fields where there are five' "$S/rt.log" | matches . \
  && ok "a calendar that is refused says why, and what to write" || ko "bad: $(grep -a 'connector:bad' "$S/rt.log" | head -2 | cut -c1-200)"
[ -z "$(dates last)$(dates all)$(dates none)" ] && ok "no tick before the calendar's time" || ko "ticks at the first start"
curl -s "http://$H/topology" | python3 -c '
import json, sys
units = {u["name"]: u for u in json.load(sys.stdin)["connectors"]}
turns = units["connector:last"]["turns"]
sys.exit(not ("last" not in turns and turns["next"][10] == "T" and turns["next"][-6] in "+-"))' \
  && ok "the topology says the next turn" || ko "topology: $(curl -s "http://$H/topology" | head -c 300)"
curl -sf -o /dev/null "http://$H/healthz" && stop

echo "── what was missed"
old=$(now_ms -259200000)  # three days ago
for name in last all none other; do
  record $name | python3 -c 'import json, sys; r = json.load(sys.stdin); r["due"] = int(sys.argv[1]); print(json.dumps(r))' "$old" > "$S/rec"
  nats -s $URL kv put "$(bucket)" "$(key $name)" "$(cat "$S/rec")" > /dev/null
done
# what the three days held, by the clocks of the zone
long_ago=$(now_ms -63072000000)  # two years
for name in yearpoll yearrun; do
  record $name | python3 -c 'import json, sys; r = json.load(sys.stdin); r["due"] = int(sys.argv[1]); print(json.dumps(r))' "$long_ago" > "$S/rec"
  nats -s $URL kv put "$(bucket)" "$(key $name)" "$(cat "$S/rec")" > /dev/null
done
want=$(python3 -c '
import datetime as d, sys, zoneinfo
z = zoneinfo.ZoneInfo("Europe/Paris")
now, old = d.datetime.now(z), d.datetime.fromtimestamp(int(sys.argv[1]) / 1000, z)
days = (old.date() + d.timedelta(n) for n in range(5))
turns = (d.datetime.combine(day, d.time(int(sys.argv[2])), z) for day in days)
print("".join(f"{t.date()} " for t in turns if old < t <= now))' "$old" "$HOUR")
echo 'PAYLOAD = {"job": "orders", "edited": true}' > "$S/edit"
sed -i "s/^PAYLOAD = .*/$(cat "$S/edit")/" "$R/connectors/all.vjs"
sed -i "s/^CRON = .*/CRON = \"30 $HOUR * * *\"/" "$R/connectors/other.vjs"
start
wait_for 20 said none 'passed over' || ko "no line for none"
wait_for 20 sh -c "[ \$(grep -c date '$S/all.bus') -ge $(echo $want | wc -w) ]"
sleep 2
[ "$(dates all)" = "$want" ] && ok "\"all\": one tick for each day, the oldest first" || ko "all: '$(dates all)' for '$want'"
grep -a '"edited":true' "$S/all.bus" | matches '"job":"orders"' && ok "an edit of PAYLOAD keeps the schedule" || ko "the edited payload is in no tick"
[ "$(dates last)" = "$(echo $want | awk '{print $NF}') " ] && said last 'one tick is sent, that of the last' \
  && ok "\"last\": one tick, that of the latest turn" || ko "last: '$(dates last)' for '$want'"
[ -z "$(dates none)" ] && said none "passed over $(echo $want | wc -w) turns, from " && said none '(MISSED "none")' \
  && ok "\"none\": no tick, and a line" || ko "none: '$(dates none)', $(grep -a 'connector:none' "$S/rt.log" | tail -2 | cut -c1-200)"
[ -z "$(dates other)" ] && record other | matches -F "30 $HOUR * * * $ZONE" \
  && ok "another calendar starts again" || ko "other: '$(dates other)' $(record other)"

echo "── a turn that fails is taken again"
wait_for 20 said yearpoll 'is not over: it is taken again at ' && record yearpoll | matches "\"due\": *$long_ago[,}]" \
  && ok "a poll that fails says when it asks again, and the record stays" \
  || ko "failed turn: $(grep -a 'connector:yearpoll' "$S/rt.log" | tail -2 | cut -c1-200) $(record yearpoll)"
wait_for 90 sh -c "[ \$(wc -l < '$S/asked') -ge 2 ] && grep -q . '$S/yearpoll.bus'"
sleep 1
apart=$(awk 'NR==1{a=$1} NR==2{print $1-a}' "$S/asked")
[ "$(wc -l < "$S/asked")" -eq 2 ] && [ "${apart:-0}" -ge 55 ] && [ "$apart" -le 90 ] && [ "$(wc -l < "$S/yearpoll.bus")" -eq 1 ] \
  && ok "it asks again a minute later, and one message is sent" \
  || ko "$(wc -l < "$S/asked") requests, ${apart:-no} s apart, $(wc -l < "$S/yearpoll.bus") messages"
! record yearpoll | matches "\"due\": *$long_ago[,}]" && ok "the turn that went through is kept" || ko "record: $(record yearpoll)"
[ "$(wc -l < "$S/runs")" -eq 1 ] && ! record yearrun | matches "\"due\": *$long_ago[,}]" \
  && ok "an exec-source that fails is not run again" || ko "$(wc -l < "$S/runs") runs, $(record yearrun)"

echo "── a tick at the next minute, from one instance of two"
NATS_URL=$URL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=$H2 "$BIN" >> "$S/rt2.log" 2>&1 & RT2=$!
wait_for 75 grep -q date "$S/every.bus"
sleep 3
grep -a . "$S/every.bus" | matches -E '"ts":"20[0-9-]{8}T[0-9]{2}:[0-9]{2}:00Z"' && [ -n "$(dates every)" ] \
  && ok "a tick with its ts at a whole minute, and its date" || ko "every: $(head -2 "$S/every.bus")"
stored=$(nats -s $URL stream subjects "$(bucket | sed 's/_OFFSETS$//')" '*.e2e.every' --json 2>/dev/null | python3 -c 'import json, sys; print(sum(json.load(sys.stdin).values()))')
ticks=$(grep -ao '"ts":"[^"]*"' "$S/every.bus" | sort -u | wc -l)
[ "$stored" = "$ticks" ] && ok "two instances: one message a tick" || ko "$stored messages for $ticks ticks"

echo "── the guide"
said orders_timer 'timer "0 6 * * MON-FRI" (Europe/Paris) -> ' && said orders_timer '.orders.daily, next 20' \
  && ok "its timer starts, and says its line" || ko "orders_timer: $(grep -a 'connector:orders_timer' "$S/rt.log" | tail -2 | cut -c1-200)"
said partner_files '"*/5 6-8 * * MON-FRI" (Europe/Paris)' && ok "its file-poll starts" || ko "partner_files: $(grep -a 'partner_files' "$S/rt.log" | tail -2 | cut -c1-200)"
echo '{"date": "2027-01-04"}' > "$S/day.json"
NATS_URL=$URL VEJAS_ROOT="$R" "$BIN" vjs-run "$R/flows/yesterdays_orders.vjs" "$S/day.json" 2>/dev/null > "$S/ran"
want_line=$(grep -m1 '^emit vx.orders.wanted' "$guide")
matches -F -x -- "$want_line" < "$S/ran" && ok "its flow gives what the page says" || ko "flow: $(cat "$S/ran")"

[ $fail -eq 0 ] && echo "TURNS COME AT THE TIMES OF THEIR CALENDAR" || echo "CALENDAR CHECKS FAILED"
exit $fail
