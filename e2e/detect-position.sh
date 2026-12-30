#!/bin/bash
# A detect unit with state reads its stream from where its engine stands: each
# event once, in the stream's order, whatever becomes of a delivery, of the
# bus or of the rule. detect:total counts the events of an hour, and what it
# counted is held against what it was given to read. detect:pairs alerts on
# each pair of events, and an alert it raises again is a copy that the stream
# drops, by its id (ADR-0043).
#
#   P1 a delivery lost     another reader takes deliveries of the unit's
#                          consumer and acks none, as a connection that ends
#                          loses them: the unit says which never came, starts
#                          again after what its engine holds, and counts every
#                          event once
#   P2 the bus killed      the server is killed (kill -9) KILLS times under
#                          load, and started again: the unit counts every event
#                          that the stream holds, once
#   P3 a rule put back     detect:pairs is edited, then put back as it was, with
#                          pairs published before, between and after: each
#                          alerts once, under the rule of its time, also when
#                          the snapshot of before the edit is still in the
#                          store
#   P4 the stream cut back the bus is killed, and the stream's files are those
#                          of a copy taken 30 events before, while the server
#                          still knows the consumers as they were: the stream
#                          gives the sequences of those 30 to others. The unit
#                          says it, counts it in streams_reset, and counts the
#                          30 it had read and the 40 published since, once
#                          each, over a stop and a start too. Then twice in a
#                          row, with nothing for the unit in between: it still
#                          knows the message it stands at
#   P5 the runtime killed  kill -9 between the alerts and the next snapshot:
#                          the unit raises them all again, the stream drops
#                          each copy, and vejas_emit_duplicates_total counts
#                          them. Three alerts that say the same, two raised by
#                          one message and one by another, are all kept. The 40
#                          alerts that one message raises as it passes 40
#                          deadlines are the same, whatever their order
#   P6 no confirmation     the bus stores the alerts, and is killed (kill -9)
#                          before its answers reach the unit: the unit starts
#                          again from its last snapshot and raises them again,
#                          and each pair has one alert on the stream
#   P7 deliveries made     the unit's acks are lost on their way for longer
#      again               than the ack wait: the server gives 100 messages
#                          again, and the unit acks them and counts each once
#   P8 what went unread    others publish while the units are quiet, and the
#                          stream is purged: their next start says nothing. 20
#                          messages purged while the runtime was down are said,
#                          and counted, at the start that finds them gone, by
#                          a unit whose rule was edited meanwhile too
#   P9 unreadable headers  messages under headers that the NATS client cannot
#                          read, one with nothing behind it, then two among
#                          pairs: each is a dead letter, which says why, and
#                          each pair alerts once
#
# Throwaway nats(-js)+runtime on their own ports; teardown by captured PID.
#   e2e/detect-position.sh   (after cargo build --release --manifest-path core/Cargo.toml)
#   VEJAS_BIN=path e2e/detect-position.sh     another build of the runtime
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
BIN="${VEJAS_BIN:-$BIN}"
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path core/Cargo.toml" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
KILLS="${KILLS:-3}"
NATS_P=25398; HTTP_P=25399; PROXY_P=25397
ports_free "$NATS_P" "$HTTP_P" "$PROXY_P" || exit 1
API="http://127.0.0.1:$HTTP_P"
STREAM=TPOSITION
WORK="$(mktemp -d)"
ROOT="$WORK/root"; mkdir -p "$ROOT/detects"
NATS_PID=""; RT_PID=""; LOAD_PID=""; PROXY_PID=""; TAKE_PID=""
RT_NATS_P=$NATS_P; SNAPSHOT_SECS=1; SNAPSHOT_ACKS=10000; LEASE_SECS=5
fail=0
ok()   { echo "  ✓ $1"; }
bad()  { echo "  ✗ $1"; fail=1; }
cleanup() {
  for p in "$LOAD_PID" "$TAKE_PID" "$RT_PID" "$NATS_PID" "$PROXY_PID"; do [ -n "$p" ] && kill "$p" 2>/dev/null; done
  wait 2>/dev/null
  rm -rf "$WORK"
}
trap cleanup EXIT

cat > "$ROOT/detects/total.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Ev:
    phase: int

stream Evs = Ev
    .from(Bus, topic: "vxp.ev.*")

stream Total = Ev
    .window(1h)
    .aggregate(n: count(), phase: max(phase))
    .emit(n: n, phase: phase)
    .to(Bus, topic: "vxp.totals")
VPL

# pairs_rule NAME: detect:pairs, whose alerts say NAME
pairs_rule() {
  cat > "$ROOT/detects/pairs.vpl" <<VPL
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Opened:
    id: str
event Closed:
    id: str

stream Opens = Opened
    .from(Bus, topic: "vxp.opened")

stream Closes = Closed
    .from(Bus, topic: "vxp.closed")

stream Pairs = Opened as o
    -> Closed where id == o.id as c
    .within(10m)
    .emit(rule: "$1", id: c.id)
    .to(Bus, topic: "vxp.pairs")
VPL
}

# open_rule: detect:open alerts on a host that logs in and does not log out
# within 10 s
open_rule() {
  cat > "$ROOT/detects/open.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Login:
    host: str
event Logout:
    host: str

stream Logins = Login
    .from(Bus, topic: "vxp.login")

stream Logouts = Logout
    .from(Bus, topic: "vxp.logout")

pattern StillIn =
    Login as i
    -> NOT Logout where host == i.host
    within 10s
    partition by host

stream Open = StillIn
    .emit(host: i.host)
    .to(Bus, topic: "vxp.open")
VPL
}

# bus.py COMMAND ...: what the script asks of the bus, over the NATS protocol
# with no client library.
#   events PHASE HOUR FROM N RATE   N events of a phase, RATE a second, from
#                                   the FROMth on: 5 ms of the hour apart. It
#                                   connects again when the bus is killed, and
#                                   does not know which were stored
#   close PHASE HOUR                an event two hours later: the hour is over
#   pairs PREFIX N                  N pairs, each message stored before the next
#   alike ID                        two messages of one time that alert on ID:
#                                   the first ends two pairs, the other one
#   odd ID HEADER                   an event that opens a pair, under a header
#                                   that is not UTF-8 (latin1), or whose name
#                                   holds a space (space)
#   sessions N                      N hosts log in, log out, then log in again,
#                                   the last first
#   later                           another host logs out, then in, 100 s later:
#                                   the login passes every deadline
#   others N                        N messages that are no unit's
#   held SUBJECT                    how many messages the stream holds on it
#   read SUBJECT FIELD...           their fields, a line each
#   take CONSUMER N                 take N of its deliveries, and ack none
#   idle UNIT                       the unit's one consumer waits for nothing
#   again UNIT                      how many messages in hand it gave again
#   purge                           take every message off the stream
#   end [SUBJECT]                   the last sequence, of a subject or of all
#   keep UNIT FILE                  the unit's snapshots as the store has them
#   put FILE                        put those back
#   proxy PORT SUBJECT TEXT FILE    pass the connections of PORT on to the bus.
#                                   Once a consumer's delivery on SUBJECT that
#                                   says TEXT has passed, its client gets
#                                   nothing more from the bus, which still gets
#                                   what the client sends. It does so once: the
#                                   connections made after that pass whole.
#                                   While FILE exists, the clients' acks are
#                                   lost
cat > "$WORK/bus.py" <<'PY'
import base64, json, os, re, socket, sys, threading, time
PORT, STREAM, command, args = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4:]


class Bus:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", PORT), timeout=20)
        self.f = self.s.makefile("rb")
        self.f.readline()
        self.s.sendall(b'CONNECT {"verbose":false,"pedantic":false,"headers":true}\r\nSUB _INBOX.e2e.> 1\r\nPING\r\n')
        while self.f.readline().strip() != b"PONG":
            pass

    @staticmethod
    def frame(subject, data, reply=""):
        body = json.dumps(data).encode()
        return f"PUB {subject} {reply} {len(body)}\r\n".encode() + body + b"\r\n"

    def next(self):
        """The next message of the inbox: its reply subject, its status, its body."""
        while True:
            line = self.f.readline()
            if not line:
                raise OSError("the bus closed the connection")
            head = line.split()
            if head and head[0] == b"PING":
                self.s.sendall(b"PONG\r\n")
            elif head and head[0] in (b"MSG", b"HMSG"):
                extra = 2 if head[0] == b"HMSG" else 1
                raw = self.f.read(int(head[-1]) + 2)[:-2]
                cut = int(head[-2]) if extra == 2 else 0
                reply = head[3].decode() if len(head) > 3 + extra else ""
                status = raw[:cut].split(b"\r\n")[0].split()[1:2]
                return reply, (status or [b""])[0].decode(), raw[cut:]

    def ask(self, subject, data):
        self.s.sendall(self.frame(subject, data, "_INBOX.e2e.a"))
        _, status, body = self.next()
        return json.loads(body) if body else {"error": {"code": status}}

    def js(self, api, data=None):
        return self.ask(f"$JS.API.{api}", data or {})


def iso(t):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t)) + f".{int(t * 1000) % 1000:03d}Z"


def event(phase, at):
    return Bus.frame(f"vxp.ev.p{phase}", {"phase": phase, "@timestamp": iso(at)})


if command == "events":
    phase, hour, first, n, rate = int(args[0]), int(args[1]), int(args[2]), int(args[3]), float(args[4])
    bus, i, t0 = None, 0, time.monotonic()
    while i < n:
        try:
            bus = bus or Bus()
            due = min(n, int((time.monotonic() - t0) * rate) + 1)
            bus.s.sendall(b"".join(event(phase, hour + (first + k) * 0.005) for k in range(i, due)))
            i = max(i, due)
        except OSError:
            bus = None
        time.sleep(0.02)
    if bus:
        bus.s.sendall(b"PING\r\n")
        while bus.f.readline().strip() != b"PONG":
            pass
elif command == "close":
    # phase 0: the hour that this one opens is no phase's
    print(Bus().ask("vxp.ev.end", {"phase": 0, "@timestamp": iso(int(args[1]) + 2 * 3600)}).get("seq"))
elif command == "pairs":
    bus = Bus()
    for i in range(int(args[1])):
        for subject in ("vxp.opened", "vxp.closed"):
            assert "seq" in bus.ask(subject, {"id": f"{args[0]}{i}", "@timestamp": iso(time.time())}), "not stored"
elif command == "alike":
    bus, at = Bus(), iso(time.time())
    for step in ("opened", "opened", "closed", "opened", "closed"):
        assert "seq" in bus.ask(f"vxp.{step}", {"id": args[0], "@timestamp": at}), "not stored"
elif command == "odd":
    # a producer that checks nothing of the headers it writes
    head = {"latin1": b"NATS/1.0\r\nSource: caf\xe9\r\n\r\n", "space": b"NATS/1.0\r\nSource Host: web1\r\n\r\n"}[args[1]]
    body, bus = json.dumps({"id": args[0], "@timestamp": iso(time.time())}).encode(), Bus()
    bus.s.sendall(b"HPUB vxp.opened _INBOX.e2e.a %d %d\r\n" % (len(head), len(head) + len(body)) + head + body + b"\r\n")
    assert "seq" in json.loads(bus.next()[2]), "not stored"
elif command in ("sessions", "later"):
    bus, t0 = Bus(), time.time() - 3600
    if command == "sessions":
        hosts = range(int(args[0]))
        steps = [("login", h, h / 20) for h in hosts] + [("logout", h, 3 + h / 20) for h in hosts]
        steps += [("login", h, 6 + at / 20) for at, h in enumerate(reversed(hosts))]
    else:
        steps = [("logout", "other", 100), ("login", "other", 100)]
    for step, host, at in steps:
        assert "seq" in bus.ask(f"vxp.{step}", {"host": f"h{host}", "@timestamp": iso(t0 + at)}), "not stored"
elif command == "held":
    print((Bus().js(f"STREAM.INFO.{STREAM}", {"subjects_filter": args[0]})["state"].get("subjects") or {}).get(args[0], 0))
elif command == "read":
    bus, seq = Bus(), 1
    while True:
        got = bus.js(f"STREAM.MSG.GET.{STREAM}", {"seq": seq, "next_by_subj": args[0]})
        if "message" not in got:
            break
        said = json.loads(base64.b64decode(got["message"]["data"]))
        print(*(said.get(field) for field in args[1:]))
        seq = got["message"]["seq"] + 1
elif command == "take":
    bus, n = Bus(), int(args[1])
    bus.s.sendall(Bus.frame(f"$JS.API.CONSUMER.MSG.NEXT.{STREAM}.{args[0]}", {"batch": n, "expires": 10**10}, "_INBOX.e2e.t"))
    print("asked", flush=True)
    for _ in range(n):
        reply, status, _ = bus.next()
        assert reply, f"no message: {status}"
        print(reply.split(".")[6], flush=True)
elif command in ("idle", "again"):
    all_ = Bus().js(f"CONSUMER.LIST.{STREAM}").get("consumers") or []
    unit = [c for c in all_ if (c["config"].get("metadata") or {}).get("vejas_unit") == args[0]]
    if command == "again":
        print(*(c["num_redelivered"] for c in unit))
    else:
        sys.exit(0 if len(unit) == 1 and unit[0]["num_pending"] == 0 and unit[0]["num_ack_pending"] == 0 else 1)
elif command == "others":
    bus = Bus()
    for _ in range(int(args[0])):
        assert "seq" in bus.ask("vxp.other", {}), "not stored"
elif command == "purge":
    assert Bus().js(f"STREAM.PURGE.{STREAM}").get("success"), "not purged"
elif command == "end":
    bus = Bus()
    print(bus.js(f"STREAM.MSG.GET.{STREAM}", {"last_by_subj": args[0]})["message"]["seq"] if args else bus.js(f"STREAM.INFO.{STREAM}")["state"]["last_seq"])
elif command == "keep":
    bus, seq, held, store = Bus(), 1, [], "TPOSITION_DETECT_STATE"
    while "message" in (got := bus.js(f"STREAM.MSG.GET.OBJ_{store}", {"seq": seq, "next_by_subj": f"$O.{store}.>"})):
        held.append(got["message"])
        seq = held[-1]["seq"] + 1
    said = {m["subject"]: json.loads(base64.b64decode(m["data"])) for m in held if m["subject"].startswith(f"$O.{store}.M.")}
    theirs = {subject: d["nuid"] for subject, d in said.items() if d["name"].startswith(args[0] + "/")}
    chunks = {f"$O.{store}.C.{nuid}" for nuid in theirs.values()}
    json.dump([m for m in held if m["subject"] in chunks or m["subject"] in theirs], open(args[1], "w"))
    print(len(theirs))
elif command == "put":
    bus = Bus()
    for m in json.load(open(args[0])):
        body = base64.b64decode(m["data"])
        bus.s.sendall(f"PUB {m['subject']} _INBOX.e2e.a {len(body)}\r\n".encode() + body + b"\r\n")
        assert "seq" in json.loads(bus.next()[2]), "not stored"
elif command == "proxy":
    last = re.compile(rb"MSG %s \S+ \$JS\.ACK\.[^\r]*\r\n[^\r]*%s" % (re.escape(args[1].encode()), re.escape(args[2].encode())))
    armed = [True]

    def pump(src, dst, from_bus):
        passed, tail = False, b""
        try:
            while data := src.recv(65536):
                if not from_bus and os.path.exists(args[3]):
                    data = data.replace(b"PUB $JS.ACK.", b"PUB $JS.LOST.")
                if not passed:
                    dst.sendall(data)
                if from_bus and armed and last.search(tail + data):
                    passed = armed.pop()
                tail = (tail + data)[-1000:]
        except OSError:
            pass
        for s in (src, dst):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    door = socket.create_server(("127.0.0.1", int(args[0])))
    while True:
        client, _ = door.accept()
        try:
            to_bus = socket.create_connection(("127.0.0.1", PORT), timeout=5)
        except OSError:
            client.close()
            continue
        to_bus.settimeout(None)
        threading.Thread(target=pump, args=(client, to_bus, False), daemon=True).start()
        threading.Thread(target=pump, args=(to_bus, client, True), daemon=True).start()
PY
bus() { python3 "$WORK/bus.py" "$NATS_P" "$STREAM" "$@"; }
# bus_beside COMMAND ...: the same, beside the script; BESIDE_PID is the
# command's own process, to be stopped by the script's end
bus_beside() { python3 "$WORK/bus.py" "$NATS_P" "$STREAM" "$@" & BESIDE_PID=$!; }

start_bus() {
  "$NATSD" -js -sd "$WORK/js" -a 127.0.0.1 -p "$NATS_P" >> "$WORK/nats.log" 2>&1 & NATS_PID=$!
  eventually 15 up || { echo "nats never answered: $(tail -3 "$WORK/nats.log")"; exit 1; }
}
up() { bus end > /dev/null 2>&1 || (exec 3<>"/dev/tcp/127.0.0.1/$NATS_P") 2>/dev/null; }
end_bus() { kill "$1" "$NATS_PID" 2>/dev/null; wait "$NATS_PID" 2>/dev/null; NATS_PID=""; }
start_rt() {
  env VEJAS_ROOT="$ROOT" NATS_URL="nats://127.0.0.1:$RT_NATS_P" VEJAS_STREAM="$STREAM" VEJAS_SUBJECT_ROOT=vxp \
    VEJAS_HTTP_ADDR="127.0.0.1:$HTTP_P" VEJAS_ACK_WAIT_SECS=2 VEJAS_SNAPSHOT_SECS="$SNAPSHOT_SECS" \
    VEJAS_SNAPSHOT_ACKS="$SNAPSHOT_ACKS" VEJAS_LEASE_TTL_SECS="$LEASE_SECS" \
    VEJAS_IDLE_CLOSE_SECS=0 "$BIN" >> "$WORK/rt.log" 2>&1 & RT_PID=$!
  eventually 30 running || { echo "the units never ran: $(tail -5 "$WORK/rt.log")"; exit 1; }
}
stop_rt() { kill "$RT_PID" 2>/dev/null; wait "$RT_PID" 2>/dev/null; RT_PID=""; }
eventually() { # seconds command...: true once the command is, false after the seconds
  local deadline=$((SECONDS+$1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.2; done
}
# unit NAME FIELD: what /topology says of a detect unit
unit() {
  curl -s --max-time 5 "$API/topology" | python3 -c "
import json, sys
print({d['name']: d for d in json.load(sys.stdin)['detects']}.get(sys.argv[1], {}).get(sys.argv[2]))" "$1" "$2" 2>/dev/null
}
# stands UNIT SEQ: its last snapshot stands at this sequence of the stream, or past it
stands() { [ "$(curl -s "$API/metrics" | grep -F "vejas_snapshot_seq{unit=\"$1\"} " | awk '{print $2 + 0}')" -ge "$2" ] 2>/dev/null; }
running() { [ "$(unit detect:total status)" = running ] && [ "$(unit detect:pairs status)" = running ]; }
idle() { running && bus idle detect:total 2>/dev/null; }
# settled: detect:total read all that the stream holds for it, and stays so
settled() { idle && sleep 0.7 && idle; }
resets() { curl -s "$API/metrics" | grep -F 'vejas_detect_losses_total{unit="detect:total",kind="streams_reset"} ' | awk '{print $2}'; }
# counted PHASE: what detect:total counted of a phase's hour, once it is over
counted() { bus read vxp.totals phase n | awk -v p="$1" '$1 + 0 == p {print $2 + 0}' | tr '\n' ' ' | sed 's/ $//'; }
has_counted() { [ -n "$(counted "$1")" ]; }
diag() { echo "    log:"; grep -E 'detect:' "$WORK/rt.log" | tail -14 | cut -c1-260 | sed 's/^/      /'; }
# total PHASE HOUR WANTED: the hour is over, and the unit counted WANTED events of it
total() {
  bus close "$1" "$2" > /dev/null
  eventually 20 has_counted "$1"
  local got; got="$(counted "$1")"
  if [ "$got" = "$3" ]; then ok "it counted the $3 events, once each"; else bad "it counted ${got:-nothing} for $3 events"; diag; fi
}

HOUR=$(( ($(date +%s) / 3600 - 96) * 3600 ))
pairs_rule v1
start_bus
start_rt

echo "P1  deliveries that never come"
bus_beside take "$(unit detect:total consumer)" 3 > "$WORK/taken" 2>&1; TAKE_PID=$BESIDE_PID
eventually 10 test -s "$WORK/taken"
bus events 1 "$HOUR" 0 400 200
wait "$TAKE_PID" || bad "the other reader took no delivery: $(cat "$WORK/taken")"
TAKE_PID=""
eventually 40 settled || { bad "the unit never read it all"; diag; }
matches 'detect:total: .* of its consumer never came' < "$WORK/rt.log" \
  && ok "it says which deliveries never came ($(tail -n +2 "$WORK/taken" | tr '\n' ' ')taken by another reader)" || { bad "nothing says that deliveries never came"; diag; }
total 1 "$HOUR" "$(bus held vxp.ev.p1)"

echo "P2  the bus killed $KILLS times under load"
HOUR=$((HOUR + 4 * 3600))
bus_beside events 2 "$HOUR" 0 $((KILLS * 1200)) 300; LOAD_PID=$BESIDE_PID
for ((i = 0; i < KILLS; i++)); do sleep 3; end_bus -9; start_bus; done
wait "$LOAD_PID"; LOAD_PID=""
eventually 60 settled || { bad "the unit never read it all"; diag; }
total 2 "$HOUR" "$(bus held vxp.ev.p2)"

echo "P3  a rule put back as it was"
read_all() { [ "$(bus read vxp.pairs id | sort -u | wc -l)" -ge "$1" ]; }
turn=0
for rule in v1 v2 v1 v2 v1; do
  if [ "$turn" -gt 0 ]; then
    at=$(grep -c 'detect:pairs (vpl' "$WORK/rt.log")
    pairs_rule "$rule"
    curl -sf -X POST -o /dev/null "$API/reload" || bad "the reload failed"
    again() { [ "$(grep -c 'detect:pairs (vpl' "$WORK/rt.log")" -gt "$at" ] && running; }
    eventually 30 again || { bad "the rule put in place never ran"; diag; }
  fi
  turn=$((turn + 1))
  bus pairs "$rule-$turn-" 10
  eventually 20 read_all $((turn * 10)) || { bad "the pairs of turn $turn never alerted"; diag; }
  # what the first turn left in the store is there again at the third, as when
  # the runtime of the second ends before its deletes
  if [ "$turn" = 1 ]; then
    eventually 20 stands detect:pairs "$(bus end vxp.closed)" || { bad "detect:pairs took no snapshot of the first turn"; diag; }
    [ "$(bus keep detect:pairs "$WORK/first")" = 1 ] || bad "the store does not hold one snapshot of detect:pairs"
  elif [ "$turn" = 2 ]; then
    bus put "$WORK/first" || bad "the snapshot of the first turn could not be put back"
  fi
done
sleep 2
bus read vxp.pairs rule id > "$WORK/pairs"
twice="$(awk '{print $2}' "$WORK/pairs" | sort | uniq -d | wc -l)"
[ "$(wc -l < "$WORK/pairs")" = 50 ] && [ "$twice" = 0 ] && ok "50 pairs over 5 turns: an alert each" \
  || { bad "$(wc -l < "$WORK/pairs") alerts for 50 pairs, $twice of them alerted more than once"; diag; }
awk '{split($2, id, "-"); if (id[1] != $1) wrong++} END {exit wrong > 0}' "$WORK/pairs" \
  && ok "each under the rule of its time" \
  || bad "alerts under another rule than that of their time: $(awk '{split($2, id, "-"); if (id[1] != $1) print}' "$WORK/pairs" | head -3 | tr '\n' ';')"

echo "P4  the stream loses its last messages, and gives their sequences to others"
HOUR=$((HOUR + 4 * 3600))
end_bus -TERM
cp -r "$WORK/js" "$WORK/copy"
start_bus
eventually 20 running
bus events 4 "$HOUR" 0 30 100
eventually 30 settled || { bad "the unit never read the 30 events"; diag; }
eventually 20 stands detect:total "$(bus end vxp.ev.p4)" || { bad "the unit took no snapshot of the 30 events"; diag; }
BEFORE="$(bus end)"
# cut_back COPY: the bus is killed, and its stream is the one of this copy,
# read by the consumers as they were
cut_back() {
  end_bus -9
  local files="$WORK/js/jetstream/\$G/streams/$STREAM"
  mv "$files/obs" "$WORK/obs"; rm -rf "$files"
  cp -r "$1/jetstream/\$G/streams/$STREAM" "$files"
  rm -rf "$files/obs"; mv "$WORK/obs" "$files/obs"
  start_bus
}
cut_back "$WORK/copy"
AFTER="$(bus end)"
[ "$AFTER" -lt "$BEFORE" ] && ok "the stream ended at seq $BEFORE, and ends at $AFTER" || bad "the stream still ends at $AFTER"
bus events 4 "$HOUR" 30 20 100
said() { matches 'detect:total: the bus stream .* gives its sequence to another' < "$WORK/rt.log"; }
eventually 30 said && ok "it says that the stream gives a sequence it read to another" || { bad "nothing says that the stream lost what the unit read"; diag; }
eventually 30 settled || { bad "the unit never read what came since"; diag; }
[ "$(resets)" = 1 ] && ok "counted once in streams_reset" || bad "streams_reset is $(resets), wanted 1"
stop_rt
bus events 4 "$HOUR" 50 20 100
start_rt
eventually 30 settled || { bad "the unit never read what came while it was down"; diag; }
total 4 "$HOUR" 70
# twice in a row: the unit stands at the last of these 10 events once the 10
# that follow are lost, and that sequence goes to an event as well
HOUR=$((HOUR + 4 * 3600)); lost() { [ "$(grep -c 'detect:total: the bus stream .* gives its sequence to another' "$WORK/rt.log")" -ge "$1" ]; }
copy() { end_bus -TERM; rm -rf "$1"; cp -r "$WORK/js" "$1"; start_bus; eventually 20 running; }
copy "$WORK/copy"
bus events 5 "$HOUR" 0 10 100
eventually 30 settled || { bad "the unit never read the first 10 events"; diag; }
copy "$WORK/copy-10"
bus events 5 "$HOUR" 10 10 100
eventually 30 settled || { bad "the unit never read the next 10 events"; diag; }
cut_back "$WORK/copy-10"
bus others 40
eventually 30 lost 2 || { bad "nothing says that the stream lost the last 10 events"; diag; }
eventually 30 settled || { bad "the unit never ran on the stream cut back"; diag; }
cut_back "$WORK/copy"
bus events 5 "$HOUR" 20 40 100
eventually 30 lost 3 && ok "cut back twice more, with nothing for it in between: it says so each time" \
  || { bad "nothing says that the stream lost the 10 events before those"; diag; }
eventually 30 settled || { bad "the unit never read what came since"; diag; }
total 5 "$HOUR" 60

echo "P5  the runtime killed between its alerts and its next snapshot"
copies() { curl -s "$API/metrics" | grep -F "vejas_emit_duplicates_total{flow=\"${1:-detect:pairs}\"} " | awk '{print $2}'; }
copied() { [ "$(copies "${2:-}")" = "$1" ]; }
alerts() { [ "$(bus held vxp.pairs)" -ge "$1" ]; }
pairs_read() { running && bus idle detect:pairs 2>/dev/null; }
# once PREFIX N: each of the N pairs has one alert on the stream
once() {
  bus read vxp.pairs id | grep "^$1" | sort > "$WORK/alerts"
  local held each; held="$(wc -l < "$WORK/alerts")"; each="$(sort -u "$WORK/alerts" | wc -l)"
  if [ "$held" = "$2" ] && [ "$each" = "$2" ]; then ok "$2 pairs: an alert each"; else bad "$held alerts for $2 pairs, $each of them alerted"; diag; fi
}
stop_rt
open_rule
SNAPSHOT_SECS=60; SNAPSHOT_ACKS=120
start_rt
HELD="$(bus held vxp.pairs)"
bus sessions 40   # its 120th message has detect:open take a snapshot, with 40 sessions open
eventually 20 stands detect:open "$(bus end)" || { bad "detect:open took no snapshot"; diag; }
bus pairs again- 40
bus alike alike
bus later
eventually 20 alerts $((HELD + 43)) || { bad "the pairs never alerted"; diag; }
opened() { [ "$(bus held vxp.open)" -ge 40 ]; }
eventually 20 opened || { bad "the sessions left open never alerted"; diag; }
kill -9 "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
start_rt
eventually 30 copied 43 && ok "it raised the 43 alerts again, and the stream dropped the copies" \
  || { bad "$(copies) copies were dropped, wanted 43"; diag; }
eventually 30 copied 40 detect:open && [ "$(bus held vxp.open)" = 40 ] && ok "so for the 40 that one message raised" \
  || { bad "$(bus held vxp.open) alerts for 40 sessions left open, and $(copies detect:open) copies dropped"; diag; }
rm "$ROOT/detects/open.vpl"
once again- 40
[ "$(bus read vxp.pairs id | grep -c '^alike$')" = 3 ] && ok "three alerts that say the same, of two messages: all kept" \
  || bad "$(bus read vxp.pairs id | grep -c '^alike$') alerts kept of three that say the same"

echo "P6  the bus killed before its answers to the alerts arrive"
stop_rt
bus_beside proxy "$PROXY_P" vxp.closed stored-39 "$WORK/lose-acks"; PROXY_PID=$BESIDE_PID
RT_NATS_P=$PROXY_P; LEASE_SECS=30   # its renewals go unanswered too
start_rt
HELD="$(bus held vxp.pairs)"
bus pairs stored- 40   # no answer comes once stored-39, the last, was read
bus pairs after- 10
# the unit waits for the answers to a batch once its alerts stop coming
waits() { local held; held="$(bus held vxp.pairs)"; [ "$held" -gt "$HELD" ] && sleep 0.7 && [ "$(bus held vxp.pairs)" = "$held" ]; }
eventually 30 waits || { bad "the unit raised no alert"; diag; }
STORED=$(($(bus held vxp.pairs) - HELD))
end_bus -9
start_bus
unconfirmed() { matches 'detect:pairs: flush before ack failed' < "$WORK/rt.log"; }
eventually 30 unconfirmed && ok "the bus stored $STORED alerts, and the unit had no answer to the last ones" || { bad "no batch was left unconfirmed"; diag; }
failed() { curl -s "$API/metrics" | grep -F 'vejas_events_processed_total{unit="detect:pairs",result="error"} ' | awk '{print $2}'; }
counted_failed() { [ "$(failed)" -gt 0 ] 2>/dev/null; }
eventually 5 counted_failed && ok "$(failed) runs of the unit count as errors" || { bad "no run counts as an error"; diag; }
eventually 40 pairs_read || { bad "the unit never read it all"; diag; }
once stored- 40
once after- 10
[ "$STORED" -gt 0 ] && copied "$STORED" && ok "it raised the $STORED again, and the stream dropped the copies" \
  || { bad "$(copies) copies were dropped, wanted $STORED"; diag; }

echo "P7  deliveries made again"
HOUR=$((HOUR + 4 * 3600))
again() { [ "$(bus again detect:total)" -ge 50 ] 2>/dev/null; }
touch "$WORK/lose-acks"
bus events 7 "$HOUR" 0 100 200
eventually 20 again && ok "their acks lost, the server gives $(bus again detect:total) of 100 messages again" \
  || bad "the server gave $(bus again detect:total) of 100 messages again"
rm "$WORK/lose-acks"
eventually 30 settled || { bad "the unit left deliveries un-acked"; diag; }
total 7 "$HOUR" 100

echo "P8  what the stream let go"
aged() { curl -s "$API/metrics" | grep -F "vejas_detect_aged_out_total{unit=\"detect:$1\"} " | awk '{print $2}'; }
counted() { [ "$(aged total) $(aged pairs)" = "$1 $1" ]; }
stop_rt
RT_NATS_P=$NATS_P; SNAPSHOT_SECS=1; SNAPSHOT_ACKS=10000; LEASE_SECS=5
start_rt
bus others 50
bus purge
stop_rt; start_rt
counted 0 && ok "50 messages of others and a purge, with the units quiet: nothing is said to be lost" \
  || { bad "quiet units say that they did not read $(aged total) and $(aged pairs) sequences"; diag; }
stop_rt
bus others 20
bus purge
pairs_rule edited
start_rt
counted 20 && ok "20 messages purged while the runtime was down, and a rule edited: said, and counted by each unit" \
  || { bad "the units count $(aged total) and $(aged pairs) sequences gone, wanted 20 each"; diag; }

echo "P9  headers that the NATS client cannot read"
# lettered ID...: the dead letters that say so are of these events, in the stream's order
lettered() {
  curl -s "$API/dlq" | python3 -c "
import json, sys
said = [l for l in json.load(sys.stdin)['dead_letters'] if l['unit'] == 'detect:pairs' and 'headers cannot be read' in l['last_error']]
said.sort(key=lambda l: l['original_seq'])
sys.exit(0 if [json.loads(l['payload'])['id'] for l in said] == sys.argv[1:] else 1)" "$@"
}
bus pairs plain- 5
bus odd odd-1 latin1
eventually 20 lettered odd-1 && ok "a header that is not UTF-8, and nothing behind it: a dead letter, which says why" \
  || { bad "no dead letter says that the headers cannot be read"; diag; }
bus pairs past- 5
bus odd odd-2 space
bus odd odd-3 latin1
bus pairs last- 5
eventually 30 pairs_read || { bad "the unit never read it all"; diag; }
lettered odd-1 odd-2 odd-3 && ok "two more in a row among the pairs: a dead letter each" || { bad "not one dead letter for each"; diag; }
once plain- 5
once past- 5
once last- 5

echo
if [ "$fail" = 0 ]; then echo "detect-position: green"; else echo "detect-position: FAILED"; fi
exit "$fail"
