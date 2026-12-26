#!/bin/bash
# A detect unit counts silence by the bus's clock: from when the bus stored one
# message to when it stored the next, and up to the bus's own time once the unit
# has read them all. A unit here alerts on an order that nobody pays within
# 3 s, once the payments have been silent for the grace, 2 s.
#
#   S1 the bus away        the runtime's connection is cut for 10 s, while
#                          orders and payments are stored. What it reads then
#                          comes late: until it has it, the unit raises
#                          nothing. An order paid meanwhile raises none, and
#                          each one that nobody paid raises one. The unit runs
#                          on all along
#   S2 the runtime stopped the same for a runtime stopped for 10 s, whose reads
#                          come late as it starts
#   S3 no grace            a runtime with VEJAS_IDLE_CLOSE_SECS=0: silence
#                          closes nothing, and the next payment does
#   S4 a clock ahead       a payment stamped a day ahead: it is read when the
#                          bus stored it, and counted in times_ahead. The
#                          window it falls in holds what came with it, and an
#                          order paid after it raises nothing
#   S5 the runtime killed  kill -9 once the alerts are stored, before the next
#                          snapshot: the unit raises them again and the stream
#                          drops each copy, by its id. Raised by silence, with
#                          nothing after it and with an order after it; the
#                          same for orders that say no time; and raised by a
#                          message that says no time
#
# Throwaway nats(-js)+runtime on their own ports; teardown by captured PID.
#   e2e/detect-silence.sh   (after cargo build --release --manifest-path core/Cargo.toml)
#   VEJAS_BIN=path e2e/detect-silence.sh     another build of the runtime
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
BIN="${VEJAS_BIN:-$BIN}"
NATSD="$(command -v nats-server || echo "$HOME/.local/bin/nats-server")"
[ -x "$BIN" ] || { echo "build first: cargo build --release --manifest-path core/Cargo.toml" >&2; exit 1; }
[ -x "$NATSD" ] || { echo "need nats-server on PATH or ~/.local/bin" >&2; exit 1; }
NATS_P=25810; HTTP_P=25811; PROXY_P=25812; HTTP0_P=25813
ports_free "$NATS_P" "$HTTP_P" "$PROXY_P" "$HTTP0_P" || exit 1
STREAM=TSILENCE
WORK="$(mktemp -d)"
NATS_PID=""; RT_PID=""; RT0_PID=""; PROXY_PID=""
fail=0
ok()   { echo "  ✓ $1"; }
bad()  { echo "  ✗ $1"; fail=1; }
cleanup() {
  for p in "$RT_PID" "$RT0_PID" "$PROXY_PID" "$NATS_PID"; do [ -n "$p" ] && kill "$p" 2>/dev/null; done
  wait 2>/dev/null
  rm -rf "$WORK"
}
trap cleanup EXIT

# absence ROOT UNIT: the unit alerts on an order that nobody pays within 3 s
absence() {
  mkdir -p "$WORK/$1/detects"
  cat > "$WORK/$1/detects/$2.vpl" <<VPL
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
event Paid:
    id: str

stream Orders = Order
    .from(Bus, topic: "vxs.$2.order")

stream Payments = Paid
    .from(Bus, topic: "vxs.$2.paid")

pattern Open =
    Order as o
    -> NOT Paid where id == o.id
    within 3s
    partition by id

stream Unpaid = Open
    .emit(id: o.id)
    .to(Bus, topic: "vxs.$2.alert")
VPL
}

# bus.py COMMAND ...: what the script asks of the bus, over the NATS protocol
# with no client library.
#   say SUBJECT ID [SECS]   a message stamped now, or SECS after
#   bare SUBJECT ID         a message that says no time
#   market UNIT ID          10 s of orders and payments: ID1 is paid, at most
#                           2 s after it came by the time in the payment, ID3
#                           and ID5 come and are paid a second later, ID4 and
#                           ID6 come and are not
#   held SUBJECT [START]    the ids of the messages that the stream holds on it,
#                           those that begin with START
#   idle UNIT               the unit's one consumer waits for nothing
#   proxy PORT DIR          pass the connections of PORT on to the bus. While
#                           DIR/cut exists, there is none. While DIR/pulls
#                           exists, what a client asks its consumers for waits,
#                           and while DIR/deliveries does, what they give it:
#                           all else passes. DIR/connected says that a client
#                           connected
cat > "$WORK/bus.py" <<'PY'
import base64, calendar, json, os, socket, sys, threading, time
PORT, STREAM, command, args = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4:]


class Bus:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", PORT), timeout=20)
        self.f = self.s.makefile("rb")
        self.f.readline()
        self.s.sendall(b'CONNECT {"verbose":false,"pedantic":false}\r\nSUB _INBOX.e2e 1\r\nPING\r\n')
        while self.f.readline().strip() != b"PONG":
            pass

    def ask(self, subject, data):
        body = json.dumps(data).encode()
        self.s.sendall(f"PUB {subject} _INBOX.e2e {len(body)}\r\n".encode() + body + b"\r\n")
        while not (line := self.f.readline()).startswith(b"MSG "):
            assert line, "the bus closed the connection"
            if line.startswith(b"PING"):
                self.s.sendall(b"PONG\r\n")
        return json.loads(self.f.read(int(line.split()[-1]) + 2))

    def say(self, subject, id_, after=0.0, bare=False):
        t = time.time() + after
        stamp = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t)) + f".{int(t * 1000) % 1000:03d}Z"
        assert "seq" in self.ask(subject, {"id": id_} if bare else {"id": id_, "@timestamp": stamp}), "not stored"

    def all_of(self, subject):
        """each message that the stream holds on SUBJECT"""
        seq = 1
        while "message" in (got := self.ask(f"$JS.API.STREAM.MSG.GET.{STREAM}", {"seq": seq, "next_by_subj": subject})):
            yield json.loads(base64.b64decode(got["message"]["data"]))
            seq = got["message"]["seq"] + 1


if command in ("say", "bare"):
    Bus().say(args[0], args[1], float(args[2]) if len(args) > 2 else 0.0, command == "bare")
elif command == "market":
    bus, t0, (unit, id_) = Bus(), time.time(), args
    # the first order is paid within its 3 s, however long the unit took to read it
    first = next(said["@timestamp"] for said in bus.all_of(f"vxs.{unit}.order") if said["id"] == f"{id_}1")
    due = calendar.timegm(time.strptime(first[:19], "%Y-%m-%dT%H:%M:%S")) + int(first[20:23]) / 1000 + 2
    for at, step, n in ((1, "paid", 1), (1, "order", 3), (1, "order", 4), (2, "paid", 3), (5, "order", 5), (5, "order", 6), (6, "paid", 5)):
        time.sleep(max(0.0, t0 + at - time.time()))
        bus.say(f"vxs.{unit}.{step}", f"{id_}{n}", min(0.0, due - time.time()) if n == 1 else 0.0)
    time.sleep(max(0.0, t0 + 10 - time.time()))
elif command == "held":
    ids = [str(said.get("id", said.get("n"))) for said in Bus().all_of(args[0])]
    print(*sorted(i for i in ids if i.startswith(args[1] if len(args) > 1 else "")))
elif command == "idle":
    all_ = Bus().ask(f"$JS.API.CONSUMER.LIST.{STREAM}", {}).get("consumers") or []
    unit = [c for c in all_ if (c["config"].get("metadata") or {}).get("vejas_unit") == args[0]]
    sys.exit(0 if len(unit) == 1 and unit[0]["num_pending"] == 0 and unit[0]["num_ack_pending"] == 0 else 1)
elif command == "proxy":
    door, held, lock = socket.create_server(("127.0.0.1", int(args[0]))), [], threading.Lock()
    open_, on = set(), lambda name: os.path.exists(os.path.join(args[1], name))

    def pump(src, dst, name, waits):
        try:
            f = src.makefile("rb")
            while line := f.readline():
                verb = line.split(b" ", 1)[0]
                if verb in (b"PUB", b"HPUB", b"MSG", b"HMSG"):
                    line += f.read(int(line.split()[-1]) + 2)
                with lock:
                    if waits in line[:300].split(b"\r\n")[0] and on(name):
                        held.append((name, dst, line))
                    else:
                        dst.sendall(line)
        except OSError:
            pass
        for s in (src, dst):
            open_.discard(s)
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def watch():
        while True:
            time.sleep(0.02)
            if on("cut"):
                for s in list(open_):
                    try:
                        s.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
            with lock:
                now, held[:] = [h for h in held if not on(h[0])], [h for h in held if on(h[0])]
                for _, dst, line in now:
                    try:
                        dst.sendall(line)
                    except OSError:
                        pass

    threading.Thread(target=watch, daemon=True).start()
    while True:
        client, _ = door.accept()
        if on("cut"):
            client.close()
            continue
        to_bus = socket.create_connection(("127.0.0.1", PORT), timeout=5)
        to_bus.settimeout(None)
        open_.update((client, to_bus))
        open(os.path.join(args[1], "connected"), "w").close()
        threading.Thread(target=pump, args=(client, to_bus, "pulls", b"$JS.API.CONSUMER.MSG.NEXT."), daemon=True).start()
        threading.Thread(target=pump, args=(to_bus, client, "deliveries", b" $JS.ACK."), daemon=True).start()
PY
bus() { python3 "$WORK/bus.py" "$NATS_P" "$STREAM" "$@"; }

up() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
# start_bus DIR: a bus of its own, with its stream, its leases and its store
start_bus() {
  "$NATSD" -js -sd "$WORK/$1" -a 127.0.0.1 -p "$NATS_P" >> "$WORK/nats.log" 2>&1 & NATS_PID=$!
  eventually 15 up "$NATS_P" || { echo "nats never answered: $(tail -3 "$WORK/nats.log")"; exit 1; }
}
end_bus() { kill "$NATS_PID" 2>/dev/null; wait "$NATS_PID" 2>/dev/null; NATS_PID=""; }
# runtime ROOT NATS_PORT HTTP_PORT GRACE LEASE SNAPSHOT: started beside; its PID is $!
runtime() {
  env VEJAS_ROOT="$WORK/$1" NATS_URL="nats://127.0.0.1:$2" VEJAS_STREAM="$STREAM" VEJAS_SUBJECT_ROOT=vxs \
    VEJAS_HTTP_ADDR="127.0.0.1:$3" VEJAS_IDLE_CLOSE_SECS="$4" VEJAS_LEASE_TTL_SECS="$5" VEJAS_SNAPSHOT_SECS="$6" \
    "$BIN" >> "$WORK/$1.log" 2>&1 &
}
eventually() { # seconds command...: true once the command is, false after the seconds
  local deadline=$((SECONDS+$1)); shift
  until "$@"; do [ "$SECONDS" -ge "$deadline" ] && return 1; sleep 0.1; done
}
# running HTTP_PORT N: its N units run
running() {
  [ "$(curl -s --max-time 5 "http://127.0.0.1:$1/topology" | python3 -c "
import json, sys
print(sum(d['status'] == 'running' for d in json.load(sys.stdin)['detects']))" 2>/dev/null)" = "$2" ]
}
started() { eventually 30 running "$1" "$2" || { echo "its units never ran: $(tail -5 "$WORK"/rt*.log)"; exit 1; }; }
metric() { curl -s --max-time 5 "http://127.0.0.1:$HTTP_P/metrics" | grep -F "$1{$2} " | awk '{print $2}'; }
# raised UNIT IDS [START]: the alerts it raised, of the orders that begin with START
raised() { [ "$(bus held "vxs.$1.alert" "${3:-}")" = "$2" ]; }
# saved UNIT SEQ: its last snapshot stands for that message of the stream
saved() { [ "$(metric vejas_snapshot_seq "unit=\"detect:$1\"" | cut -d. -f1)" -ge "$2" ] 2>/dev/null; }
diag() { echo "    log:"; grep -F "detect:$1" "$WORK/rt.log" | tail -8 | cut -c1-260 | sed 's/^/      /'; }
# alerts UNIT IDS WHAT [START]: it raised these and no others, a second later too
alerts() {
  eventually 12 raised "$1" "$2" "${4:-}"; sleep 1
  local got; got="$(bus held "vxs.$1.alert" "${4:-}")"
  if [ "$got" = "$2" ]; then ok "$3"; else bad "$3: wanted alerts on $2, got ${got:-none}"; diag "$1"; fi
}

mkdir -p "$WORK/proxy"
absence rt orders
absence rt0 never
start_bus js1
python3 "$WORK/bus.py" "$NATS_P" "$STREAM" proxy "$PROXY_P" "$WORK/proxy" 2> "$WORK/proxy.log" & PROXY_PID=$!
eventually 5 up "$PROXY_P" || { echo "the proxy never listened: $(cat "$WORK/proxy.log")"; exit 1; }
# leases that outlive the 10 s without the bus: the unit holds its own all along
runtime rt "$PROXY_P" "$HTTP_P" 2 60 1; RT_PID=$!
runtime rt0 "$NATS_P" "$HTTP0_P" 0 60 1; RT0_PID=$!
started "$HTTP_P" 1; started "$HTTP0_P" 1
bus say vxs.never.order z1

echo "S1  the bus away for 10 s"
bus say vxs.orders.order a1; bus say vxs.orders.order a2
eventually 5 bus idle detect:orders || bad "the unit never read the first orders"
# with its snapshot taken it owes the bus nothing, and goes on alone without it
eventually 5 saved orders 3 || bad "no snapshot stands for the first orders"
touch "$WORK/proxy/cut"
bus market orders a
[ -z "$(bus held vxs.orders.alert)" ] && ok "it raises nothing while the bus is away" || bad "raised while the bus was away: $(bus held vxs.orders.alert)"
rm -f "$WORK/proxy/connected"; touch "$WORK/proxy/deliveries"; rm "$WORK/proxy/cut"
eventually 15 [ -e "$WORK/proxy/connected" ] || bad "the runtime never connected again"
sleep 2
[ -z "$(bus held vxs.orders.alert)" ] && ok "nor while what it missed is on its way" || bad "raised before it read what it missed: $(bus held vxs.orders.alert)"
rm "$WORK/proxy/deliveries"
alerts orders "a2 a4 a6" "then one alert for each order that nobody paid" a
restarts="$(metric vejas_flow_restarts 'unit="detect:orders"')"
[ "$restarts" = 0 ] && ok "and the unit did not start again" || bad "the unit started again, restarts=${restarts:-none}"

echo "S2  the runtime stopped for 10 s"
bus say vxs.orders.order b1; bus say vxs.orders.order b2
eventually 5 bus idle detect:orders || bad "the unit never read the orders"
kill "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
bus market orders b
touch "$WORK/proxy/pulls"
runtime rt "$PROXY_P" "$HTTP_P" 2 60 1; RT_PID=$!
started "$HTTP_P" 1
sleep 2.5
[ -z "$(bus held vxs.orders.alert b)" ] && ok "it raises nothing until it has read what it missed" || bad "raised before it read what it missed: $(bus held vxs.orders.alert b)"
rm "$WORK/proxy/pulls"
alerts orders "b2 b4 b6" "then one alert for each order that nobody paid" b

echo "S3  no grace"
[ -z "$(bus held vxs.never.alert)" ] && ok "silence closes nothing" || bad "raised by silence with VEJAS_IDLE_CLOSE_SECS=0: $(bus held vxs.never.alert)"
bus say vxs.never.paid z2
eventually 5 raised never z1 && ok "the next payment does" || bad "the order that nobody paid never alerted"

kill "$RT_PID" "$RT0_PID"; wait "$RT_PID" "$RT0_PID" 2>/dev/null; RT_PID=""; RT0_PID=""
end_bus

# a bus whose leases age out sooner, and a runtime that takes no snapshot
# between its first and its end
rm "$WORK/rt/detects/orders.vpl"
for unit in alone followed bare ahead; do absence rt "$unit"; done
cat >> "$WORK/rt/detects/ahead.vpl" <<'VPL'

stream Few = Paid
    .window(3s)
    .aggregate(n: count())
    .emit(n: n)
    .to(Bus, topic: "vxs.few.alert")
VPL
cat > "$WORK/rt/detects/pair.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
event Paid:
    id: str

stream Orders = Order
    .from(Bus, topic: "vxs.pair.order")

stream Payments = Paid
    .from(Bus, topic: "vxs.pair.paid")

stream Done = Order as o
    -> Paid where id == o.id
    .within(10m)
    .emit(id: o.id)
    .to(Bus, topic: "vxs.pair.alert")
VPL
start_bus js2
runtime rt "$NATS_P" "$HTTP_P" 2 4 600; RT_PID=$!
started "$HTTP_P" 5

echo "S4  a payment stamped a day ahead"
bus say vxs.ahead.order d1; bus say vxs.ahead.order d2
bus say vxs.ahead.paid other; bus say vxs.ahead.paid early 86400
for unit in alone followed; do bus say "vxs.$unit.order" "$unit"; done
bus bare vxs.bare.order bare
bus bare vxs.pair.order pair; bus bare vxs.pair.paid pair
bus say vxs.ahead.paid d2
[ -z "$(bus held vxs.ahead.alert)$(bus held vxs.few.alert)" ] && ok "it closes nothing" || bad "it closed: $(bus held vxs.ahead.alert) $(bus held vxs.few.alert)"
alerts ahead d1 "then the order that nobody paid raises an alert, and not the one paid after it"
alerts few 3 "and the window holds the three payments"
ahead="$(metric vejas_detect_losses_total 'unit="detect:ahead",kind="times_ahead"')"
[ "$ahead" = 1 ] && ok "times_ahead=1" || bad "times_ahead=${ahead:-none}"

echo "S5  the runtime killed between its alerts and its snapshot"
for unit in alone followed bare pair; do eventually 12 raised "$unit" "$unit" || bad "detect:$unit never alerted"; done
kill -9 "$RT_PID"; wait "$RT_PID" 2>/dev/null; RT_PID=""
bus say vxs.followed.order after
runtime rt "$NATS_P" "$HTTP_P" 2 4 600; RT_PID=$!
started "$HTTP_P" 5
copies() { [ "$(metric vejas_emit_duplicates_total "flow=\"detect:$1\"")" = 1 ]; }
once() { # UNIT WHAT
  eventually 12 copies "$1"
  local n; n="$(bus held "vxs.$1.alert" | tr ' ' '\n' | grep -cx "$1")"
  if copies "$1" && [ "$n" = 1 ]; then ok "$2: raised again, and stored once"; else bad "$2: $n on the stream, $(metric vejas_emit_duplicates_total "flow=\"detect:$1\"") dropped"; diag "$1"; fi
}
once alone "by silence, with nothing after it"
once followed "by silence, read again with the order after it"
once bare "by silence after an order that says no time"
once pair "by a message that says no time"

[ "$fail" = 0 ] && echo "PASS" || { echo "FAIL"; exit 1; }
