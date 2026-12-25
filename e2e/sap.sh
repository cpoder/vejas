#!/bin/bash
# The SAP connector under the real runtime, with a stand-in for libsapnwrfc
# (connectors/sap-rfc/stand-in): there is no SAP here. Calls from SAP through a
# stop, a large one, a bus away, an edit and a kill -9; IDocs to SAP through a
# refusal, a stop, a kill, a slow SAP and a lost connection; a BAPI and its
# commit from a flow and from the sap_* tools; the values each way; the statuses
# of the sink.
#   e2e/sap.sh                (needs nats-server and the nats CLI; builds what is missing)
#   BIN=path/to/vejas-runtime SAP=path/to/vejas-sap-rfc e2e/sap.sh
#   e2e/sap.sh sink values    (those groups alone)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
C=connectors/sap-rfc
if [ -z "${SAP:-}" ]; then
  cargo build -q --manifest-path $C/Cargo.toml || exit 1
  SAP="$C/target/debug/vejas-sap-rfc"
fi
if [ -z "${SAP_LIB:-}" ]; then
  cargo build -q --manifest-path $C/stand-in/Cargo.toml --target-dir $C/target || exit 1
  SAP_LIB="$C/target/debug/libsap_stand_in.so"
fi

NPORT=${NATS_PORT:-$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')}
PORT=${HTTP_PORT:-$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')}
ports_free "$NPORT" "$PORT" || exit 1

export BIN="$(realpath "$BIN")" SAP="$(realpath "$SAP")" SAP_LIB="$(realpath "$SAP_LIB")" NPORT PORT
exec python3 -u - "$@" <<'PY'
import json, os, shutil, signal, socket, subprocess, sys, tempfile, threading, time, urllib.request

BIN, SAP, LIB = os.environ["BIN"], os.environ["SAP"], os.environ["SAP_LIB"]
NPORT, PORT = int(os.environ["NPORT"]), int(os.environ["PORT"])
URL = f"nats://127.0.0.1:{NPORT}"
FAILED = []


def check(good, what, seen=""):
    print(f"  {'ok' if good else 'FAIL'}: {what}" + ("" if good else f"  [{str(seen)[:400]}]"))
    if not good:
        FAILED.append(what)


def until(what, secs=20, every=0.1):
    end = time.time() + secs
    while time.time() < end:
        got = what()
        if got:
            return got
        time.sleep(every)
    return what()


class Bus:
    """The few requests of the NATS protocol that read the stream."""

    def request(self, subject, body=b""):
        """The reply, or an empty object when none came in 5 s."""
        try:
            return self.ask(subject, body)
        except TimeoutError:
            return b"{}"

    def ask(self, subject, body):
        with socket.create_connection(("127.0.0.1", NPORT), 5) as s:
            f = s.makefile("rwb")
            f.readline()
            inbox = f"_INBOX.e2e{time.time_ns()}"
            f.write(f'CONNECT {{"verbose":false}}\r\nSUB {inbox} 1\r\nPUB {subject} {inbox} {len(body)}\r\n'.encode() + body + b"\r\n")
            f.flush()
            while True:
                line = f.readline().split()
                if line and line[0] == b"MSG":
                    return f.read(int(line[-1]))

    def records(self, subject, stream="VEJAS"):
        import base64

        state = json.loads(self.request(f"$JS.API.STREAM.INFO.{stream}")).get("state", {})
        out = []
        for seq in range(state.get("first_seq", 1), state.get("last_seq", 0) + 1):
            m = json.loads(self.request(f"$JS.API.STREAM.MSG.GET.{stream}", json.dumps({"seq": seq}).encode())).get("message")
            if m and m["subject"] == subject:
                out.append(json.loads(base64.b64decode(m["data"])))
        return out


bus = Bus()


class Case:
    """A bus, a workspace and a SAP of its own."""

    def __init__(self, title):
        print(f"== {title}")
        self.dir = tempfile.mkdtemp()
        self.root, self.sap = f"{self.dir}/root", f"{self.dir}/sap"
        for d in (f"{self.root}/connectors", f"{self.root}/flows", self.sap):
            os.makedirs(d)
        self.np = self.rt = None
        self.failed = len(FAILED)
        self.nats()

    def __enter__(self):
        return self

    def __exit__(self, kind, why, trace):
        for p in (self.rt, self.np):
            if p and p.poll() is None:
                p.terminate()
                p.wait(20)
        if kind is Exception or kind and issubclass(kind, Exception):
            check(False, "the case ran to its end", repr(why))
        if len(FAILED) > self.failed:
            lines = [l for l in self.log().split("\n") if l.strip()]
            print("    | " + "\n    | ".join(l[:300] for l in lines[-12:]))
        shutil.rmtree(self.dir, ignore_errors=True)
        return kind is not None and issubclass(kind, Exception)

    def nats(self):
        self.np = subprocess.Popen(["nats-server", "-js", "-sd", f"{self.dir}/nats", "-a", "127.0.0.1", "-p", str(NPORT)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        until(lambda: self.np.poll() is None and listens(NPORT))

    def write(self, path, text):
        with open(f"{self.root}/{path}", "w") as f:
            f.write(text)

    def env(self, **more):
        env = {"SAP_LIB": LIB, "STANDIN_DIR": self.sap, **{k: str(v) for k, v in more.items()}}
        return "ENV = {%s}" % ", ".join(f"{k}: {json.dumps(v)}" for k, v in env.items())

    def manifest(self, name, driver, subject="", cmd="", options="", **env):
        # the sap_* tools find their connector by the first word of CMD
        start = "" if driver == "exec-rpc" else "exec "
        where = {"exec-rpc": "REQUEST_SUBJECT", "exec-sink": "SUBJECT", "exec-stream-source": "SUBJECT"}[driver]
        self.write(f"connectors/{name}.vjs", f'driver "{driver}"\n{where} = "{subject}"\nCMD = "{start}{SAP} {cmd}"\n{self.env(**env)}\n{options}\n')

    def start(self, **env):
        keep = {k: v for k, v in os.environ.items() if not k.startswith(("SAP_", "VEJAS_", "STANDIN_"))}
        with open(f"{self.dir}/rt.log", "ab") as log:
            self.rt = subprocess.Popen([BIN], env={**keep, "NATS_URL": URL, "VEJAS_ROOT": self.root, "VEJAS_HTTP_ADDR": f"127.0.0.1:{PORT}", **env}, stdout=log, stderr=log)
        if not until(lambda: listens(PORT)):
            raise Exception("the runtime never came up: " + self.log()[-400:])

    def stop(self, sig=signal.SIGTERM):
        self.rt.send_signal(sig)
        self.rt.wait(30)

    def log(self):
        try:
            return open(f"{self.dir}/rt.log", errors="replace").read()
        except OSError:
            return ""

    def http(self, path, body=None):
        req = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", body, {"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.read().decode()

    def tool(self, name, **args):
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args}})
        a = json.loads(self.http("/mcp", body.encode()))
        said = a.get("result", {}).get("content", [{}])[0].get("text") or json.dumps(a.get("error"))
        try:
            return json.loads(said)
        except ValueError:
            return {"said": said}

    def publish(self, subject, body):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        # the stream is made as the runtime starts
        assert until(lambda: b'"seq"' in bus.request(subject, data)), f"{subject} was not stored"

    def seen(self, key=None):
        """What SAP noted, or the lines of it that hold `key`."""
        try:
            lines = [json.loads(l) for l in open(f"{self.sap}/sap.log")]
        except OSError:
            return []
        return [l for l in lines if key is None or key in l]

    def letters(self):
        return json.loads(self.http("/dlq"))["dead_letters"]


def listens(port):
    try:
        socket.create_connection(("127.0.0.1", port), 1).close()
        return True
    except OSError:
        return False


def idoc(n, segments=3):
    doc = f"{n:016d}"
    return {
        "id": doc,
        "tid": f"{n:024X}",
        "tables": {
            "IDOC_CONTROL_REC_40": [{"DOCNUM": doc, "MESTYP": "ORDERS"}],
            "IDOC_DATA_REC_40": [{"DOCNUM": doc, "SEGNAM": "E1EDP01", "SEGNUM": f"{i:06d}", "SDATA": "x" * 600} for i in range(segments)],
        },
    }


# ───────────────────────── calls from SAP ─────────────────────────
def server(c, calls, confirm=True, restart=1, **env):
    with open(f"{c.sap}/calls", "w") as f:
        f.writelines(json.dumps(call) + "\n" for call in calls)
    c.manifest("sap_idoc_in", "exec-stream-source", "vx.sap.idoc", "idoc-server", ("CONFIRM = true\n" if confirm else "") + f"RESTART_SECS = {restart}", **env)


def ok_ids(c):
    return {l["answered"] for l in c.seen("answered") if l["rc"] == 0}


def on_bus(c):
    return [r["tables"]["IDOC_CONTROL_REC_40"]["rows"][0]["DOCNUM"] for r in bus.records("vx.sap.idoc")]


def accounted(c, how, n):
    until(lambda: len(ok_ids(c)) >= n, 90, 0.5)
    confirmed, there = ok_ids(c), set(on_bus(c))
    lost = sorted(confirmed - there)
    check(not lost, f"{how}: every IDoc SAP was told of is on the bus", f"{len(lost)} of {len(confirmed)} confirmed are not")
    check(len(confirmed) == n, f"{how}: all {n} passed in the end", f"{len(confirmed)} did")


def gone(pid):
    try:
        return open(f"/proc/{pid}/stat").read().split(") ")[-1][0] == "Z"
    except OSError:
        return True


def calls_from_sap():
    n = 600
    with Case("a stop of the runtime in a burst from SAP") as c:
        server(c, [idoc(i) for i in range(1, n + 1)])
        c.start()
        until(lambda: len(ok_ids(c)) > 20, 30, 0.02)
        c.stop()
        c.start()
        accounted(c, "stop", n)
    with Case("the connector edited and reloaded in a burst") as c:
        server(c, [idoc(i) for i in range(1, n + 1)])
        c.start()
        until(lambda: len(ok_ids(c)) > 20, 30, 0.02)
        server(c, [idoc(i) for i in range(1, n + 1)], restart=2)
        c.http("/reload", b"")
        accounted(c, "edit", n)
    with Case("the bus away in a burst") as c:
        server(c, [idoc(i) for i in range(1, n + 1)])
        c.start()
        until(lambda: len(ok_ids(c)) > 20, 30, 0.02)
        c.np.kill()
        c.np.wait()
        time.sleep(4)
        c.nats()
        accounted(c, "bus away", n)
    with Case("one large IDoc among small ones") as c:
        server(c, [idoc(i, 2000 if i == 3 else 3) for i in range(1, 6)])
        c.start()
        until(lambda: len(ok_ids(c)) >= 4, 40)
        there, letters = set(on_bus(c)), c.letters()
        check(len(there) == 4 and ok_ids(c) == there and not letters, "large: the four others are on the bus", f"{sorted(there)} on the bus, {len(letters)} letters, {sorted(ok_ids(c))} confirmed")
        kept = [l for l in c.seen("answered") if l["answered"] not in there]
        check(kept and all(l["rc"] == 15 and "bytes" in l["message"] for l in kept), "and SAP keeps the one over the bus's size, with the reason", kept)
    with Case("a kill -9 of the runtime in a burst") as c:
        server(c, [idoc(i) for i in range(1, n + 1)])
        c.start()
        until(lambda: len(ok_ids(c)) > 20, 30, 0.02)
        pids = [l["pid"] for l in c.seen("registered")]
        c.stop(signal.SIGKILL)
        check(until(lambda: all(map(gone, pids)), 8), "kill -9: the server program ends with the runtime", pids)
        for p in pids:
            if not gone(p):
                os.kill(p, signal.SIGKILL)
        c.start()
        accounted(c, "kill -9", n)
    with Case("an idoc-server with no CONFIRM") as c:
        server(c, [idoc(1)], confirm=False, restart=60)
        c.start()
        check(until(lambda: "CONFIRM = true is wanted in the manifest of an idoc-server" in c.log(), 15), "it says so", c.log()[-300:])
        check(not c.seen("registered") and not c.seen("answered"), "and does not register", c.seen())
    with Case("what an event of a call holds, and where the server registers") as c:
        server(c, [idoc(7)], SAP_SYSNR="07", SAP_ASHOST="sap.invalid")
        c.start()
        record = until(lambda: bus.records("vx.sap.idoc"), 20)[0]
        check(record.get("tid") == f"{7:024X}", "the event has the transaction id", record.get("tid"))
        rows = record["tables"]["IDOC_DATA_REC_40"]
        check(rows["total"] == 3 and rows["rows"][0]["SEGNAM"] == "E1EDP01", "and its tables", rows)
        given = c.seen("registered")[0]["registered"]
        check(given["gwserv"] == "sapgw07" and given["gwhost"] == "sap.invalid", "sapgw and SAP_SYSNR by default", given)
    for what, env in (("a table that cannot be read", {"STANDIN_UNREADABLE": "IDOC_DATA_REC_40"}), ("a field that cannot be read", {"STANDIN_UNREADABLE": "SDATA"}), ("metadata that is not there", {"STANDIN_NO_METADATA": 1})):
        with Case(f"a call from SAP with {what}") as c:
            server(c, [idoc(1)], restart=60, **env)
            c.start()
            answer = until(lambda: c.seen("answered"), 20) or [{}]
            check(answer[0].get("rc") == 15 and env.get("STANDIN_UNREADABLE", "function") in answer[0].get("message", ""), "SAP is told it failed, and what", answer)
            check(not bus.records("vx.sap.idoc"), "nothing is published", bus.records("vx.sap.idoc"))
    with Case("a listening loop that fails") as c:
        server(c, [], STANDIN_LISTEN=19)
        c.start()
        check(until(lambda: len(c.seen("registered")) >= 2, 15), "ends the program, which is started again", c.seen())


# ───────────────────────── IDocs to SAP ─────────────────────────
def sink(c, **env):
    c.manifest("sap_out", "exec-sink", "vx.sap.idoc.out", "sink", 'OPTIONS = "id"', **env)


SEND = {"op": "send_idoc", "control": {"MESTYP": "MATMAS"}, "data": [{"SEGNAM": "E1MARAM", "SDATA": "one"}]}


def acked(c):
    info = json.loads(bus.request("$JS.API.CONSUMER.INFO.VEJAS.connector_sap_out"))
    return info.get("ack_floor", {}).get("stream_seq", 0) > 0 and not info.get("num_ack_pending")


def once(c, how, secs=40):
    until(lambda: c.seen("idoc") and acked(c), secs, 0.5)
    time.sleep(1)
    idocs, submits = c.seen("idoc"), c.seen("submit")
    check(len(idocs) == 1, f"{how}: SAP has one IDoc", f"{len(idocs)} IDocs, ids {[s['submit'] for s in submits]}")
    check(acked(c) and len({s["submit"] for s in submits}) == 1, f"{how}: the message is taken, under one transaction id", submits)


def idocs_to_sap():
    with Case("an IDoc that SAP refuses") as c:
        sink(c)
        c.start()
        c.publish("vx.sap.idoc.out", {**SEND, "data": [{"SEGNAM": "E1MARAM", "SDATA": "REFUSE-ME"}]})
        c.publish("vx.sap.idoc.out", SEND)
        letters = until(c.letters, 20, 0.5)
        check(letters and "no authorization" in letters[0]["last_error"], "a dead letter that says what SAP said", letters)
        check(until(lambda: len(c.seen("idoc")) == 1), "and the message behind it passes", c.seen("idoc"))
    with Case("a logon that is refused") as c:
        sink(c, STANDIN_LOGON="refused")
        c.start()
        c.publish("vx.sap.idoc.out", SEND)
        time.sleep(8)
        check(len(c.seen("logon")) == 1, "one logon, and the sink holds", f"{len(c.seen('logon'))} logons")
        check("Name or password is incorrect" in c.log() and not c.letters(), "the log says why, with no dead letter", c.log()[-300:])
    for how, sig in (("a stop", signal.SIGTERM), ("a kill -9", signal.SIGKILL)):
        with Case(f"{how} between SAP's work and the ack") as c:
            sink(c, STANDIN_SECS=3)
            c.start(VEJAS_ACK_WAIT_SECS="10")
            c.publish("vx.sap.idoc.out", SEND)
            until(lambda: c.seen("idoc"), 20, 0.02)
            time.sleep(1)
            c.stop(sig)
            c.start(VEJAS_ACK_WAIT_SECS="10")
            once(c, how, 60)
    with Case("a SAP slower than the ack wait") as c:
        sink(c, STANDIN_SECS=12)
        c.start(VEJAS_ACK_WAIT_SECS="10")
        c.publish("vx.sap.idoc.out", SEND)
        once(c, "slow", 45)
    with Case("a connection lost as SAP takes the IDoc") as c:
        sink(c, STANDIN_LOSE_AT=1)
        c.start()
        c.publish("vx.sap.idoc.out", SEND)
        once(c, "lost")
        check(not c.seen("confirm"), "the sink confirms no transaction id", c.seen("confirm"))
    with Case("a BAPI and its commit, from a flow") as c:
        sink(c)
        c.write("flows/order.vjs", 'source "vx.order"\nemit "vx.sap.idoc.out", {op: "call", func: "BAPI_SALESORDER_CREATEFROMDAT2", import: {PO: po}, commit: true}\n')
        c.start()
        c.publish("vx.order", {"po": "PO-1"})
        check(until(lambda: c.seen("commit"), 20) and c.seen("commit")[0]["commit"] == ["order:PO-1"], "SAP has the order", c.seen())


def run(request, args=("sink",), **env):
    keep = {k: v for k, v in os.environ.items() if not k.startswith(("SAP_", "VEJAS_", "STANDIN_"))}
    sap = tempfile.mkdtemp()
    with open(f"{sap}/sap.log", "w"):
        pass
    p = subprocess.run([SAP, *args], input=request if isinstance(request, str) else json.dumps(request), capture_output=True, text=True, timeout=60, env={**keep, "SAP_LIB": LIB, "STANDIN_DIR": sap, **{k: str(v) for k, v in env.items()}})
    seen = [json.loads(l) for l in open(f"{sap}/sap.log")]
    shutil.rmtree(sap)
    return p.returncode, p.stdout, p.stderr.strip().split("\n")[-1], seen


def call(func, **more):
    return {"op": "call", "func": func, **more}


ORDER = "BAPI_SALESORDER_CREATEFROMDAT2"


def statuses():
    print("== the statuses of the sink, and what its last line says")
    rows = [
        (0, "OK", call("STFC_CONNECTION", **{"import": {"REQUTEXT": "hi"}}), {}),
        (65, "bad json", "{", {}),
        (65, "unknown op", {"op": "send_idok"}, {}),
        (65, "NOPE", call(ORDER, **{"import": {"NOPE": "1"}}), {}),
        (65, "QTY", call(ORDER, **{"import": {"ORDER_HEADER_IN": {"QTY": "three"}}}), {}),
        (65, "row 2", call(ORDER, **{"import": {"ORDER_ITEMS_IN": [{"MATERIAL": "1"}, "2"]}}), {}),
        (65, "a commit by itself saves nothing", call("BAPI_TRANSACTION_COMMIT"), {}),
        (65, "a commit by itself saves nothing", {"op": "calls", "calls": [call("bapi_transaction_rollback")]}, {}),
        (77, "Name or password is incorrect", SEND, {"STANDIN_LOGON": "refused"}),
        (75, "partner not reached", SEND, {"STANDIN_GONE": 1}),
        (75, "dlopen", SEND, {"SAP_LIB": "/nowhere/libsapnwrfc.so"}),
        (75, "may have been done", call(ORDER), {"STANDIN_LOSE_AT": 1}),
        (1, "no authorization", SEND, {"STANDIN_REFUSE": 1}),
        (1, "no authorization", call(ORDER), {"STANDIN_REFUSE": 1}),
        (1, "Sold-to party is unknown", call(ORDER, **{"import": {"PO": "BAD-1"}}), {}),
        (1, "Refused in a table", call("Z_BAPI_TABLE", **{"import": {"PO": "BAD-1"}, "commit": True}), {}),
        (1, "Update was terminated", call(ORDER, **{"import": {"PO": "BADCOMMIT"}, "commit": True}), {}),
        (1, "function module Z_NOPE not found", call("Z_NOPE"), {}),
    ]
    for want, word, request, env in rows:
        status, out, last, _ = run(request, **env)
        check(status == want and (word == "OK" and '"ok":true' in out or word in last), f"{want}: {word}", f"status {status}, last line {last!r}, answer {out[:200]!r}")
    for mode in ((), ("sink",), ("idoc-server",)):
        status, out, last, _ = run(SEND if mode == ("sink",) else "", mode, STANDIN_LOGON="refused", CONFIRM_IS="a pipe")
        rpc = not mode
        check(status == 77 and "incorrect" in last and ("incorrect" in out) == rpc, f"a refused logon, {mode[0] if mode else 'request/reply'}: 77, said on standard error" + (" and output" if rpc else ""), f"{status} {out!r} {last!r}")


# ───────────────────────── the sap_* tools ─────────────────────────
def rpc(c, options="", **env):
    c.manifest("sap_rpc", "exec-rpc", "vxrpc.sap", "", options, **env)
    c.start()


def committed(c):
    return [x for l in c.seen("commit") for x in l["commit"]]


def tools():
    with Case("a BAPI and its commit, by sap_call") as c:
        rpc(c)
        a = c.tool("sap_call", func=ORDER, **{"import": {"PO": "A"}})
        b = c.tool("sap_call", func=ORDER, **{"import": {"PO": "B"}, "commit": True})
        check(a.get("ok") and b.get("ok") and committed(c) == ["order:B"], "commit saves its own call, and nothing of the one before", (a, b, c.seen()))
        check(c.seen("commit")[0]["wait"] == "X", "and waits for it", c.seen("commit"))
        bad = c.tool("sap_call", func=ORDER, **{"import": {"PO": "BAD-1"}, "commit": True})
        check(bad.get("ok") is False and "Sold-to party is unknown" in json.dumps(bad) and c.seen("rollback") and committed(c) == ["order:B"], "a RETURN of type E is rolled back", (bad, c.seen("rollback")))
        alone = c.tool("sap_call", func="BAPI_TRANSACTION_COMMIT")
        check("saves nothing" in json.dumps(alone), "a commit by itself is refused", alone)
        two = json.loads(bus.request("vxrpc.sap", json.dumps({"op": "calls", "commit": True, "calls": [call(ORDER, **{"import": {"PO": "C"}}), call("Z_BAPI_TABLE", **{"import": {"PO": "D"}})]}).encode()))
        check(two.get("ok") and committed(c) == ["order:B", "order:C", "z:D"], "two calls in one unit of work", (two, committed(c)))
        half = json.loads(bus.request("vxrpc.sap", json.dumps({"op": "calls", "commit": True, "calls": [call(ORDER, **{"import": {"PO": "E"}}), call("Z_BAPI_TABLE", **{"import": {"PO": "BAD-2"}})]}).encode()))
        check(half.get("ok") is False and half.get("at") == 1 and committed(c) == ["order:B", "order:C", "z:D"], "the first that fails ends them, rolled back", (half, committed(c)))
    with Case("a session whose connection is found lost before a call") as c:
        rpc(c, STANDIN_STALE_AT=2)
        c.tool("sap_call", func=ORDER, **{"import": {"PO": "A"}})
        b = c.tool("sap_call", func=ORDER, **{"import": {"PO": "B"}, "commit": True})
        orders = [l["given"]["PO"] for l in c.seen("call") if l["call"] == ORDER]
        check(b.get("ok") and committed(c) == ["order:B"] and orders == ["A", "B"] and len(c.seen("logon")) == 2, "a new connection, and the call made once", (orders, b, c.seen("logon")))
    with Case("a connection lost during a call") as c:
        rpc(c, STANDIN_LOSE_AT=1)
        a = c.tool("sap_call", func=ORDER, **{"import": {"PO": "A"}, "commit": True})
        check(a.get("ok") is False and "it may have been done" in json.dumps(a) and len(c.seen("call")) == 1, "it is not made again", (a, c.seen("call")))
        b = c.tool("sap_call", func="STFC_CONNECTION", **{"import": {"REQUTEXT": "hi"}})
        check(b.get("export", {}).get("ECHOTEXT") == "hi", "and the next one passes", b)
    with Case("a BAPI that waits behind a slow one, past its caller's wait") as c:
        rpc(c, "TIMEOUT_MS = 60000", STANDIN_SECS=34)
        said = {}
        first = threading.Thread(target=lambda: said.update(a=c.tool("sap_call", func=ORDER, **{"import": {"PO": "A"}})))
        first.start()
        time.sleep(1)
        said["b"] = c.tool("sap_call", func=ORDER, **{"import": {"PO": "B"}, "commit": True})
        first.join()
        time.sleep(8)
        check("look before asking again" in json.dumps(said) and len(c.seen("call")) == 1, "it is not run", (said, c.seen("call")))
    with Case("an IDoc sent by sap_send_idoc") as c:
        rpc(c, STANDIN_LOSE_AT=1)
        a = c.tool("sap_send_idoc", control={}, data=[])
        check(a.get("ok") and len(c.seen("idoc")) == 1, "with no tid, one IDoc though the connection was lost", (a, c.seen("submit")))
        for tid in ("A" * 24, "A" * 24, "VEJAS:1042:0:sf_to_sap_idoc:9a", "VEJAS:1042:0:sf_to_sap_idoc:7b"):
            c.tool("sap_send_idoc", control={}, data=[], tid=tid)
        ids = [l["idoc"] for l in c.seen("idoc")]
        check(len(ids) == 4 and ids[1] == "A" * 24, "one IDoc for one tid, and two long ones are two", ids)
        check(all(len(i) == 24 for i in ids) and not c.seen("confirm"), "each of 24 characters, none confirmed", (ids, c.seen("confirm")))
        done = json.loads(bus.request("vxrpc.sap", json.dumps({"op": "confirm", "tid": "A" * 24}).encode()))
        check(done.get("ok") and [l["confirm"] for l in c.seen("confirm")] == ["A" * 24], "the caller confirms it", (done, c.seen("confirm")))
    with Case("a logon that is refused, by exec-rpc") as c:
        rpc(c, STANDIN_LOGON="refused")
        time.sleep(6)
        check(len(c.seen("logon")) == 1 and "Name or password is incorrect" in c.log(), "one logon, said in the log", (len(c.seen("logon")), c.log()[-300:]))


def values():
    with Case("the values that go to SAP and come back") as c:
        rpc(c)
        given = {"DOC_TYPE": "TA", "NAME_2": None, "FLAG": True, "QTY": 10.5, "PARTNER": {"NUMB": 7}}
        c.tool("sap_call", func=ORDER, **{"import": {"ORDER_HEADER_IN": given, "PO": False, "ORDER_ITEMS_IN": [{"MATERIAL": "M", "QTY": "1"}]}})
        got = (c.seen("call") or [{}])[0].get("given", {})
        check(got.get("ORDER_HEADER_IN") == {"DOC_TYPE": "TA", "FLAG": "X", "QTY": "10.5", "PARTNER": {"NUMB": "7"}} and got.get("PO") == "", "null sets nothing, true is X, false is empty", got)
        a = c.tool("sap_call", func="Z_VALUES")
        out = a.get("export", {})
        text = bus.request("vxrpc.sap", json.dumps(call("Z_VALUES")).encode()).decode()
        check(out.get("COUNT") == 42 and out.get("BIG") == 9007199254740993 and out.get("RATE") == 15.0 and out.get("AMOUNT") == -90.5 and out.get("ZERO") == 0, "numbers are numbers", out)
        check('"AMOUNT":-90.50' in text and '"ZERO":0.000' in text, "with their digits", text[:600])
        check(out.get("CODE") == "000123" and out.get("DAY") == "20261225" and out.get("NOTE") == "kept  " and out.get("NAME") == "Ada", "codes and dates stay text, a STRING keeps its blanks", out)
        check(out.get("ET_ITEMS") == {"rows": [{"MATNR": "M-1", "MENGE": 10.0}], "total": 1, "returned": 1} and out.get("ET_NONE") == {"rows": [], "total": 0, "returned": 0}, "a table given back as an export, empty too", (out.get("ET_ITEMS"), out.get("ET_NONE")))
        deep = out.get("DEEP") or {}
        check(deep.get("INNER") == {"B": 7} and (deep.get("LINES") or {}).get("total") == 1, "a structure and a table in a structure", deep)
        found = c.tool("sap_list", pattern="STFC*")
        check(found.get("functions", {}).get("total") == 1, "sap_list", found)
        described = c.tool("sap_describe", func="STFC_CONNECTION")
        check(len(described.get("parameters", [])) == 2, "sap_describe", described)
    with Case("a field that cannot be read") as c:
        rpc(c, STANDIN_UNREADABLE="MENGE")
        a = c.tool("sap_call", func="Z_VALUES")
        check(a.get("ok") is False and "MENGE" in json.dumps(a) and "export" not in a, "is an answer ok:false with its name, never a null", a)


GROUPS = {"server": calls_from_sap, "sink": idocs_to_sap, "statuses": statuses, "tools": tools, "values": values}
for group in sys.argv[1:] or GROUPS:
    GROUPS[group]()
print(f"{len(FAILED)} failed" if FAILED else "all passed")
sys.exit(1 if FAILED else 0)
PY
