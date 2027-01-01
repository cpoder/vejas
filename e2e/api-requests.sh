#!/bin/bash
# The panel and api server reads each request whole, and says what it does not
# read: a body shorter than its Content-Length runs nothing; Connection: Upgrade
# changes nothing; a header past ASCII is Latin-1, a folded one is refused; a
# query parameter has its escapes read; and a request that changes a value holds
# the fields the route reads and no other. A unit runs the text it was loaded
# with until a reload, whatever starts it again. The requests are sent as raw bytes,
# as no HTTP client would write them.
#   e2e/api-requests.sh            (BIN=path/to/vejas-runtime to test another build)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="${BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
cleanup(){ kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"; }
trap cleanup EXIT

NP_PORT=29501; PORT=29502
ports_free "$NP_PORT" "$PORT" || exit 1

mkdir -p "$R/flows"
printf '# flow: import\napi "POST /import"\ntext = unreadable.text ?? ""\nemit "vx.import.seen", {bytes: len(text)}\nrespond 201, {bytes: len(text)}\n' > "$R/flows/import.vjs"
printf '# flow: file\napi "GET /file/{kind}"\nif kind == "csv":\n  respond 200, "id;nom\\n1;é\\n", {type: "text/csv"}\nelif kind == "bytes":\n  respond 200, "AAH/gIE=", {type: "application/pdf", base64: true}\nelif kind == "page":\n  respond 200, "<p>é</p>", {type: "text/html"}\nelif kind == "undone":\n  try:\n    respond 200, "a;b", {type: "text/csv"}\n    x = decode("***", "utf-8")\n  catch e:\n    respond 500, {undone: true}\n  end\nelse:\n  respond 200, {nom: "é"}\nend\n' > "$R/flows/file.vjs"
printf '# flow: came\napi "POST /came"\nrespond 200, {came: received()}\n' > "$R/flows/came.vjs"
printf '# flow: agent\napi "GET /agent"\nrespond 200, {agent: request.headers["user-agent"]}\n' > "$R/flows/agent.vjs"
printf '# flow: café au lait\nsource "vx.coffee"\nLIMIT = 3\nemit "vx.none", {l: LIMIT}\n' > "$R/flows/café au lait.vjs"
printf '# flow: route\nsource "vx.orders"\nLIMIT = 500\nemit "vx.out", {l: LIMIT}\n' > "$R/flows/route.vjs"

for i in $(seq 0 9); do printf '# flow: n%s\nsource "vx.n"\nLIMIT = 5\nemit "vx.n%s", {l: LIMIT}\n' "$i" "$i" > "$R/flows/n$i.vjs"; done

printf '# flow: keyed\nsource "vx.keyed"\nKEY = secret("e2e/key")\nLIMIT = 1\nemit "vx.keyed.out", {l: LIMIT}\n' > "$R/flows/keyed.vjs"
# an agent program that takes a second, and says when it was asked
printf '#!/bin/sh\ntouch "%s/asked"\nsleep 1\nprintf "# flow: written\\nsource \\"vx.written\\"\\nemit \\"vx.none\\", {}\\n"\n' "$S" > "$S/agent"
chmod +x "$S/agent"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p $NP_PORT > /dev/null 2>&1 & NP=$!
sleep 0.5
env NATS_URL=nats://127.0.0.1:$NP_PORT VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$PORT VEJAS_TOKEN=op-token \
  VEJAS_SECRETS_FILE="$S/secrets.json" VEJAS_AGENT_CMD="$S/agent" \
  "$BIN" > "$S/rt.log" 2>&1 & RT=$!
for _ in $(seq 1 100); do curl -sf -o /dev/null "http://127.0.0.1:$PORT/healthz" && break; sleep 0.1; done
# the port answers, and it is this runtime that answers it
kill -0 $RT 2>/dev/null && grep -q "panel + monitoring on http://127.0.0.1:$PORT" "$S/rt.log" \
  || { echo "the runtime did not bind $PORT"; cat "$S/rt.log"; exit 1; }

python3 - "$PORT" "$R" "$S/rt.log" "$NP_PORT" "$S/asked" <<'PY'
import json, os, socket, sys, threading, time
port, root, log, bus, asked = int(sys.argv[1]), sys.argv[2], sys.argv[3], int(sys.argv[4]), sys.argv[5]
failed = False

def check(what, held, got=""):
    global failed
    failed |= not held
    print("  ✓" if held else "  ✗", what, "" if held else repr(got)[:300])

def send(data, half=True):
    """All that is answered to `data`, the client having no more to send."""
    s = socket.create_connection(("127.0.0.1", port), timeout=20)
    s.sendall(data)
    if half:
        s.shutdown(socket.SHUT_WR)
    out = b""
    try:
        while True:
            b = s.recv(65536)
            if not b:
                break
            out += b
    except OSError:
        pass
    s.close()
    return out

def request(method, path, body=b"", head=(), auth=b"Bearer op-token", length=None):
    lines = [method.encode() + b" " + path + b" HTTP/1.1", b"Host: localhost", b"Connection: close"]
    lines += [b"Authorization: " + auth] if auth else []
    lines += list(head)
    lines.append(b"Content-Length: %d" % (len(body) if length is None else length))
    return b"\r\n".join(lines) + b"\r\n\r\n" + body

def status(answer):
    return int(answer.split(b" ")[1]) if answer.startswith(b"HTTP/") else 0

def body(answer):
    return answer.partition(b"\r\n\r\n")[2].decode("utf-8", "replace")

def runs():
    return len(json.loads(body(send(request("GET", b"/events?flow=flow:import")))))

SHORT = "the body ended before its Content-Length"
whole = send(request("POST", b"/api/import", b"a,b\n" * 1000))
check("a whole upload runs", status(whole) == 201, whole)
time.sleep(0.5)
ran = runs()
for size, sent in ((4000, 2000), (600, 200)):
    got = send(request("POST", b"/api/import", b"x" * sent, length=size))
    check(f"{sent} bytes of {size}: 400", status(got) == 400 and SHORT in body(got), got)
time.sleep(0.5)
check("neither ran the flow", ran > 0 and runs() == ran, (ran, runs()))

# a small body, read before the request is handed on, sent in two halves
from datetime import datetime
half = request("POST", b"/api/came", b'{"a": "0123456789"}')
s = socket.create_connection(("127.0.0.1", port), timeout=20)
s.sendall(half[:-9])
time.sleep(2)
second = time.time()
s.sendall(half[-9:])
got = b""
while chunk := s.recv(65536):
    got += chunk
s.close()
came = datetime.fromisoformat(json.loads(body(got))["came"].replace("Z", "+00:00")).timestamp() if status(got) == 200 else 0
check("received() is when the request began, not when its body ended", second - 3 < came < second - 1, (got, second))

start = time.time()
upgrade = [b"Connection: Upgrade, HTTP2-Settings", b"Upgrade: h2c", b"HTTP2-Settings: AAMAAABk", b"Host: localhost",
           b"Authorization: Bearer op-token"]
one = lambda extra: b"\r\n".join([b"POST /api/import HTTP/1.1"] + extra + [b"Content-Length: 3", b"", b"a,b"])
got = send(one(upgrade) + one(upgrade[3:] + [b"Connection: close"]), half=False)
check("Connection: Upgrade: both requests of one connection are answered", got.count(b"HTTP/1.1 201") == 2, got)
check("and at once", time.time() - start < 5, time.time() - start)

got = send(request("GET", b"/api/agent", head=[b"User-Agent: Zo\xe9"]))
check("a header past ASCII is read as Latin-1", status(got) == 200 and json.loads(body(got))["agent"] == "Zoé", got)
for what, sent in (("a raw byte in the request line", b"GET /api/Zo\xc3\xa9 HTTP/1.1\r\nHost: localhost\r\n\r\n"),
                   ("a space before the request line", b" GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n"),
                   ("a folded header", b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nX-Note: a\r\n b\r\n\r\n")):
    got = send(sent)
    check(f"{what}: 400", status(got) == 400, got)
time.sleep(0.2)
said = open(log, errors="replace").read()
for line in (SHORT, "a request line that is not one", "a header line that is not"):
    check(f"the log says: {line}", "[vejas] http server: " in said and line in said, said[-600:])

route = lambda: open(f"{root}/flows/route.vjs").read()
def change(path, doc, auth=b"Bearer op-token"):
    return send(request("POST", path, json.dumps(doc).encode(), auth=auth))

at = {"file": "flows/route.vjs", "name": "LIMIT"}
for path, doc, named in ((b"/surface/set", at, "`value`"),
                         (b"/surface/set", dict(at, val=9), "`val`"),
                         (b"/surface/set", dict(at, value=9, actor="x"), "`actor`"),
                         (b"/surface/replay", dict(at, n=1), "`value`"),
                         (b"/surface/rollback", dict(at, value=9), "`value`")):
    got = change(path, doc)
    check(f"{path.decode()} {sorted(doc)}: 422, {named} named", status(got) == 422 and named in body(got), got)
check("and nothing was written", "LIMIT = 500" in route(), route())
got = change(b"/surface/set", dict(at, value=9), auth=b"bearer op-token")
check("the scheme of Authorization in lower case", status(got) == 200 and "LIMIT = 9" in route(), got)

def tool(name, args):
    got = change(b"/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args}})
    return json.loads(body(got))["result"]
for name, args, named in (("vejas_set_literal", dict(at, new_value=1), "`new_value`"),
                          ("vejas_replay_literal", at, "`value`"),
                          ("vejas_rollback_literal", dict(at, value=1), "`value`"),
                          ("vejas_propose", {"kind": "set_literal", "payload": at}, "`value`")):
    got = tool(name, args)
    check(f"{name}: an error that names {named}", got.get("isError") and named in got["content"][0]["text"], got)
check("and nothing was written", "LIMIT = 9" in route(), route())

for method in ("GET", "DELETE"):
    got = send(request(method, b"/mcp"))
    check(f"{method} /mcp: 405, Allow: POST", status(got) == 405 and b"\r\nAllow: POST\r\n" in got, got)

name = b"flows%2Fcaf%C3%A9%20au%20lait.vjs"
for path in (b"/file?path=", b"/preview?file=", b"/shape?file="):
    got = send(request("GET", path + name))
    check(f"{path.decode()}a name with an accent and spaces", status(got) == 200, got)
for query, wanted in ((b"/rules?file=../outside", 400), (b"/rules?file=flows/none.vjs", 404)):
    got = send(request("GET", query))
    check(f"GET {query.decode()}: {wanted}", status(got) == wanted, got)
for query in (b"/file?path=flows%2", b"/events?flow=%E9", b"/traces?search=%zz"):
    got = send(request("GET", query))
    check(f"GET {query.decode()}: 400", status(got) == 400, got)

# a file changed on the disk, that no reload took: a value made live on another
# flow does not take it along, and after a reload it does not stand in the way
time.sleep(1)
with open(f"{root}/flows/café au lait.vjs", "a") as f:
    f.write("# deployed\n")
def get(path):
    return json.loads(body(send(request("GET", path))))
check("/topology names the file that waits", get(b"/topology")["not_reloaded"] == ["flow:café au lait"], get(b"/topology")["not_reloaded"])
got = change(b"/surface/set", dict(at, value=11))
check("a value of another flow: 409, the file named, nothing written",
      status(got) == 409 and "café au lait".encode() in got and "LIMIT = 9" in route(), got)
send(request("POST", b"/reload"))
entry = next(e for e in get(b"/surface") if e["name"] == "LIMIT" and e["file"].endswith("route.vjs"))
got = change(b"/surface/set", dict(at, value=11, baseline="0" * 64))
check("over another text than the file's: 409 with its hash", status(got) == 409 and entry["hash"] in body(got), got)
got = change(b"/surface/set", dict(at, value=11, baseline=entry["hash"]))
check("after a reload, over what was read: written", status(got) == 200 and "LIMIT = 11" in route(), got)

# ten values of ten flows at once: a file that another request is writing is
# not one that waits for a reload
got = []
def one(i):
    got.append(status(change(b"/surface/set", {"file": f"flows/n{i}.vjs", "name": "LIMIT", "value": 6})))
ten = [threading.Thread(target=one, args=(i,)) for i in range(10)]
for t in ten:
    t.start()
for t in ten:
    t.join()
check("ten at once: ten 200, and nothing waits", got == [200] * 10 and get(b"/topology")["not_reloaded"] == [], got)

# a secret set while a file waits: its unit starts again on the text it had
def keyed():
    """What the flow emits for one message."""
    with socket.create_connection(("127.0.0.1", bus), timeout=20) as s:
        s.sendall(b"CONNECT {\"verbose\":false}\r\nSUB vx.keyed.out 1\r\nPUB vx.keyed 2\r\n{}\r\n")
        out = b""
        while b'{"l":' not in out or not out.endswith(b"}\r\n"):
            out += s.recv(65536)
    return json.loads(out[out.index(b'{"l":'):])["l"]

change(b"/secrets/set", {"ref": "e2e/key", "value": "k0"})
check("the flow runs its file", keyed() == 1)
time.sleep(1)
text = open(f"{root}/flows/keyed.vjs").read()
with open(f"{root}/flows/keyed.vjs", "w") as f:
    f.write(text.replace("LIMIT = 1", "LIMIT = 2"))
got = change(b"/secrets/set", {"ref": "e2e/key", "value": "k1"})
check("a secret set: its unit starts again", json.loads(body(got))["restarted"] == ["flow:keyed"], got)
check("on the text it had", keyed() == 1)
waits = get(b"/topology")["not_reloaded"]
check("and /topology still says that its file waits", waits == ["flow:keyed"], waits)
send(request("POST", b"/reload"))
check("a reload runs the new one", keyed() == 2)

# a file changed while the agent program writes: no reload takes it along
got = []
ask = threading.Thread(target=lambda: got.append(change(b"/flows/new", {"prompt": "x"})))
ask.start()
for _ in range(200):
    if os.path.exists(asked):
        break
    time.sleep(0.05)
with open(f"{root}/flows/copied.vjs", "w") as f:
    f.write('# flow: copied\nsource "vx.copied"\nemit "vx.none", {}\n')
ask.join()
made = json.loads(body(got[0]))
why = made.get("not_running", {})
check("the answer says that the written flow does not run, and what waits",
      why.get("unit") == "flow:written" and "since: flow:copied" in why.get("reason", ""), made)
units = lambda: {u["name"] for u in get(b"/topology")["flows"]}
check("neither runs", not units() & {"flow:written", "flow:copied"}, units())
send(request("POST", b"/reload"))
check("a reload runs both", {"flow:written", "flow:copied"} <= units() and get(b"/topology")["not_reloaded"] == [], units())

# an answer under a type that the flow gives: a text, bytes, and JSON as before
def typed(kind):
    answer = send(request("GET", b"/api/file/" + kind))
    head, _, sent = answer.partition(b"\r\n\r\n")
    kinds = [l.split(b": ", 1)[1] for l in head.split(b"\r\n") if l.lower().startswith(b"content-type:")]
    return status(answer), kinds, sent

def header(answer, name):
    return [l.split(b": ", 1)[1] for l in answer.partition(b"\r\n\r\n")[0].split(b"\r\n") if l.lower().startswith(name + b":")]

page, csv = (send(request("GET", b"/api/file/" + kind)) for kind in (b"page", b"csv"))
check("a browser reads an answer as its type, and a page apart from the runtime's own",
      header(page, b"x-content-type-options") == header(csv, b"x-content-type-options") == [b"nosniff"]
      and header(page, b"content-security-policy")[0].startswith(b"sandbox ") and header(csv, b"content-security-policy") == [], page)
for kind, want in ((b"csv", (200, [b"text/csv; charset=utf-8"], "id;nom\n1;é\n".encode())),
                   (b"bytes", (200, [b"application/pdf"], bytes([0, 1, 255, 128, 129]))),
                   (b"json", (200, [b"application/json"], '{"nom":"é"}'.encode())),
                   (b"undone", (500, [b"application/json"], b'{"undone":true}'))):
    got = typed(kind)
    check("%s is answered under its type, byte for byte" % kind.decode(), got == want, got)
paths = get(b"/api/openapi.json")["paths"]
sent = next(v for k, v in paths.items() if k.endswith("/file/{kind}"))["get"]["responses"]["200"]["content"]
check("the description gives the types of the route",
      sent["text/csv"]["schema"] == {"type": "string"} and sent["application/pdf"]["schema"] == {"type": "string", "format": "binary"}
      and "application/json" in sent, sent)

sys.exit(1 if failed else 0)
PY
