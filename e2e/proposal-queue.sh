#!/bin/bash
# The proposal queue across instances (ADR-0045 point 8). Two instances of a
# cluster, governed, on one NATS server, and a queue's bucket an earlier
# release made:
#   - the bucket takes its bounds when a runtime starts, by an update of its
#     stream: a max_age and a max_bytes, and the records it held are kept;
#   - a proposal of a kind this release does not know expires, audited, when
#     it is decided and when it is listed;
#   - in governed mode GET /proposals without a credential is refused, and it
#     is read with VEJAS_TOKEN or the approval token;
#   - a proposal past its bound, 900 KiB of evidence, is refused with the
#     bound, and nothing is stored;
#   - sixteen submissions at once, on both instances: each its own id and its
#     own record;
#   - two approvals at once, one on each instance: one applies, once, and the
#     other is refused with what the proposal became;
#   - two proposals of one flow approved at once, one on each instance: one
#     version is written, and the other approval is refused, the version as
#     the one approved left it;
#   - every write of a record is a compare-and-set: the bus keeps, with each,
#     the revision it expected;
#   - the audit names the actor X-Vejas-Actor sends only on a request that
#     also carries VEJAS_TOKEN;
#   - past the cap, and when the bucket keeps too little room for decisions,
#     a submission is refused with the reason, and the decisions are taken;
#   - submissions at once at the cap, in the least bucket its reserve allows:
#     eight on one instance that answers eight at once leave two waiting;
#     two on each of two instances leave three at most, the cap and one for
#     the other instance; and every proposal waiting is approved;
#   - a pending proposal expires, audited once, before the bucket's max_age
#     drops it, and the audit keeps the proof once the bucket dropped it;
#   - vx.proposals.events carries the id, the kind, the file, the status and
#     the times, and never a payload, evidence, a change or an input.
#   e2e/proposal-queue.sh          (needs nats-server and the nats CLI)
#   BIN=path/to/vejas-runtime e2e/proposal-queue.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

# the newer of release and debug, as e2e/lease-handoff.sh picks it
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RA=""; RB=""; NP=""; SUB=""
trap 'kill $RA $RB $SUB $NP 2>/dev/null; wait $RA $RB $SUB $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

AGENT="agent-tok-$$"; HUMAN="human-tok-$$"; OPER="operator-tok-$$"
# in every payload, evidence and input this script sends: never in an event
MARK="evidence-mark-$$"
mkdir -p "$R/flows"
for name in route many race pair big s1 s2 s3 s4 s5 s6 s7 s8 s9 s10 s11 s12 s13; do
  cat > "$R/flows/$name.vjs" <<VJS
# flow: $name
source "vx.pq.$name.in"
LEVEL = 1
emit "vx.pq.$name.out", {level: LEVEL}
VJS
done

nats-server -js -sd "$S/n" -a 127.0.0.1 -p -1 > "$S/nats.out" 2>&1 & NP=$!
NATS_PORT=""
for _ in $(seq 100); do
  NATS_PORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats.out" | grep -o '[0-9]*$')
  [ -n "$NATS_PORT" ] && break
  sleep 0.1
done
[ -n "$NATS_PORT" ] || { echo "nats-server never said its port" >&2; exit 1; }
NATS="nats://127.0.0.1:$NATS_PORT"
# not for a command left running: `N … &` is a shell around it, and to kill that
# shell leaves the command
N(){ nats -s "$NATS" "$@"; }

# the messages a stream holds, one JSON per line: seq, subject, headers, data
cat > "$S/stream.py" <<'PY'
import base64, json, subprocess, sys
url, stream = sys.argv[1:3]
def nats(*args):
    r = subprocess.run(["nats", "-s", url, *args], capture_output=True, text=True)
    return json.loads(r.stdout) if r.returncode == 0 and r.stdout.strip() else None
info = nats("stream", "info", stream, "--json")
state = info["state"] if info else {"first_seq": 1, "last_seq": 0}
for seq in range(max(state["first_seq"], 1), state["last_seq"] + 1):
    m = nats("stream", "get", stream, str(seq), "--json")
    if not m:
        continue
    hdrs = {}
    for line in base64.b64decode(m.get("hdrs") or "").decode().split("\r\n")[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            hdrs[k.strip()] = v.strip()
    data = base64.b64decode(m.get("data") or "").decode("utf-8", "replace")
    print(json.dumps({"seq": seq, "subject": m["subject"], "hdrs": hdrs, "data": data}))
PY
# the audit records, one JSON per line
audit(){ python3 "$S/stream.py" "$NATS" VEJAS_AUDIT | python3 -c 'import json, sys
for line in sys.stdin:
    print(json.loads(line)["data"])'; }
# how many audit records of a kind name a proposal: the kind, the id
audits(){ audit | grep "\"$1\"" | grep -c "\"proposal\":\"$2\""; }
# a proposal as the bucket holds it: its status, or "gone"
status(){ N kv get VEJAS_PROPOSALS "$1" --raw 2>/dev/null | python3 -c 'import json, sys
print(json.load(sys.stdin).get("status", "?"))' 2>/dev/null || echo gone; }
# max_age, max_bytes and duplicate_window of the queue's bucket
bounds(){ N stream info KV_VEJAS_PROPOSALS --json 2>/dev/null | python3 -c 'import json, sys
c = json.load(sys.stdin)["config"]
print(c.get("max_age", 0), c.get("max_bytes", -1), c.get("duplicate_window", 0))'; }
code(){ curl -s -o "$S/body" -w "%{http_code}" "$@"; }
J=(-H 'Content-Type: application/json')

# what the queue's helpers share, for the steps written in Python
cat > "$S/q.py" <<'PY'
import hashlib, json, os, threading, urllib.request
AGENT, HUMAN, OPER, MARK = (os.environ[k] for k in ("AGENT", "HUMAN", "OPER", "MARK"))
def call(req):
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
def propose(base, file, value, pad=0):
    """vejas_propose as the agent: (True, the record) or (False, why)"""
    args = {"kind": "set_literal", "payload": {"file": file, "name": "LEVEL", "key": "-", "value": value},
            "evidence": {"log": MARK + "x" * pad}}
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "vejas_propose", "arguments": args}}
    req = urllib.request.Request(base + "/mcp", data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json", "Authorization": "Bearer " + AGENT})
    code, text = call(req)
    if code != 200:
        return False, f"{code} {text}"
    res = json.loads(text).get("result", {})
    said = res.get("content", [{}])[0].get("text", "")
    return (False, said) if res.get("isError") else (True, json.loads(said))
def listed(base):
    req = urllib.request.Request(base + "/proposals", headers={"X-Approval-Token": HUMAN})
    return json.loads(call(req)[1])["proposals"]
def get(base, pid):
    return next(p for p in listed(base) if p["id"] == pid)
def sha(p):
    text = "\n".join([p["kind"] + " " + p["payload"]["file"]] + [l[0] + "".join("hidden" if x is None else x for x in l[1]) for l in p["change"]["lines"]])
    return hashlib.sha256(text.encode()).hexdigest()
def decide(base, pid, action, body=None, headers=None):
    req = urllib.request.Request(f"{base}/proposals/{pid}/{action}", data=json.dumps(body or {}).encode(), method="POST",
                                 headers={"Content-Type": "application/json", "X-Approval-Token": HUMAN, **(headers or {})})
    return call(req)
def at_once(calls):
    """each call (fn, args) at the same moment: their answers, in order"""
    bar, out = threading.Barrier(len(calls)), [None] * len(calls)
    def go(i, fn, args):
        bar.wait()
        out[i] = fn(*args)
    threads = [threading.Thread(target=go, args=(i, fn, args)) for i, (fn, args) in enumerate(calls)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    return out
PY
export AGENT HUMAN OPER MARK
q(){ PYTHONPATH="$S" python3 - "$@"; }

LAST=""
# start NAME PORT [VAR=value...]: an instance of the cluster, governed; its
# PID in LAST
start(){
  local name=$1 port=$2; shift 2
  env VEJAS_CLUSTER=1 VEJAS_INSTANCE="$name" NATS_URL="$NATS" VEJAS_ROOT="$R" VEJAS_REQUIRE_APPROVAL=1 \
    VEJAS_TOKEN="$OPER" VEJAS_APPROVAL_TOKEN="$HUMAN" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_RATE=10000 \
    VEJAS_AGENT_INFLIGHT=16 VEJAS_HTTP_ADDR="127.0.0.1:$port" "$@" "$BIN" >> "$S/$name.log" 2>&1 & LAST=$!
  for _ in $(seq 300); do
    curl -sf -o /dev/null "http://127.0.0.1:$port/healthz" && return 0
    kill -0 $LAST 2>/dev/null || { echo "instance $name exited: $(tail -3 "$S/$name.log")" >&2; exit 1; }
    sleep 0.1
  done
  echo "instance $name never answered: $(tail -5 "$S/$name.log")" >&2; exit 1
}
stop(){ kill $RA $RB 2>/dev/null; wait $RA $RB 2>/dev/null; RA=""; RB=""; }
# wait until the queue's bucket keeps these bounds: max_age in s, max_bytes
bounded(){
  local _ age bytes dup
  for _ in $(seq 100); do
    read -r age bytes dup <<< "$(bounds)"
    [ "$age" = "$(( $1 * 1000000000 ))" ] && [ "$bytes" = "$2" ] && [ "$dup" -le "$age" ] && return 0
    sleep 0.1
  done
  echo "max_age ${age}ns, max_bytes $bytes, duplicate_window ${dup}ns"
  return 1
}

echo "── a queue's bucket an earlier release made, without bounds"
N kv add VEJAS_PROPOSALS --history 64 > /dev/null 2>&1 || { echo "the bucket could not be made" >&2; exit 1; }
read -r AGE BYTES _ <<< "$(bounds)"
[ "$AGE" = 0 ] && [ "$BYTES" = -1 ] && ok "no max_age, no max_bytes" || ko "the bucket made keeps max_age $AGE, max_bytes $BYTES"
NOW=$(date +%s); OLD="p-$NOW-1"
printf '{"id":"%s","kind":"set_literal","payload":{"file":"flows/route.vjs","name":"LEVEL","key":"-","value":3},"author":"mcp","created_at":%s,"baseline":"0","evidence":{"log":"%s"},"status":"approved","decided_by":"panel","decided_at":%s}' \
  "$OLD" "$NOW" "$MARK" "$NOW" | N kv put VEJAS_PROPOSALS "$OLD" > /dev/null
# two records a later release made: a kind this one does not know
for n in 1 2; do
  printf '{"id":"p-later-%s","kind":"of-a-later-release","tool":"isolate_host","input":{"host":"%s"},"author":"mcp","created_at":%s,"status":"pending"}' \
    "$n" "$MARK" "$NOW" | N kv put VEJAS_PROPOSALS "p-later-$n" > /dev/null
done

PA=$(free_port); PB=$(free_port); A="http://127.0.0.1:$PA"; B="http://127.0.0.1:$PB"
start a "$PA" VEJAS_PROPOSALS_PENDING_MAX=40; RA=$LAST
start b "$PB" VEJAS_PROPOSALS_PENDING_MAX=40; RB=$LAST

echo "── the bucket takes its bounds when a runtime starts"
WHY=$(bounded 604800 134217728) && ok "max_age 7 days and max_bytes 128 MiB, by an update of its stream" \
  || ko "the bucket's bounds: $WHY"
[ "$(status "$OLD")" = approved ] && ok "the records it held are kept" || ko "$OLD is $(status "$OLD")"
grep -q "proposal queue VEJAS_PROPOSALS: .* bytes held" "$S/a.log" && ok "the runtime says what it holds and keeps" \
  || ko "no word of the bucket in the log: $(grep -i 'proposal' "$S/a.log" | tail -2)"

# what the instances announce, from here on
nats -s "$NATS" sub "vx.proposals.events" --raw > "$S/events" 2> /dev/null & SUB=$!
for _ in $(seq 100); do
  N pub vx.proposals.events '{"probe":true}' > /dev/null 2>&1
  grep -q probe "$S/events" && break
  sleep 0.1
done
grep -q probe "$S/events" || { echo "the events never reached the subscriber" >&2; exit 1; }

echo "── a kind this release does not know expires, audited, when decided and when listed"
ZERO=$(printf '0%.0s' $(seq 64))
C=$(code -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d "{\"diff_sha256\":\"$ZERO\"}" "$A/proposals/p-later-2/approve")
[ "$C" = 422 ] && grep -q 'the kind "of-a-later-release" is not one this release knows' "$S/body" \
  && ok "approving one is refused ($C), with why" || ko "approving p-later-2 answered $C: $(head -c 200 "$S/body")"
[ "$(status p-later-2)" = expired ] && [ "$(audits proposal-expired p-later-2)" = 1 ] \
  && ok "it expires, audited" || ko "p-later-2 is $(status p-later-2), audited $(audits proposal-expired p-later-2) times"

echo "── in governed mode the queue is read with a credential"
CA=$(code "$A/proposals"); CB=$(code "$B/proposals")
[ "$CA" = 401 ] && [ "$CB" = 401 ] && grep -q 'X-Approval-Token' "$S/body" \
  && ok "without one: 401 on both instances, with how to read it" || ko "GET /proposals without a credential: $CA and $CB"
C=$(code -H "Authorization: Bearer $AGENT" "$A/proposals")
[ "$C" = 403 ] && ok "with the agent's token: 403" || ko "with the agent's token: $C"
C=$(code -H "Authorization: Bearer $HUMAN" "$A/proposals")
[ "$C" = 401 ] && ok "with the approval token sent as a bearer: 401" || ko "with the approval token as a bearer: $C"
C=$(code -H "X-Approval-Token: $HUMAN" "$A/proposals")
[ "$C" = 200 ] && ok "with the approval token: 200" || ko "with the approval token: $C $(head -c 200 "$S/body")"
C=$(code -H "Authorization: Bearer $OPER" "$B/proposals")
[ "$C" = 200 ] && ok "with VEJAS_TOKEN: 200" || ko "with VEJAS_TOKEN: $C $(head -c 200 "$S/body")"
[ "$(status p-later-1)" = expired ] && [ "$(audits proposal-expired p-later-1)" = 1 ] \
  && audit | grep '"proposal-expired"' | grep '"proposal":"p-later-1"' | matches 'is not one this release knows' \
  && ok "listing it expired the other record of a later release, audited with why" \
  || ko "p-later-1 is $(status p-later-1), audited $(audits proposal-expired p-later-1) times"
python3 -c 'import json, sys
later = [p for p in json.load(open(sys.argv[1]))["proposals"] if p["id"].startswith("p-later-")]
sys.exit(not (len(later) == 2 and all(sys.argv[2] not in json.dumps(p) and "input" not in p for p in later)))' "$S/body" "$MARK" \
  && ok "the queue shows them by the fields every kind has: none of their input" \
  || ko "the queue shows of them: $(head -c 300 "$S/body")"

echo "── one entry by its id, behind the same door"
# an action under its claim, which read more than its card shows
python3 - "$MARK" <<'PY' | N kv put VEJAS_PROPOSALS p-act-1 > /dev/null
import json, sys
shown = {"calls": {"service": "bank:send", "args": {"to": "X1"}}, "sends": [], "remembers": [], "input": {"order": 7},
         "took": [{"service": "crm:get", "args": {"id": 7}, "at": 100, "answer": {"status": 200, "body": [f"row {n}" for n in range(500)]}}],
         "files": [{"path": f"services/{n}.vjs", "sha256": "0" * 64} for n in range(60)]}
print(json.dumps({"id": "p-act-1", "kind": "action", "status": "running", "author": "mcp", "created_at": 1, "tool": "pay", "about": "pays",
                  "payload": {"file": "flows/pay.vjs"}, "shown": shown, "raw": {"input": sys.argv[1]}}))
PY
CA=$(code "$A/proposals/p-act-1"); CB=$(code "$B/proposals/p-act-1")
[ "$CA" = 401 ] && [ "$CB" = 401 ] && matches -F 'X-Approval-Token' < "$S/body" \
  && ok "without a credential: 401 on both instances" || ko "GET /proposals/{id} without a credential: $CA and $CB"
C=$(code -H "Authorization: Bearer $AGENT" "$A/proposals/p-act-1")
[ "$C" = 403 ] && ok "with the agent's token: 403" || ko "with the agent's token: $C"
q "$A" "$B" <<'PY' > "$S/one.out"
import json, sys
from q import AGENT, HUMAN, MARK, OPER, call, get
import urllib.request
def one(base, pid, **headers):
    code, text = call(urllib.request.Request(f"{base}/proposals/{pid}", headers=headers))
    return code, text
def agent(base, pid):
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "vejas_proposals", "arguments": {"id": pid}}}
    text = call(urllib.request.Request(base + "/mcp", data=json.dumps(body).encode(), method="POST",
                                       headers={"Content-Type": "application/json", "Authorization": "Bearer " + AGENT}))[1]
    return json.loads(json.loads(text)["result"]["content"][0]["text"])["proposals"]
wrong = []
for base in sys.argv[1:3]:
    code, text = one(base, "p-act-1", **{"X-Approval-Token": HUMAN})
    entry, listed = json.loads(text) if code == 200 else {}, get(base, "p-act-1")
    if {k: v for k, v in entry.items() if k not in ("input", "reads", "files")} != listed:
        wrong.append(f"{code}: not the entry of the list: {text[:200]}")
    reads = entry.get("reads", [{}])
    if len(reads) != 1 or reads[0].get("answer", {}).get("body", [])[-1:] != ["row 499"] or reads[0].get("service") != "crm:get":
        wrong.append(f"the read is not whole: {json.dumps(reads)[:200]}")
    if len(entry.get("files", [])) != 60 or entry.get("input") != {"order": 7}:
        wrong.append("the files or the input are not whole")
    if "row 499" in json.dumps(listed) or MARK in text or "raw" in entry:
        wrong.append("the list gives the read, or an answer gives what the run takes")
    code, text = one(base, "p-later-1", Authorization="Bearer " + OPER)
    if code != 200 or json.loads(text) != get(base, "p-later-1"):
        wrong.append(f"p-later-1: {code} {text[:200]}")
    for not_one in ("p-none-1", "*", "p-act-1/approve", ""):
        code, text = one(base, not_one, **{"X-Approval-Token": HUMAN})
        if code != 404:
            wrong.append(f"{not_one!r}: {code} {text[:100]}")
if agent(sys.argv[1], "p-act-1") != [get(sys.argv[1], "p-act-1")]:
    wrong.append(f"the agent is told more than the list: {json.dumps(agent(sys.argv[1], 'p-act-1'))[:300]}")
print(not wrong, wrong[:4])
PY
matches '^True' < "$S/one.out" \
  && ok "the entry of the list, and the action's reads, its files and what the agent gave, whole; 404 for what is no entry; none of it to the agent" \
  || ko "one entry: $(head -c 700 "$S/one.out")"
N kv purge VEJAS_PROPOSALS p-act-1 -f > /dev/null 2>&1

echo "── a proposal past its bound is refused, with the bound, and nothing is stored"
KEYS=$(N kv ls VEJAS_PROPOSALS 2>/dev/null | wc -l)
q "$A" <<'PY' > "$S/big.out"
import sys
from q import propose
stored, said = propose(sys.argv[1], "flows/route.vjs", 2, pad=900 * 1024)
print(stored, said if not stored else said["id"])
PY
grep -q '^False .*the proposal takes [0-9]* bytes, and a proposal takes at most 512 KiB, its evidence included: its evidence takes 92' "$S/big.out" \
  && ok "900 KiB of evidence: refused, with the bound and the size of each part" || ko "900 KiB of evidence: $(head -c 300 "$S/big.out")"
[ "$(N kv ls VEJAS_PROPOSALS 2>/dev/null | wc -l)" = "$KEYS" ] && ok "no key was written" || ko "a key was written"

echo "── sixteen submissions at once, on both instances, never collide"
q "$A" "$B" <<'PY' > "$S/many.out"
import json, sys
from q import propose, listed, at_once
A, B = sys.argv[1:3]
values = list(range(1000, 1016))
out = at_once([(propose, (A if i % 2 else B, "flows/many.vjs", v)) for i, v in enumerate(values)])
ids = [r["id"] for stored, r in out if stored]
held = [p for p in listed(A) if p.get("payload", {}).get("file") == "flows/many.vjs"]
print("ids", " ".join(ids))
print("all", all(stored for stored, _ in out), [r for stored, r in out if not stored][:2])
print("distinct", len(set(ids)) == len(values), len(set(ids)))
print("held", sorted(p["id"] for p in held) == sorted(ids) and sorted(p["payload"]["value"] for p in held) == values, len(held))
PY
grep -q '^all True' "$S/many.out" && ok "each is stored" || ko "a submission was refused: $(grep '^all' "$S/many.out" | head -c 300)"
grep -q '^distinct True' "$S/many.out" && ok "each under its own id" || ko "ids: $(grep '^distinct' "$S/many.out")"
grep -q '^held True' "$S/many.out" && ok "the queue holds sixteen records, each with its own value" \
  || ko "the queue holds: $(grep '^held' "$S/many.out")"
MANY=$(grep '^ids' "$S/many.out" | cut -d' ' -f2-)

echo "── two approvals at once, one on each instance, apply once"
q "$A" "$B" <<'PY' > "$S/race.out"
import re, sys
from q import propose, get, sha, decide, at_once
A, B = sys.argv[1:3]
for trial in range(4):
    stored, rec = propose(B if trial % 2 else A, "flows/race.vjs", 100 + trial)
    if not stored:
        print(f"race False trial {trial}: not proposed: {rec}")
        continue
    pid = rec["id"]
    digest = sha(get(A, pid))
    out = at_once([(decide, (A, pid, "approve", {"diff_sha256": digest})), (decide, (B, pid, "approve", {"diff_sha256": digest}))])
    codes = sorted(code for code, _ in out)
    refused = next((text for code, text in out if code == 422), "")
    says = bool(re.search(r"already", refused))
    status = get(B, pid)["status"]
    print(f"race {codes == [200, 422] and says and status == 'approved'} trial {trial} {pid}: answers {codes}, status {status}, refused with: {refused[:160]}")
PY
[ "$(grep -c '^race True' "$S/race.out")" = 4 ] \
  && ok "4 times: one 200, the other 422 with what the proposal became: $(grep '^race True' "$S/race.out" | head -1 | sed 's/.*refused with: //' | head -c 120)" \
  || ko "two approvals at once: $(grep '^race' "$S/race.out" | tr '\n' '|' | head -c 600)"
RACE=$(grep -o '^race [A-Za-z]* trial [0-9] [^:]*' "$S/race.out" | cut -d' ' -f5)
audit > "$S/audit"
ONCE=0
for id in $RACE; do
  [ "$(grep '"proposal-approved"' "$S/audit" | grep -c "\"proposal\":\"$id\"")" = 1 ] && ONCE=$((ONCE + 1))
done
[ "$ONCE" = 4 ] && ok "each audited as approved once" || ko "audited once: $ONCE of 4"
python3 "$S/stream.py" "$NATS" KV_VEJAS_VERSIONS > "$S/versions"
WROTE=$(python3 -c 'import json, sys
n = 0
for line in open(sys.argv[1]):
    m = json.loads(line)
    try:
        n += json.loads(m["data"]).get("file") == "flows/race.vjs"
    except ValueError:
        pass
print(n)' "$S/versions")
[ "$WROTE" = 4 ] && ok "and written once: 4 versions of flows/race.vjs" || ko "versions of flows/race.vjs written: $WROTE, for 4 approvals"

echo "── two proposals of one flow approved at once, one on each instance: one version is written"
q "$A" "$B" "$NATS" <<'PY' > "$S/pair.out"
import hashlib, json, re, subprocess, sys
from q import propose, get, sha, decide, at_once
A, B, NATS = sys.argv[1:4]
key = re.sub(r"[^A-Za-z0-9_-]", "_", "flows/pair.vjs") + "_" + hashlib.sha256(b"flows/pair.vjs").hexdigest()[:8]
def runs():
    out = subprocess.run(["nats", "-s", NATS, "kv", "get", "VEJAS_VERSIONS", key, "--raw"], capture_output=True, text=True).stdout
    found = re.search(r"^LEVEL = (\d+)$", json.loads(out)["source"], re.M) if out.strip() else None
    return int(found.group(1)) if found else None
for trial in range(4):
    _, one = propose(A, "flows/pair.vjs", 200 + trial)
    _, two = propose(B, "flows/pair.vjs", 300 + trial)
    calls = [(decide, (A, one["id"], "approve", {"diff_sha256": sha(get(A, one["id"]))})),
             (decide, (B, two["id"], "approve", {"diff_sha256": sha(get(B, two["id"]))}))]
    out = at_once(calls)
    codes = [code for code, _ in out]
    won = [rec for rec, (code, _) in zip((one, two), out) if code == 200]
    lost = [rec for rec, (code, _) in zip((one, two), out) if code != 200]
    statuses = {rec["id"]: get(A, rec["id"])["status"] for rec in (one, two)}
    good = (sorted(codes) == [200, 422] and statuses[won[0]["id"]] == "approved"
            and statuses[lost[0]["id"]] in ("failed", "expired") and runs() == won[0]["payload"]["value"])
    refused = next((text for code, text in out if code != 200), "")
    print(f"pair {good} trial {trial}: answers {codes}, statuses {sorted(statuses.values())}, the version runs LEVEL = {runs()}, refused with: {refused[:200]}")
PY
[ "$(grep -c '^pair True' "$S/pair.out")" = 4 ] \
  && ok "4 times: one 200, the other 422, failed or expired, and the version is the one approved: $(grep '^pair True' "$S/pair.out" | grep -o 'refused with: .*' | head -1 | head -c 150)" \
  || ko "two proposals of one flow: $(grep '^pair' "$S/pair.out" | tr '\n' '|' | head -c 700)"

echo "── the audit names the actor X-Vejas-Actor sends only with VEJAS_TOKEN"
q "$A" <<'PY' > "$S/actor.out"
import json, sys
from q import propose, decide, OPER
A = sys.argv[1]
_, one = propose(A, "flows/route.vjs", 5)
_, two = propose(A, "flows/route.vjs", 6)
c1, r1 = decide(A, one["id"], "reject", headers={"X-Vejas-Actor": "mallory"})
c2, r2 = decide(A, two["id"], "reject", headers={"X-Vejas-Actor": "alice", "Authorization": "Bearer " + OPER})
print("alone", one["id"], c1, json.loads(r1).get("decided_by") if c1 == 200 else r1[:200])
print("vouched", two["id"], c2, json.loads(r2).get("decided_by") if c2 == 200 else r2[:200])
PY
read -r _ ALONE C1 BY1 <<< "$(grep '^alone' "$S/actor.out")"
read -r _ VOUCHED C2 BY2 <<< "$(grep '^vouched' "$S/actor.out")"
audit > "$S/audit"
actor_of(){ grep '"proposal-rejected"' "$S/audit" | grep "\"proposal\":\"$1\"" | python3 -c 'import json, sys
print(json.loads(sys.stdin.readline())["actor"])' 2>/dev/null; }
[ "$C1" = 200 ] && [ "$BY1" = panel ] && [ "$(actor_of "$ALONE")" = panel ] \
  && ok "a name sent without VEJAS_TOKEN: decided by the channel, panel" || ko "without VEJAS_TOKEN: $C1, decided by $BY1, audited as $(actor_of "$ALONE")"
[ "$C2" = 200 ] && [ "$BY2" = alice ] && [ "$(actor_of "$VOUCHED")" = alice ] \
  && ok "the same with VEJAS_TOKEN: decided by alice" || ko "with VEJAS_TOKEN: $C2, decided by $BY2, audited as $(actor_of "$VOUCHED")"

echo "── every write of a record is a compare-and-set"
python3 "$S/stream.py" "$NATS" KV_VEJAS_PROPOSALS > "$S/queue"
python3 - "$S/queue" "$OLD" <<'PY' > "$S/cas.out"
import collections, json, sys
seeded = {sys.argv[2], "p-later-1", "p-later-2", "p-act-1"}
writes = collections.defaultdict(list)
for line in open(sys.argv[1]):
    m = json.loads(line)
    writes[m["subject"].split(".", 2)[2]].append(m)
bad, count, created, decided = [], 0, 0, 0
for key, ms in writes.items():
    for i, m in enumerate(ms):
        if i == 0 and key in seeded:
            continue  # the script's own put
        want = "0" if i == 0 else str(ms[i - 1]["seq"])
        got = m["hdrs"].get("Nats-Expected-Last-Subject-Sequence")
        count += 1
        created += i == 0
        decided += i > 0
        if got != want:
            bad.append(f"{key} #{m['seq']} expected {want}, kept {got}")
print("cas", not bad and created >= 22 and decided >= 12, f"{count} writes, {created} created, {decided} moved", bad[:3])
PY
grep -q '^cas True' "$S/cas.out" && ok "each created on revision 0, each moved on the revision read: $(cut -d' ' -f3-8 "$S/cas.out")" \
  || ko "writes: $(head -c 400 "$S/cas.out")"

echo "── past the cap, and when the bucket keeps too little room, a submission is refused; decisions are taken"
stop
N kv del VEJAS_PROPOSALS -f > /dev/null 2>&1
# two may wait; the bucket keeps 5 writes at their bound for each, and room
# for three records of 300 KiB past that
WRITE=$(( (512 + 16 + 1) * 1024 )); MAXB=$(( 5 * 2 * WRITE + 3 * 300 * 1024 ))
PA=$(free_port); PB=$(free_port); A="http://127.0.0.1:$PA"; B="http://127.0.0.1:$PB"
start a "$PA" VEJAS_PROPOSALS_PENDING_MAX=2 VEJAS_PROPOSALS_MAX_BYTES="$MAXB"; RA=$LAST
start b "$PB" VEJAS_PROPOSALS_PENDING_MAX=2 VEJAS_PROPOSALS_MAX_BYTES="$MAXB"; RB=$LAST
WHY=$(bounded 604800 "$MAXB") && ok "a new bucket made with its bounds" || ko "the new bucket's bounds: $WHY"
q "$A" "$B" <<'PY' > "$S/full.out"
import sys
from q import propose, get, sha, decide
A, B = sys.argv[1:3]
pad = 300 * 1000
s1, r1 = propose(A, "flows/big.vjs", 11, pad)
s2, r2 = propose(B, "flows/big.vjs", 12, pad)
print("two", s1 and s2)
s3, why = propose(A, "flows/big.vjs", 13, pad)
print("cap", not s3 and "2 proposals wait already, and at most 2 wait at once" in why, why[:200])
c, text = decide(B, r1["id"], "reject")
print("reject", c == 200, c, text[:200])
s3, why = propose(B, "flows/big.vjs", 13, pad)
print("room", not s3 and "keeps" in why and "for the decisions" in why, why[:300])
c, text = decide(A, r2["id"], "approve", {"diff_sha256": sha(get(A, r2["id"]))})
print("approve", c == 200, c, text[:200])
s4, why = propose(A, "flows/big.vjs", 14)
print("small", not s4 and "for the decisions" in why, why[:200])
PY
grep -q '^two True' "$S/full.out" && ok "two proposals of 300 KiB wait" || ko "two proposals of 300 KiB: $(head -c 300 "$S/full.out")"
grep -q '^cap True' "$S/full.out" && ok "a third is refused, with the cap: $(grep '^cap' "$S/full.out" | cut -d' ' -f3- | head -c 90)" \
  || ko "a third, past the cap: $(grep '^cap' "$S/full.out")"
grep -q '^reject True' "$S/full.out" && ok "a decision past the cap is taken" || ko "rejecting past the cap: $(grep '^reject' "$S/full.out")"
grep -q '^room True' "$S/full.out" && ok "with room for fewer decisions than it keeps, a submission is refused: $(grep '^room' "$S/full.out" | cut -d' ' -f3- | head -c 120)" \
  || ko "a submission without room: $(grep '^room' "$S/full.out")"
grep -q '^approve True' "$S/full.out" && ok "and an approval is taken, its claim and its outcome written" \
  || ko "approving without room for a submission: $(grep '^approve' "$S/full.out")"
grep -q '^small True' "$S/full.out" && ok "a small one is refused too, until records leave the bucket" || ko "a small one: $(grep '^small' "$S/full.out")"

echo "── submissions at once at the cap: one instance keeps it, and two keep room for every decision"
# a cap of 2, and the least bucket its reserve allows: room for two records
# at their bound past the reserve
MAXR=$(( 12 * WRITE ))
fresh(){
  stop
  N kv del VEJAS_PROPOSALS -f > /dev/null 2>&1
  PA=$(free_port); PB=$(free_port); A="http://127.0.0.1:$PA"; B="http://127.0.0.1:$PB"
  start a "$PA" VEJAS_PROPOSALS_PENDING_MAX=2 VEJAS_PROPOSALS_MAX_BYTES="$MAXR" VEJAS_AGENT_INFLIGHT=8; RA=$LAST
  start b "$PB" VEJAS_PROPOSALS_PENDING_MAX=2 VEJAS_PROPOSALS_MAX_BYTES="$MAXR" VEJAS_AGENT_INFLIGHT=2; RB=$LAST
}
cat > "$S/burst.py" <<'PY'
import sys
from q import propose, listed, get, sha, decide, at_once
A, B, first, per_a, per_b, start = sys.argv[1], sys.argv[2], *map(int, sys.argv[3:7])
pad = 480 * 1000
flows = iter(f"flows/s{n}.vjs" for n in range(start, start + first + per_a + per_b))
if first:
    stored, why = propose(A, next(flows), 2, pad)
    print("first", stored, "" if stored else why[:200])
calls = [(propose, (A, next(flows), 2, pad)) for _ in range(per_a)] + [(propose, (B, next(flows), 2, pad)) for _ in range(per_b)]
out = at_once(calls)
waiting = [p for p in listed(A) if p["status"] in ("pending", "approving")]
refused = [why for stored, why in out if not stored]
print("admitted", sum(stored for stored, _ in out), "waiting", len(waiting), "refused", sorted(set(why[:60] for why in refused)))
codes = [decide(A, p["id"], "approve", {"diff_sha256": sha(get(A, p["id"]))})[0] for p in waiting]
statuses = sorted(get(A, p["id"])["status"] for p in waiting)
print("decided", codes, statuses)
PY
fresh
PYTHONPATH="$S" python3 "$S/burst.py" "$A" "$B" 0 8 0 1 > "$S/burst1.out"
grep -q '^admitted 2 waiting 2 ' "$S/burst1.out" && grep -q "^decided \[200, 200\] \['approved', 'approved'\]" "$S/burst1.out" \
  && ok "eight at once on one instance answering eight: two admitted, two wait, both approved" \
  || ko "eight at once on one instance: $(tr '\n' '|' < "$S/burst1.out" | head -c 400)"
# on flows the first never touched: one it approved runs LEVEL = 2, and the
# same proposal of it would change nothing
fresh
PYTHONPATH="$S" python3 "$S/burst.py" "$A" "$B" 1 2 2 9 > "$S/burst2.out"
read -r _ ADMITTED _ WAITING _ <<< "$(grep '^admitted' "$S/burst2.out")"
grep -q '^first True' "$S/burst2.out" && [ "${ADMITTED:-9}" -le 2 ] && [ "${WAITING:-9}" -le 3 ] \
  && python3 -c 'import ast, sys
line = open(sys.argv[1]).read().split("decided ", 1)[1]
codes, statuses = line.split("] ", 1)
codes = ast.literal_eval(codes + "]")
sys.exit(not (codes and all(c == 200 for c in codes) and ast.literal_eval(statuses.strip()) == ["approved"] * len(codes)))' "$S/burst2.out" \
  && ok "one waiting, then two at once on each of two instances: $ADMITTED admitted, $WAITING wait, each approved" \
  || ko "two at once on each of two instances: $(tr '\n' '|' < "$S/burst2.out" | head -c 400)"

echo "── a pending proposal expires, audited once, before max_age drops it, and the audit keeps the proof"
stop
PA=$(free_port); PB=$(free_port); A="http://127.0.0.1:$PA"; B="http://127.0.0.1:$PB"
start a "$PA" VEJAS_PROPOSALS_MAX_AGE_SECS=10; RA=$LAST
start b "$PB" VEJAS_PROPOSALS_MAX_AGE_SECS=10; RB=$LAST
WHY=$(bounded 10 134217728) && ok "the bucket takes the new bounds: max_age 10 s, max_bytes 128 MiB" || ko "the bucket's bounds: $WHY"
# a record of a later kind, which no one lists here: it waits as long as any
printf '{"id":"p-later-3","kind":"of-a-later-release","tool":"isolate_host","input":{"host":"%s"},"author":"mcp","created_at":%s,"status":"pending"}' \
  "$MARK" "$(date +%s)" | N kv put VEJAS_PROPOSALS p-later-3 > /dev/null
q "$A" <<'PY' > "$S/wait.out"
import sys
from q import propose
stored, rec = propose(sys.argv[1], "flows/route.vjs", 9)
print(rec["id"] if stored else "none " + rec[:200])
PY
WAITED=$(cat "$S/wait.out")
for _ in $(seq 80); do [ "$(status "$WAITED")" = expired ] && [ "$(status p-later-3)" = expired ] && break; sleep 0.25; done
[ "$(status "$WAITED")" = expired ] && ok "expired, while the bucket keeps it" || ko "$WAITED is $(status "$WAITED")"
[ "$(status p-later-3)" = expired ] && ok "a record of a later kind that no one listed too" || ko "p-later-3, of a later kind, is $(status p-later-3)"
audit > "$S/audit"
for id in "$WAITED" p-later-3; do
  grep '"proposal-expired"' "$S/audit" | grep "\"proposal\":\"$id\"" > "$S/expired"
  python3 -c 'import json, sys
r = [json.loads(l) for l in open(sys.argv[1])]
sys.exit(not (len(r) == 1 and r[0]["ttl_secs"] == 5 and 5 <= r[0]["waited_secs"] < 10))' "$S/expired" \
    && ok "$id audited once, after it waited 5 s and before 10 s: $(head -c 160 "$S/expired")" \
    || ko "the audit of the expiry of $id: $(head -c 400 "$S/expired")"
done
for _ in $(seq 100); do [ "$(status "$WAITED")" = gone ] && [ "$(status p-later-3)" = gone ] && break; sleep 0.25; done
[ "$(status "$WAITED")" = gone ] && [ "$(status p-later-3)" = gone ] && ok "the bucket dropped them" \
  || ko "$WAITED is still $(status "$WAITED"), p-later-3 $(status p-later-3)"
[ "$(audits proposal-expired "$WAITED")" = 1 ] && [ "$(audits proposal-expired p-later-3)" = 1 ] \
  && ok "and the audit keeps their expiry" \
  || ko "the audit holds $(audits proposal-expired "$WAITED") and $(audits proposal-expired p-later-3) records of them"

echo "── vx.proposals.events carries no payload"
# an announcement is heard some time after the move it says
announced(){
  local what
  for what in submitted approved rejected expired; do grep -qF "\"transition\":\"$what\"" "$S/events" || return 1; done
}
for _ in $(seq 100); do announced && break; sleep 0.1; done
kill $SUB 2>/dev/null; wait $SUB 2>/dev/null; SUB=""
python3 - "$S/events" "$MARK" <<'PY' > "$S/events.out"
import json, sys
allowed = {"transition", "ts", "id", "kind", "status", "created_at", "file", "tool", "decided_at"}
seen, bad = set(), []
for line in open(sys.argv[1]):
    if '"probe"' in line:
        continue
    if sys.argv[2] in line:
        bad.append("carries what was sent: " + line[:120])
        continue
    ev = json.loads(line)
    if set(ev) - allowed:
        bad.append(f"carries {sorted(set(ev) - allowed)}")
    if not all(isinstance(v, (str, int)) and not isinstance(v, bool) for v in ev.values() if v is not None):
        bad.append("carries more than strings and numbers: " + line[:120])
    seen.add(ev.get("transition"))
need = {"submitted", "approved", "rejected", "expired"}
print("events", not bad and need <= seen, sorted(seen), bad[:3])
PY
grep -q '^events True' "$S/events.out" \
  && ok "the id, the kind, the file, the status and the times, of each transition: $(cut -d' ' -f3- "$S/events.out" | head -c 120)" \
  || ko "the events: $(head -c 400 "$S/events.out")"

[ $fail -eq 0 ] && echo "THE QUEUE HOLDS ACROSS INSTANCES" || echo "PROPOSAL QUEUE REGRESSION — do not ship"
exit $fail
