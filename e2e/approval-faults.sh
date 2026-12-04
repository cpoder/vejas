#!/bin/bash
# An approval under faults (ADR-0045 point 8). Two instances of a cluster on
# one NATS server; one of them, v, reaches it through a proxy
# (e2e/nats-proxy.py) that holds, delays or loses what the script names:
#   - v dies, killed by its PID, at each step of an approval: before its
#     claim, after it, after its intent audit, after its write and after its
#     outcome audit. Each death leaves an audit record that names the
#     proposal, and the other instance's sweep resolves the claim by what the
#     file runs: approved, "found applied", or failed, "not applied";
#   - an approval that comes to its write past half the life of its claim
#     writes nothing, and fails;
#   - an approval made once the wait has ended is refused, and the proposal
#     expires; one made as the wait ends applies or expires, never both;
#   - approve and reject at once, on one instance and on two: one is taken;
#   - a version write whose answer is lost is read back, and approved; when
#     that read is lost too, the approval reads what runs; when that is lost
#     too, the claim waits for the sweep, which finds it applied;
#   - a version write the bus stores after its answer timed out: the approval
#     answers 503 and the claim waits, the change lands, and the sweep finds
#     it applied; a promote answers 503, and its change lands;
#   - an approval whose intent audit the audit refuses writes nothing: 503,
#     and the proposal fails;
#   - on a runtime without VEJAS_TOKEN, X-Vejas-Actor is not who decided;
#   - in a cluster that is not governed, a promote over a version another
#     promote replaced since it read it is refused, and the other stays.
#   e2e/approval-faults.sh          (needs nats-server, the nats CLI and python3)
#   BIN=path/to/vejas-runtime e2e/approval-faults.sh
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
RA=""; RV=""; NP=""; PP=""; SUB=""; CURL=""
trap 'kill $RA $RV $SUB $CURL $PP $NP 2>/dev/null; wait $RA $RV $SUB $CURL $PP $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

AGENT="agent-tok-$$"; HUMAN="human-tok-$$"; OPER="operator-tok-$$"
mkdir -p "$R/flows"
for name in k0 k1 k2 k3 k4 slow exp1 exp2 exp3 exp4 exp5 exp6 exp7 rr1 rr2 rr3 rr4 rr5 rr6 rr7 rr8 late1 late2 l1 l2 l3 aud act promo promo2; do
  cat > "$R/flows/$name.vjs" <<VJS
# flow: $name
source "vx.af.$name.in"
LEVEL = 1
LIMIT = 1
emit "vx.af.$name.out", {level: LEVEL, limit: LIMIT}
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
N(){ nats -s "$NATS" "$@"; }

# the proxy v reaches the server through, and what it does from now on
PX="$S/px"; mkdir -p "$PX"
python3 e2e/nats-proxy.py "$PX" "$NATS_PORT" 2> "$S/proxy.err" & PP=$!
for _ in $(seq 100); do [ -s "$PX/port" ] && break; sleep 0.1; done
[ -s "$PX/port" ] || { echo "the proxy never said its port: $(tail -3 "$S/proxy.err")" >&2; exit 1; }
VIA="nats://127.0.0.1:$(cat "$PX/port")"
rules(){ printf '%s' "$1" > "$PX/rules.tmp" && mv "$PX/rules.tmp" "$PX/rules.json"; }
# wait until the proxy's rule NAME acted, up to 20 s
acted(){ for _ in $(seq 200); do grep -q "^$1 " "$PX/fired" 2>/dev/null && return 0; sleep 0.1; done; return 1; }

# every audit record of the queue, as it is published
N sub "vxaudit.proposals" --raw > "$S/audits" 2> /dev/null & SUB=$!
for _ in $(seq 100); do
  N pub vxaudit.proposals '{"probe":true}' > /dev/null 2>&1
  grep -q probe "$S/audits" && break
  sleep 0.1
done
grep -q probe "$S/audits" || { echo "the audit records never reached the subscriber" >&2; exit 1; }

cat > "$S/q.py" <<'PY'
import hashlib, json, os, re, subprocess, threading, time, urllib.request
AGENT, HUMAN, NATS, AUDITS = (os.environ[k] for k in ("AGENT", "HUMAN", "NATS", "AUDITS"))
def call(req, timeout=60):
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except Exception as e:
        return 0, str(e)
def propose(base, file, value):
    """vejas_propose as the agent: (True, the record) or (False, why)"""
    args = {"kind": "set_literal", "payload": {"file": file, "name": "LEVEL", "key": "-", "value": value},
            "evidence": {"log": "seen"}}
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
def approve(base, pid, digest):
    return decide(base, pid, "approve", {"diff_sha256": digest})
def nats(*args):
    r = subprocess.run(["nats", "-s", NATS, *args], capture_output=True, text=True)
    return r.stdout if r.returncode == 0 else None
def record(pid):
    out = nats("kv", "get", "VEJAS_PROPOSALS", pid, "--raw")
    return json.loads(out) if out and out.strip() else {}
def settled(pid, within=30):
    """the record once it neither waits nor is claimed, or as it is after `within` s"""
    end = time.time() + within
    while True:
        rec = record(pid)
        if rec.get("status") not in ("pending", "approving") or time.time() > end:
            return rec
        time.sleep(0.25)
def audits(pid):
    """the kinds of the audit records that name the proposal, in order"""
    kinds = []
    for line in open(AUDITS):
        try:
            r = json.loads(line)
        except ValueError:
            continue
        if r.get("proposal") == pid:
            kinds.append(r.get("kind"))
    return kinds
def runs(file, name="LEVEL"):
    """the value of `name` in the version the flow runs, None without one"""
    key = re.sub(r"[^A-Za-z0-9_-]", "_", file) + "_" + hashlib.sha256(file.encode()).hexdigest()[:8]
    out = nats("kv", "get", "VEJAS_VERSIONS", key, "--raw")
    if not out or not out.strip():
        return None
    found = re.search(rf"^{name} = (\d+)$", json.loads(out).get("source", ""), re.M)
    return int(found.group(1)) if found else None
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
export AGENT HUMAN NATS AUDITS="$S/audits"
q(){ PYTHONPATH="$S" python3 - "$@"; }
J=(-H 'Content-Type: application/json')

LAST=""
# start NAME [VAR=value...]: an instance of the cluster on a free port, governed
# unless OPEN=1, which leaves VEJAS_TOKEN and the agent's token unset; its PID
# in LAST, its address in BASE
start(){
  local name=$1 port; shift
  port=$(free_port)
  if [ "${OPEN:-}" = 1 ]; then
    env -u VEJAS_TOKEN -u VEJAS_REQUIRE_APPROVAL -u VEJAS_AGENT_TOKEN VEJAS_CLUSTER=1 VEJAS_INSTANCE="$name" \
      NATS_URL="$NATS" VEJAS_ROOT="$R" VEJAS_APPROVAL_TOKEN="$HUMAN" VEJAS_HTTP_ADDR="127.0.0.1:$port" "$@" "$BIN" \
      >> "$S/$name.log" 2>&1 & LAST=$!
  else
    env VEJAS_CLUSTER=1 VEJAS_INSTANCE="$name" NATS_URL="$NATS" VEJAS_ROOT="$R" VEJAS_REQUIRE_APPROVAL=1 \
      VEJAS_TOKEN="$OPER" VEJAS_APPROVAL_TOKEN="$HUMAN" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_RATE=10000 \
      VEJAS_AGENT_INFLIGHT=16 VEJAS_HTTP_ADDR="127.0.0.1:$port" "$@" "$BIN" >> "$S/$name.log" 2>&1 & LAST=$!
  fi
  BASE="http://127.0.0.1:$port"
  for _ in $(seq 300); do
    curl -sf -o /dev/null "$BASE/healthz" && return 0
    kill -0 $LAST 2>/dev/null || { echo "instance $name exited: $(tail -3 "$S/$name.log")" >&2; exit 1; }
    sleep 0.1
  done
  echo "instance $name never answered: $(tail -5 "$S/$name.log")" >&2; exit 1
}
stop(){ kill $RA $RV 2>/dev/null; wait $RA $RV 2>/dev/null; RA=""; RV=""; }

echo "── a claim lives 5 s here: VEJAS_PROPOSALS_MAX_AGE_SECS=10"
start a VEJAS_PROPOSALS_MAX_AGE_SECS=10; RA=$LAST; A=$BASE

echo "── v dies at each step of an approval; the other instance's sweep resolves it"
# the step, the rule that stops v there, and what the sweep makes of it
STEPS=(
  'k0|{"name":"k0","subject":"$KV.VEJAS_PROPOSALS.*","contains":"\"status\":\"approving\"","action":"hold"}|before its claim'
  'k1|{"name":"k1","subject":"vxaudit.proposals","contains":"proposal-approving","action":"hold"}|after its claim, before its intent audit'
  'k2|{"name":"k2","subject":"$KV.VEJAS_VERSIONS.*","action":"hold"}|after its intent audit, before its write'
  'k3|{"name":"k3","subject":"vxaudit.proposals","contains":"proposal-approved","action":"hold"}|after its write, before its outcome audit'
  'k4|{"name":"k4","subject":"$KV.VEJAS_PROPOSALS.*","contains":"\"status\":\"approved\"","action":"hold"}|after its outcome audit, before its outcome'
)
for entry in "${STEPS[@]}"; do
  IFS='|' read -r step rule said <<< "$entry"
  start v NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=10; RV=$LAST; V=$BASE
  rules "[$rule]"
  q "$A" "flows/$step.vjs" <<'PY' > "$S/$step.p"
import sys
from q import propose, get, sha
stored, rec = propose(sys.argv[1], sys.argv[2], 2)
print(rec["id"], sha(get(sys.argv[1], rec["id"])) if stored else "none " + rec[:200])
PY
  read -r ID DIGEST < "$S/$step.p"
  curl -s -o "$S/$step.answer" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d "{\"diff_sha256\":\"$DIGEST\"}" \
    "$V/proposals/$ID/approve" & CURL=$!
  if acted "$step"; then kill -9 "$RV"; else ko "$step: v never came to the write the rule holds ($(head -c 200 "$S/$step.answer"))"; kill "$RV"; fi
  wait "$RV" 2>/dev/null; wait "$CURL" 2>/dev/null; RV=""; CURL=""
  rules "[]"
  q "$step" "$ID" "flows/$step.vjs" <<'PY' > "$S/$step.out"
import sys
from q import settled, audits, runs
step, pid, file = sys.argv[1:4]
# the status, how the claim was resolved, the audit records it must leave, and those it cannot
want = {
    "k0": ("expired", None, ["proposal-expired"], ["proposal-approving"]),
    "k1": ("failed", "not applied", ["proposal-resolved"], ["proposal-approving"]),
    "k2": ("failed", "not applied", ["proposal-approving", "proposal-resolved"], ["proposal-approved"]),
    "k3": ("approved", "found applied", ["proposal-approving", "proposal-resolved"], ["proposal-approved"]),
    "k4": ("approved", "found applied", ["proposal-approving", "proposal-approved", "proposal-resolved"], []),
}[step]
rec = settled(pid)
kinds = audits(pid)
applied = runs(file) == 2
good = (rec.get("status") == want[0] and rec.get("resolved") == want[1] and all(k in kinds for k in want[2])
        and not any(k in kinds for k in want[3]) and applied == (want[0] == "approved") and bool(kinds))
print(good, f"{rec.get('status')}, {rec.get('resolved') or 'not resolved'}, the audit names it in {kinds}, the change {'runs' if applied else 'does not run'}")
PY
  read -r GOOD REST < "$S/$step.out"
  [ "$GOOD" = True ] && ok "killed $said: $REST" || ko "killed $said: $REST"
done

echo "── an approval that comes to its write past half the life of its claim writes nothing"
start v NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=10; RV=$LAST; V=$BASE
rules '[{"name":"slow","subject":"vxaudit.proposals","contains":"proposal-approving","action":"delay","secs":3.5}]'
q "$A" "$V" <<'PY' > "$S/slow.out"
import sys
from q import propose, get, sha, approve, record, audits, runs
A, V = sys.argv[1:3]
_, rec = propose(A, "flows/slow.vjs", 2)
code, text = approve(V, rec["id"], sha(get(A, rec["id"])))
now = record(rec["id"])
good = (code == 503 and "half the life of a claim" in text and now.get("status") == "failed"
        and runs("flows/slow.vjs") is None and audits(rec["id"]) == ["proposal-approving", "proposal-failed"])
print(good, code, now.get("status"), audits(rec["id"]), text[:160])
PY
grep -q '^True' "$S/slow.out" && ok "503, failed, nothing written: $(cut -d' ' -f6- "$S/slow.out" | head -c 150)" \
  || ko "an approval held 3.5 s before its write: $(head -c 400 "$S/slow.out")"
rules "[]"

echo "── an approval made once the wait has ended is refused; made as it ends, it applies or expires"
q "$A" "$V" <<'PY' > "$S/expiry.out"
import sys, threading, time
from q import propose, get, sha, approve, settled, audits, runs
A, V = sys.argv[1:3]
TTL = 5
# by when each approval is made: from the end of the wait, the first second
# the runtime counts past it
cases = {"exp1": -1.5, "exp2": 0.05, "exp3": 0.05, "exp4": 0.05, "exp5": 0.05, "exp6": 0.05, "exp7": -0.03}
made = {}
for i, (flow, _) in enumerate(cases.items()):
    stored, rec = propose(A, f"flows/{flow}.vjs", 2)
    p = get(A, rec["id"])
    made[flow] = (rec["id"], sha(p), p["created_at"] + TTL + 1, A if i % 2 else V)
answers = {}
def go(flow):
    pid, digest, ends, base = made[flow]
    time.sleep(max(0, ends + cases[flow] - time.time()))
    answers[flow] = approve(base, pid, digest)
threads = [threading.Thread(target=go, args=(flow,)) for flow in cases]
[t.start() for t in threads]
[t.join() for t in threads]
for flow, offset in cases.items():
    pid = made[flow][0]
    code, text = answers[flow]
    rec, kinds, applied = settled(pid), audits(pid), runs(f"flows/{flow}.vjs") == 2
    approved = rec.get("status") == "approved" and applied and kinds.count("proposal-approved") == 1 and "proposal-expired" not in kinds
    expired = rec.get("status") == "expired" and not applied and kinds.count("proposal-expired") == 1 and "proposal-approved" not in kinds
    if offset < -0.5:
        good, want = approved and code == 200, "approved"
    elif offset > 0:
        good, want = expired and code == 422, "expired"
    else:
        good, want = (approved and code == 200) or (expired and code == 422), "approved or expired"
    print(good, flow, f"made {offset:+.2f} s from the end of the wait: {code}, {rec.get('status')} (want {want}), audited {kinds}: {text[:110]}")
PY
[ "$(grep -c '^True' "$S/expiry.out")" = 7 ] \
  && ok "before the end: approved; past it, 5 times: 422 and expired, nothing written; as it ends: $(grep 'exp7' "$S/expiry.out" | grep -o ': [0-9]*, [a-z]*' | head -1)" \
  || ko "approvals as the wait ends: $(grep -v '^True' "$S/expiry.out" | tr '\n' '|' | head -c 700)"
stop

echo "── a claim lives 30 s here: VEJAS_PROPOSALS_MAX_AGE_SECS=60"
start a VEJAS_PROPOSALS_MAX_AGE_SECS=60; RA=$LAST; A=$BASE
start v NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=60; RV=$LAST; V=$BASE

echo "── approve and reject at once: one is taken"
q "$A" "$V" <<'PY' > "$S/rr.out"
import sys
from q import propose, get, sha, approve, decide, at_once, record, audits, runs
A, V = sys.argv[1:3]
# on one instance, then across the two
pairs = [(A, A), (A, A), (V, V), (V, V), (A, V), (V, A), (A, V), (V, A)]
for n, (yes, no) in enumerate(pairs, 1):
    flow = f"flows/rr{n}.vjs"
    _, rec = propose(A, flow, 2)
    pid, digest = rec["id"], sha(get(A, rec["id"]))
    (c1, t1), (c2, t2) = at_once([(approve, (yes, pid, digest)), (decide, (no, pid, "reject"))])
    status, kinds, applied = record(pid).get("status"), audits(pid), runs(flow) == 2
    if status == "approved":
        good = c1 == 200 and c2 == 422 and applied and kinds == ["proposal-approving", "proposal-approved"]
    else:
        good = status == "rejected" and c2 == 200 and c1 == 422 and not applied and kinds == ["proposal-rejected"]
    where = "one instance" if yes == no else "two instances"
    print(good, f"on {where}: approve {c1}, reject {c2}, {status}, audited {kinds}, the change {'runs' if applied else 'does not run'}: {(t1 if c1 != 200 else t2)[:100]}")
PY
[ "$(grep -c '^True' "$S/rr.out")" = 8 ] \
  && ok "8 times, 4 on one instance and 4 on two: one 200, the other 422, and the change runs only when approved: $(grep -o 'approve [0-9]*, reject [0-9]*, [a-z]*' "$S/rr.out" | sort | uniq -c | tr -s ' ' | tr '\n' ';')" \
  || ko "approve against reject: $(grep -v '^True' "$S/rr.out" | tr '\n' '|' | head -c 700)"

echo "── a version write the bus stores after its answer timed out: 503, and the claim waits"
# late1 has no version, and its write is a create; late2 is on one, and its
# write an update. The proxy sends each 8 s after v did, past its 5 s wait,
# and lets what v sends after it go on: its reads see the entry as it was
q "$A" "$V" <<'PY' > "$S/late.first"
import sys
from q import propose, get, sha, approve
A, V = sys.argv[1:3]
_, rec = propose(A, "flows/late2.vjs", 3)
print(approve(V, rec["id"], sha(get(A, rec["id"])))[0])
PY
[ "$(cat "$S/late.first")" = 200 ] || ko "the first version of late2: $(cat "$S/late.first")"
rules '[{"name":"late1","subject":"$KV.VEJAS_VERSIONS.flows_late1_*","action":"defer","secs":8},{"name":"late2","subject":"$KV.VEJAS_VERSIONS.flows_late2_*","action":"defer","secs":8}]'
q "$A" "$V" <<'PY' > "$S/late.out"
import sys, time
from q import propose, get, sha, approve, at_once, record, audits, runs
A, V = sys.argv[1:3]
made = []
for name in ("late1", "late2"):
    _, rec = propose(A, f"flows/{name}.vjs", 2)
    made.append((name, rec["id"], sha(get(A, rec["id"]))))
answers = at_once([(approve, (V, pid, digest)) for _, pid, digest in made])
then = [(record(pid).get("status"), audits(pid), runs(f"flows/{name}.vjs")) for name, pid, _ in made]
end = time.time() + 20
while time.time() < end and any(runs(f"flows/{name}.vjs") != 2 for name, _, _ in made):
    time.sleep(0.25)
for (name, pid, _), (code, text), (status, kinds, ran) in zip(made, answers, then):
    lands = runs(f"flows/{name}.vjs") == 2
    good = (code == 503 and "did not answer" in text and "stays approving" in text and status == "approving"
            and kinds == ["proposal-approving"] and ran != 2 and lands)
    print(good, name, pid, f"{code}, {status} at the answer, audited {kinds}, the change {'lands after' if lands else 'never lands'}: {text[:150]}")
PY
[ "$(grep -c '^True' "$S/late.out")" = 2 ] && grep -q "^late1 " "$PX/fired" && grep -q "^late2 " "$PX/fired" \
  && ok "a create and an update: 503, approving, and the change lands after: $(grep late1 "$S/late.out" | cut -d' ' -f4- | head -c 200)" \
  || ko "a version write answered past its timeout: $(tr '\n' '|' < "$S/late.out" | head -c 700); fired: $(grep -c late "$PX/fired" 2>/dev/null)"
rules "[]"

echo "── a version write whose answer is lost is read back"
# a version of each flow first, so that the next is written over the entry read
q "$A" "$V" <<'PY' > "$S/lost.first"
import sys
from q import propose, get, sha, approve
A, V = sys.argv[1:3]
for name in ("l1", "l2", "l3"):
    _, rec = propose(A, f"flows/{name}.vjs", 3)
    print(name, approve(V, rec["id"], sha(get(A, rec["id"])))[0])
PY
[ "$(grep -c ' 200$' "$S/lost.first")" = 3 ] || ko "the first versions: $(tr '\n' ' ' < "$S/lost.first")"
LOST_W='{"name":"NAME","subject":"$KV.VEJAS_VERSIONS.*","action":"drop_reply"}'
LOST_R='{"name":"NAMEd","subject":"$JS.API.DIRECT.GET.KV_VEJAS_VERSIONS.*","action":"drop_reply","after":"NAME","after_secs":4,"count":COUNT},{"name":"NAMEm","subject":"$JS.API.STREAM.MSG.GET.KV_VEJAS_VERSIONS","action":"drop_reply","after":"NAME","after_secs":4,"count":COUNT}'
lost(){ local name=$1 count=$2 r="${LOST_W//NAME/$1}"; [ "$count" -gt 0 ] && r="$r,$(printf '%s' "$LOST_R" | sed "s/NAME/$name/g; s/COUNT/$count/g")"; rules "[$r]"; }
for case in "l1 0" "l2 1" "l3 2"; do
  read -r name reads <<< "$case"
  lost "$name" "$reads"
  q "$A" "$V" "$name" "$reads" <<'PY' > "$S/$name.out"
import sys
from q import propose, get, sha, approve, settled, audits, runs
A, V, name, reads = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
flow = f"flows/{name}.vjs"
_, rec = propose(A, flow, 2)
code, text = approve(V, rec["id"], sha(get(A, rec["id"])))
now = settled(rec["id"])
kinds, applied = audits(rec["id"]), runs(flow) == 2
if reads == 0:
    good = code == 200 and now.get("status") == "approved" and applied and '"found"' not in text
elif reads == 1:
    good = code == 200 and now.get("status") == "approved" and applied and '"found":"applied"' in text
else:
    good = (code == 503 and "What the file runs could not be read" in text and now.get("status") == "approved"
            and now.get("resolved") == "found applied" and applied and "proposal-resolved" in kinds)
print(good, f"{code}, {now.get('status')}, {now.get('resolved') or 'not resolved'}, audited {kinds}, the change {'runs' if applied else 'does not run'}: {text[:140]}")
PY
  read -r GOOD REST < "$S/$name.out"
  case $reads in
    0) what="the write's answer lost: read back, approved" ;;
    1) what="the read back lost too: what runs is read, approved" ;;
    *) what="that read lost too: 503, the claim waits, and the sweep finds it applied" ;;
  esac
  LOSTR=1; [ "$reads" = 0 ] || grep -q "^$name[dm] " "$PX/fired" || LOSTR=0
  [ "$GOOD" = True ] && [ "$LOSTR" = 1 ] && ok "$what: $REST" || ko "$what (a read lost: $LOSTR): $REST"
done
rules "[]"

echo "── an approval whose intent audit the audit refuses writes nothing"
q "$A" <<'PY' > "$S/aud.p"
import sys
from q import propose, get, sha
_, rec = propose(sys.argv[1], "flows/aud.vjs", 2)
print(rec["id"], sha(get(sys.argv[1], rec["id"])))
PY
read -r ID DIGEST < "$S/aud.p"
held(){ N stream info VEJAS_AUDIT --json | python3 -c 'import json, sys; print(json.load(sys.stdin)["state"]["messages"])'; }
HELD=$(held)
N stream edit VEJAS_AUDIT --discard new --max-msgs "$HELD" -f > /dev/null
C=$(curl -s -o "$S/body" -w "%{http_code}" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d "{\"diff_sha256\":\"$DIGEST\"}" "$A/proposals/$ID/approve")
AFTER=$(held)
N stream edit VEJAS_AUDIT --discard old --max-msgs 1000000 -f > /dev/null
q "$ID" <<'PY' > "$S/aud.out"
import sys
from q import record, runs
rec = record(sys.argv[1])
print(rec.get("status") == "failed" and "the audit refused" in rec.get("reason", "") and runs("flows/aud.vjs") is None,
      rec.get("status"), rec.get("reason", "")[:120])
PY
[ "$C" = 503 ] && grep -q "wrote nothing, not applied: the audit refused" "$S/body" && grep -q '^True' "$S/aud.out" && [ "$AFTER" = "$HELD" ] \
  && ok "503, the proposal failed, nothing written, and the audit holds what it held: $(cut -d' ' -f2- "$S/aud.out" | head -c 130)" \
  || ko "with the audit refusing: $C $(head -c 200 "$S/body"); $(head -c 200 "$S/aud.out"); the audit held $HELD, then $AFTER"

echo "── the claims whose writes landed late, once the sweep came"
awk '{print $2, $3}' "$S/late.out" > "$S/late.ids"
q "$S/late.ids" <<'PY' > "$S/late.end"
import sys
from q import settled, audits
for line in open(sys.argv[1]):
    name, pid = line.split()
    rec, kinds = settled(pid, within=40), audits(pid)
    good = rec.get("status") == "approved" and rec.get("resolved") == "found applied" and kinds == ["proposal-approving", "proposal-resolved"]
    print(good, name, f"{rec.get('status')}, {rec.get('resolved') or 'not resolved'}, audited {kinds}")
PY
[ "$(grep -c '^True' "$S/late.end")" = 2 ] \
  && ok "the sweep found both applied: $(grep late2 "$S/late.end" | cut -d' ' -f3- | head -c 160)" \
  || ko "the claims of the late writes: $(tr '\n' '|' < "$S/late.end" | head -c 500)"
stop

echo "── a cluster that is not governed: no VEJAS_TOKEN"
OPEN=1 start a; RA=$LAST; A=$BASE
OPEN=1 start v NATS_URL="$VIA"; RV=$LAST; V=$BASE
q "$A" <<'PY' > "$S/act.out"
import json, sys
from q import propose, decide, audits
A = sys.argv[1]
_, one = propose(A, "flows/act.vjs", 2)
_, two = propose(A, "flows/act.vjs", 3)
c1, r1 = decide(A, one["id"], "reject", headers={"X-Vejas-Actor": "mallory"})
c2, r2 = decide(A, two["id"], "reject", headers={"X-Vejas-Actor": "mallory", "Authorization": "Bearer anything"})
by = [json.loads(r).get("decided_by") if c == 200 else r[:120] for c, r in ((c1, r1), (c2, r2))]
print(c1 == c2 == 200 and by == ["panel", "panel"], one["id"], two["id"], by)
PY
read -r GOOD ONE TWO _ < "$S/act.out"
actor_of(){ python3 -c 'import json, sys
for line in open(sys.argv[1]):
    try:
        r = json.loads(line)
    except ValueError:
        continue
    if r.get("kind") == "proposal-rejected" and r.get("proposal") == sys.argv[2]:
        print(r.get("actor"))' "$S/audits" "$1"; }
[ "$GOOD" = True ] && [ "$(actor_of "$ONE")" = panel ] && [ "$(actor_of "$TWO")" = panel ] \
  && ok "X-Vejas-Actor, alone or with a bearer: decided by the channel, panel, and audited so" \
  || ko "on a runtime without VEJAS_TOKEN: $(cat "$S/act.out"), audited as $(actor_of "$ONE") and $(actor_of "$TWO")"

rules '[{"name":"promo","subject":"$KV.VEJAS_VERSIONS.*","action":"delay","secs":2}]'
q "$A" "$V" "$PX/fired" <<'PY' > "$S/promo.out"
import json, sys, threading, time, urllib.request
from q import call, runs
A, V, fired = sys.argv[1:4]
def promote(base, name, value):
    body = {"file": "flows/promo.vjs", "name": name, "key": "-", "value": value}
    req = urllib.request.Request(base + "/surface/set", data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    return call(req)
slow = {}
t = threading.Thread(target=lambda: slow.update(answer=promote(V, "LEVEL", 7)))
t.start()
for _ in range(200):
    if "promo " in open(fired).read():
        break
    time.sleep(0.05)
quick = promote(A, "LIMIT", 9)
t.join()
code, text = slow["answer"]
level, limit = runs("flows/promo.vjs", "LEVEL"), runs("flows/promo.vjs", "LIMIT")
good = quick[0] == 200 and code == 422 and "changed since the source it replaces was read" in text and (level, limit) == (1, 9)
print(good, f"the promote held: {code} {text[:150]}; the other: {quick[0]}; the version runs LEVEL = {level}, LIMIT = {limit}")
PY
grep -q '^True' "$S/promo.out" && ok "a promote held while another wrote is refused, and the other stays: $(cut -d' ' -f2- "$S/promo.out" | head -c 220)" \
  || ko "two promotes of one flow: $(head -c 500 "$S/promo.out")"

rules '[{"name":"promo2","subject":"$KV.VEJAS_VERSIONS.flows_promo2_*","action":"defer","secs":8}]'
q "$V" <<'PY' > "$S/promo2.out"
import json, sys, time, urllib.request
from q import call, runs
V = sys.argv[1]
body = {"file": "flows/promo2.vjs", "name": "LEVEL", "key": "-", "value": 7}
req = urllib.request.Request(V + "/surface/set", data=json.dumps(body).encode(), method="POST",
                             headers={"Content-Type": "application/json"})
code, text = call(req)
then = runs("flows/promo2.vjs")
end = time.time() + 20
while time.time() < end and runs("flows/promo2.vjs") != 7:
    time.sleep(0.25)
now = runs("flows/promo2.vjs")
good = code == 503 and "did not answer" in text and then is None and now == 7
print(good, f"{code} {text[:150]}; the flow ran LEVEL = {then} at the answer, then {now}")
PY
grep -q '^True' "$S/promo2.out" && grep -q "^promo2 " "$PX/fired" \
  && ok "a promote whose write the bus stores after its answer timed out: $(cut -d' ' -f2- "$S/promo2.out" | head -c 220)" \
  || ko "a promote answered past its timeout: $(head -c 500 "$S/promo2.out")"
rules "[]"
stop

[ $fail -eq 0 ] && echo "AN APPROVAL HOLDS UNDER FAULTS" || echo "APPROVAL FAULTS REGRESSION — do not ship"
exit $fail
