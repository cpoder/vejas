#!/bin/bash
# An approval under faults (ADR-0045 point 8). Two instances of a cluster on
# one NATS server; one of them, v, reaches it through a proxy
# (e2e/nats-proxy.py) that holds, delays or loses what the script names:
#   - v dies, killed by its PID, at each step of an approval: before its
#     intent audit, after it, after its claim, after its write and after its
#     outcome audit. Each death leaves an audit record that names the
#     proposal. A proposal never claimed expires; the other instance's sweep
#     resolves a claim by what the file runs: approved, "found applied", or
#     failed, "not applied", once it wrote the flow's version over the write
#     the approval read, so that the approval's write can no longer land. The
#     audit names that fence before it is written, and the resolution names
#     it too;
#   - a version write still on its way when the sweep comes is fenced, and
#     never lands, even when the approval reads the key only after the fence;
#   - an approval that comes to its write past half the life of its claim
#     writes nothing, and fails; when the audit refuses the record of that
#     failure, nothing moves, and the sweep resolves the claim; when it
#     refuses the record of an approval's outcome, the change runs, the claim
#     stays, and the sweep finds it applied;
#   - an approval made once the wait has ended is refused, and the proposal
#     expires; one made as the wait ends applies or expires, never both;
#   - approve and reject at once, on one instance and on two: one is taken;
#   - a claim whose write landed, and was replaced since: "found applied,
#     replaced since";
#   - a rejection the bus stores after its answer timed out: 503, and the
#     audit names the write that lands; a claim too, and nothing is written
#     under it: the sweep finds it not applied;
#   - with the audit refusing, an expiry writes nothing either;
#   - a version write whose answer is lost is read back, and approved; when
#     that read is lost too, the approval reads what runs; when that is lost
#     too, the claim waits for the sweep, which finds it applied;
#   - a version write the bus stores after its answer timed out: the approval
#     answers 503 and the claim waits, the change lands, and the sweep finds
#     it applied; a promote answers 503, and its change lands;
#   - with the audit refusing every record, nothing moves: an approval
#     answers 503 and the proposal stays pending, to be approved once the
#     audit takes records again; a rejection, an expiry and a promote write
#     nothing either;
#   - on a runtime without VEJAS_TOKEN, X-Vejas-Actor is not who decided;
#   - in a cluster that is not governed, a promote over a version another
#     promote replaced since it read it is refused, and the other stays; a
#     promote whose write lands after its answer timed out is named in the
#     audit before it is sent;
#   - two sweeps on two instances resolve one claim at once: one record, one
#     event; a sweep whose read of the version fails leaves the claim, says
#     why in its log, and resolves it once the read comes back; while the
#     audit refuses records, the sweep writes no fence and resolves nothing,
#     then fences and names the fence; and when the sweeps stop after a
#     fence, before they record the resolution, the next one names it.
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
RA=""; RB=""; RV=""; NP=""; PP=""; SUB=""; EV=""; CURL=""; WATCHERS=""
trap 'kill $RA $RB $RV $SUB $EV $CURL $WATCHERS $PP $NP 2>/dev/null; wait $RA $RB $RV $SUB $EV $CURL $WATCHERS $PP $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

AGENT="agent-tok-$$"; HUMAN="human-tok-$$"; OPER="operator-tok-$$"
mkdir -p "$R/flows"
for name in k0 k1 k2 k3 k4 slow slowr outr race race2 exp1 exp2 exp3 exp4 exp5 exp6 exp7 rr1 rr2 rr3 rr4 rr5 rr6 rr7 \
    rr8 sup late1 late2 lrej lclaim l1 l2 l3 aud aud2 act promo promo2 promo3 tw1 tw3 sr ra rb fc; do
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
# not for a command left running: `N … &` is a shell around it, and to kill that
# shell leaves the command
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
# how many records the audit holds
held(){ N stream info VEJAS_AUDIT --json | python3 -c 'import json, sys; print(json.load(sys.stdin)["state"]["messages"])'; }

# every audit record, the queue's and the promotes', as the audit's stream
# stores it, and every event of the queue. The stream is made here as the
# runtime makes it (connectors/audit.rs), so that its subscriber is there
# from the start: a record the stream refuses reaches a plain subscriber of
# its subject all the same, and is not in the audit
N stream add VEJAS_AUDIT --subjects 'vxaudit.>' --max-msgs 1000000 --discard old --defaults > /dev/null
nats -s "$NATS" sub "vxaudit.>" --stream VEJAS_AUDIT --all --raw > "$S/audits" 2> /dev/null & SUB=$!
nats -s "$NATS" sub "vx.proposals.events" --raw > "$S/events" 2> /dev/null & EV=$!
for _ in $(seq 100); do
  N pub vxaudit.proposals '{"probe":true}' > /dev/null 2>&1
  grep -q probe "$S/audits" && break
  sleep 0.1
done
grep -q probe "$S/audits" || { echo "the audit records never reached the subscriber" >&2; exit 1; }

cat > "$S/q.py" <<'PY'
import base64, hashlib, json, os, re, subprocess, threading, time, urllib.request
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
        if rec.get("status") not in ("pending", "approving"):
            # the move's outcome is audited just after it lands: the
            # subscriber's file has it a moment later
            time.sleep(1)
            return rec
        if time.time() > end:
            return rec
        time.sleep(0.25)
def seen(pid, out, within=150):
    """what the record became, written to `out` as soon as it settles"""
    rec = settled(pid, within=within)
    json.dump({"record": rec, "kinds": audits(pid)}, open(out + ".tmp", "w"))
    os.replace(out + ".tmp", out)
def became(out, within=160):
    """what `seen` wrote: the record, and the kinds of the audit records that name it"""
    end = time.time() + within
    while not os.path.exists(out) and time.time() < end:
        time.sleep(0.25)
    try:
        got = json.load(open(out))
    except (OSError, ValueError):
        return {}, []
    return got["record"], got["kinds"]
def records(match):
    """the audit records `match` takes, in order"""
    out = []
    for line in open(AUDITS):
        try:
            r = json.loads(line)
        except ValueError:
            continue
        if isinstance(r, dict) and match(r):
            out.append(r)
    return out
def audits(pid):
    """the kinds of the audit records that name the proposal, in order"""
    return [r.get("kind") for r in records(lambda r: r.get("proposal") == pid)]
def resolved(pid):
    """the sweep's records of the proposal's resolution"""
    return records(lambda r: r.get("proposal") == pid and r.get("kind") == "proposal-resolved")
def events(pid):
    """the moves of the proposal the queue announced, in order"""
    out = []
    for line in open(os.path.join(os.path.dirname(AUDITS), "events")):
        try:
            e = json.loads(line)
        except ValueError:
            continue
        if e.get("id") == pid:
            out.append(e.get("transition"))
    return out
def version(file):
    """the version of the flow, {} without one"""
    key = re.sub(r"[^A-Za-z0-9_-]", "_", file) + "_" + hashlib.sha256(file.encode()).hexdigest()[:8]
    out = nats("kv", "get", "VEJAS_VERSIONS", key, "--raw")
    try:
        return json.loads(out) if out and out.strip() else {}
    except ValueError:
        return {}
def last_write(file):
    """the last write of the flow's version key, a value or a marker, with its headers: None without one"""
    key = re.sub(r"[^A-Za-z0-9_-]", "_", file) + "_" + hashlib.sha256(file.encode()).hexdigest()[:8]
    out = nats("stream", "get", "KV_VEJAS_VERSIONS", "--last-for", f"$KV.VEJAS_VERSIONS.{key}", "-j")
    try:
        got = json.loads(out) if out and out.strip() else None
    except ValueError:
        return None
    if not got:
        return None
    head = base64.b64decode(got.get("hdrs") or "").decode(errors="replace")
    headers = dict(line.split(":", 1) for line in head.split("\r\n")[1:] if ":" in line)
    return {"seq": got.get("seq"), "headers": {k.strip(): v.strip() for k, v in headers.items()}}
def fencing(pid):
    """the names of the fences the audit named for the proposal before they were written"""
    return [r.get("write") for r in records(lambda r: r.get("proposal") == pid and r.get("kind") == "proposal-fencing")]
def first_kinds(kinds):
    """the kinds in the order they first came: two sweeps at once each write their intents, and
    one resolution lands"""
    return list(dict.fromkeys(kinds))
def fence_named(pid, file):
    """the fence on the flow's key as one sweep, or two at once, leave it: (it holds, the name the
    key's last write carries, the names the resolution gives, the names the audit gave first). It
    holds when the audit named that fence before it was written and the resolution names it, and
    when, one sweep alone having fenced and resolved, the resolution says it fenced"""
    wrote = ((last_write(file) or {}).get("headers") or {}).get("Vejas-Fence")
    said = resolved(pid)
    named, fenced, fences = [r.get("fence") for r in said], [r.get("fenced") for r in said], fencing(pid)
    alone = len(fences) == 1 and audits(pid).count("proposal-resolving") == 1
    holds = (wrote is not None and wrote in fences and named == [wrote]
             and (fenced == [True] or (not alone and fenced == [False])))
    return holds, wrote, named, fences
def runs(file, name="LEVEL"):
    """the value of `name` in the version the flow runs, None without one"""
    found = re.search(rf"^{name} = (\d+)$", version(file).get("source", ""), re.M)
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
stop(){ kill $RA $RB $RV 2>/dev/null; wait $RA $RB $RV 2>/dev/null; RA=""; RB=""; RV=""; }
# what a claim became, read as soon as it settles, into FILE: the bucket
# keeps a record a while after its last change, and a slow run comes to its
# check later
watch(){
  q "$1" "$2" <<'PY' &
import sys
from q import seen
seen(sys.argv[1], sys.argv[2])
PY
  WATCHERS="$WATCHERS $!"
}

echo "── a claim lives 5 s here: VEJAS_PROPOSALS_MAX_AGE_SECS=10"
start a VEJAS_PROPOSALS_MAX_AGE_SECS=10; RA=$LAST; A=$BASE
for _ in $(seq 50); do grep -q "VEJAS_PROPOSALS_MAX_AGE_SECS is 10 s, under 120" "$S/a.log" && break; sleep 0.1; done
grep -q "VEJAS_PROPOSALS_MAX_AGE_SECS is 10 s, under 120: a claim lives 5 s" "$S/a.log" \
  && ok "the runtime says at start that a claim lives 5 s, under a minute" \
  || ko "no word at start of a queue that keeps a record 10 s: $(grep 'proposal queue' "$S/a.log" | tail -1)"

echo "── v dies at each step of an approval; the other instance's sweep resolves it"
# the step, the rule that stops v there, and what the sweep makes of it
STEPS=(
  'k0|{"name":"k0","subject":"vxaudit.proposals","contains":"proposal-approving","action":"hold"}|before its intent audit'
  'k1|{"name":"k1","subject":"$KV.VEJAS_PROPOSALS.*","contains":"\"status\":\"approving\"","action":"hold"}|after its intent audit, before its claim'
  'k2|{"name":"k2","subject":"$KV.VEJAS_VERSIONS.*","action":"hold"}|after its claim, before its write'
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
from q import settled, audits, resolved, runs, fence_named
step, pid, file = sys.argv[1:4]
# the status, how the claim was resolved, the audit records it must leave, and those it cannot
# and whether the sweep wrote the flow's version so that no write of the approval lands
want = {
    "k0": ("expired", None, ["proposal-expiring", "proposal-expired"], ["proposal-approving"], None),
    "k1": ("expired", None, ["proposal-approving", "proposal-expiring", "proposal-expired"], ["proposal-resolving"], None),
    "k2": ("failed", "not applied", ["proposal-approving", "proposal-fencing", "proposal-resolving", "proposal-resolved"], ["proposal-approved"], True),
    "k3": ("approved", "found applied", ["proposal-approving", "proposal-resolving", "proposal-resolved"], ["proposal-approved", "proposal-fencing"], False),
    "k4": ("approved", "found applied", ["proposal-approving", "proposal-approved", "proposal-resolving", "proposal-resolved"], ["proposal-fencing"], False),
}[step]
rec = settled(pid)
kinds = audits(pid)
applied = runs(file) == 2
fenced = [r.get("fenced") for r in resolved(pid)]
# the fence on the key, named in the audit before it was written, and by the resolution
named_first, wrote, named, fences = fence_named(pid, file)
unfenced = fenced == [False] and named == [None] and not fences
good = (rec.get("status") == want[0] and rec.get("resolved") == want[1] and all(k in kinds for k in want[2])
        and not any(k in kinds for k in want[3]) and applied == (want[0] == "approved") and bool(kinds)
        and (want[4] is None or (named_first if want[4] else unfenced)))
if want[4] is None:
    said = ""
elif named_first:
    said = ", the version fenced, the fence named first"
elif unfenced:
    said = ", nothing fenced"
else:
    said = f", the fence {wrote}, fenced {fenced}, the resolution naming {named}, the audit naming {fences} first"
print(good, f"{rec.get('status')}, {rec.get('resolved') or 'not resolved'}{said}, the audit names it in {kinds}, the change {'runs' if applied else 'does not run'}")
PY
  read -r GOOD REST < "$S/$step.out"
  [ "$GOOD" = True ] && ok "killed $said: $REST" || ko "killed $said: $REST"
done

echo "── an approval that comes to its write past half the life of its claim writes nothing"
start v NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=10; RV=$LAST; V=$BASE
rules '[{"name":"slow","subject":"$KV.VEJAS_PROPOSALS.*","contains":"\"status\":\"approving\"","action":"delay","secs":3.5}]'
q "$A" "$V" <<'PY' > "$S/slow.out"
import sys, time
from q import propose, get, sha, approve, record, audits, runs
A, V = sys.argv[1:3]
_, rec = propose(A, "flows/slow.vjs", 2)
code, text = approve(V, rec["id"], sha(get(A, rec["id"])))
# what the audit took before the answer, in the subscriber's file
time.sleep(0.5)
now = record(rec["id"])
good = (code == 503 and "half the life of a claim" in text and now.get("status") == "failed"
        and runs("flows/slow.vjs") is None and audits(rec["id"]) == ["proposal-approving", "proposal-failed"])
print(good, code, now.get("status"), audits(rec["id"]), text[:160])
PY
grep -q '^True' "$S/slow.out" && ok "503, failed, nothing written: $(cut -d' ' -f6- "$S/slow.out" | head -c 150)" \
  || ko "an approval held 3.5 s before its write: $(head -c 400 "$S/slow.out")"
rules "[]"

# slowr: the claim held as for slow, and the audit refusing every record
# while it is on its way, after the intent: the record of the failure too.
# outr: the version write held, and the audit refusing the record of the
# outcome. Each claim stays for the sweep, once the audit takes records again
for case in 'slowr|{"name":"slowr","subject":"$KV.VEJAS_PROPOSALS.*","contains":"\"status\":\"approving\"","action":"delay","secs":3.5}' \
            'outr|{"name":"outr","subject":"$KV.VEJAS_VERSIONS.flows_outr_*","action":"delay","secs":3}'; do
  IFS='|' read -r name rule <<< "$case"
  case $name in
    slowr) echo "── a failure whose record the audit refuses: nothing moves, and the sweep resolves the claim" ;;
    *) echo "── an outcome whose record the audit refuses: the change runs, the claim stays, and the sweep finds it applied" ;;
  esac
  rules "[$rule]"
  q "$A" "flows/$name.vjs" <<'PY' > "$S/$name.p"
import sys
from q import propose, get, sha
_, rec = propose(sys.argv[1], sys.argv[2], 2)
print(rec["id"], sha(get(sys.argv[1], rec["id"])))
PY
  read -r ID DIGEST < "$S/$name.p"
  curl -s -o "$S/$name.answer" -w "%{http_code}" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" \
    -d "{\"diff_sha256\":\"$DIGEST\"}" "$V/proposals/$ID/approve" > "$S/$name.code" & CURL=$!
  HELD=""
  if acted "$name"; then
    HELD=$(held)
    N stream edit VEJAS_AUDIT --discard new --max-msgs "$HELD" -f > /dev/null
  else
    ko "$name: v never sent the write the rule holds"
  fi
  wait "$CURL" 2>/dev/null; CURL=""
  AFTER=$(held)
  THEN=$(q "$ID" <<'PY'
import sys
from q import record
print(record(sys.argv[1]).get("status"))
PY
)
  N stream edit VEJAS_AUDIT --discard old --max-msgs 1000000 -f > /dev/null
  rules "[]"
  q "$name" "$ID" <<'PY' > "$S/$name.out"
import sys
from q import settled, audits, runs, first_kinds, fence_named
name, pid = sys.argv[1:3]
rec, kinds = settled(pid, within=20), audits(pid)
# both instances sweep: each writes its intents, and one resolution lands
once = kinds.count("proposal-resolved") == 1 and kinds.count("proposal-approving") == 1
if name == "slowr":
    good = (rec.get("status") == "failed" and rec.get("resolved") == "not applied" and runs("flows/slowr.vjs") is None
            and first_kinds(kinds) == ["proposal-approving", "proposal-fencing", "proposal-resolving", "proposal-resolved"]
            and once and fence_named(pid, "flows/slowr.vjs")[0])
else:
    good = (rec.get("status") == "approved" and rec.get("resolved") == "found applied" and runs("flows/outr.vjs") == 2
            and first_kinds(kinds) == ["proposal-approving", "proposal-resolving", "proposal-resolved"] and once)
print(good, f"{rec.get('status')}, {rec.get('resolved') or 'not resolved'}, audited {kinds}")
PY
  CODE=$(cat "$S/$name.code")
  case $name in
    slowr) WANT=503; SAID="The audit refused the record of its failure (.*), so the proposal stays approving" ;;
    *) WANT=200; SAID="applied, and the audit refused the record of its outcome" ;;
  esac
  [ "$CODE" = "$WANT" ] && grep -q "$SAID" "$S/$name.answer" && [ "$THEN" = approving ] && [ -n "$HELD" ] \
    && [ "$AFTER" = "$HELD" ] && grep -q '^True' "$S/$name.out" \
    && ok "$CODE, approving at the answer, nothing audited, then the sweep: $(cut -d' ' -f2- "$S/$name.out" | head -c 160)" \
    || ko "$name: $CODE $(head -c 220 "$S/$name.answer"); $THEN at the answer; the audit held $HELD, then $AFTER; $(head -c 300 "$S/$name.out")"
done

echo "── a version write still on its way as the sweep comes: fenced, it never lands"
# race: the proxy sends v's write 8 s after v did, past its 5 s wait. race2:
# and v reads the key 5 s late too, after the fence: its write, a
# compare-and-set on what v read, still expects the key empty
RACE='{"name":"race","subject":"$KV.VEJAS_VERSIONS.flows_race_*","action":"defer","secs":8}'
RACE2='{"name":"race2","subject":"$KV.VEJAS_VERSIONS.flows_race2_*","action":"defer","secs":8},{"name":"race2m","subject":"$JS.API.STREAM.MSG.GET.KV_VEJAS_VERSIONS","contains":"flows_race2_","action":"delay","secs":5,"after":"race2","after_secs":4},{"name":"race2d","subject":"$JS.API.DIRECT.GET.KV_VEJAS_VERSIONS.*flows_race2_*","action":"delay","secs":5,"after":"race2","after_secs":4}'
for case in "race|$RACE" "race2|$RACE2"; do
  IFS='|' read -r name rule <<< "$case"
  rules "[$rule]"
  q "$A" "$V" "$name" "$PX/fired" <<'PY' > "$S/$name.out"
import sys, time
from q import propose, get, sha, approve, settled, audits, runs, record
A, V, name, fired = sys.argv[1:5]
flow = f"flows/{name}.vjs"
_, rec = propose(A, flow, 2)
code, text = approve(V, rec["id"], sha(get(A, rec["id"])))
now = settled(rec["id"], within=20)
# the write the proxy held reaches the bus 8 s after v sent it: 3 s more
sent = next((float(l.split()[3]) for l in open(fired) if l.startswith(name + " ")), time.time())
time.sleep(max(0, sent + 11 - time.time()))
kinds, applied, final = audits(rec["id"]), runs(flow) == 2, record(rec["id"])
good = (code == 503 and now.get("status") == "failed" and now.get("resolved") == "not applied" and not applied
        and final.get("status") == "failed" and kinds.count("proposal-resolved") == 1 and "proposal-approved" not in kinds)
print(good, f"{code}, {now.get('status')}, {now.get('resolved') or 'not resolved'}, audited {kinds}, the change {'runs' if applied else 'never runs'}: {text[:120]}")
PY
  read -r GOOD REST < "$S/$name.out"
  READ=1; [ "$name" = race ] || grep -q "^race2[md] " "$PX/fired" || READ=0
  case $name in
    race) what="the sweep fences the write still on its way" ;;
    *) what="and the approval reads the key after the fence" ;;
  esac
  [ "$GOOD" = True ] && grep -q "^$name " "$PX/fired" && [ "$READ" = 1 ] && ok "$what: $REST" || ko "$what (a late read: $READ): $REST"
done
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

echo "── an approval killed after its write, and the flow approved again since"
rules '[{"name":"sup","subject":"vxaudit.proposals","contains":"proposal-approved","action":"hold"}]'
q "$A" <<'PY' > "$S/sup.p"
import sys
from q import propose, get, sha
_, rec = propose(sys.argv[1], "flows/sup.vjs", 2)
print(rec["id"], sha(get(sys.argv[1], rec["id"])))
PY
read -r SUP DIGEST < "$S/sup.p"
curl -s -o "$S/sup.answer" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d "{\"diff_sha256\":\"$DIGEST\"}" \
  "$V/proposals/$SUP/approve" & CURL=$!
if acted sup; then kill -9 "$RV"; else ko "sup: v never came to its outcome audit ($(head -c 200 "$S/sup.answer"))"; kill "$RV"; fi
wait "$RV" 2>/dev/null; wait "$CURL" 2>/dev/null; RV=""; CURL=""
rules "[]"
start v NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=60; RV=$LAST; V=$BASE
q "$A" <<'PY' > "$S/sup.second"
import sys
from q import propose, get, sha, approve, runs
A = sys.argv[1]
first = runs("flows/sup.vjs")
_, rec = propose(A, "flows/sup.vjs", 3)
print(first, approve(A, rec["id"], sha(get(A, rec["id"])))[0], runs("flows/sup.vjs"))
PY
[ "$(cat "$S/sup.second")" = "2 200 3" ] || ko "the flow approved again over the claim's write: $(cat "$S/sup.second")"
watch "$SUP" "$S/sup.seen"

echo "── a claim the bus stores after its answer timed out: 503, and nothing is written under it"
rules '[{"name":"lclaim","subject":"$KV.VEJAS_PROPOSALS.*","contains":"\"status\":\"approving\"","action":"defer","secs":8}]'
q "$A" "$V" <<'PY' > "$S/lclaim.p"
import sys, time
from q import propose, get, sha, approve, record, records
A, V = sys.argv[1:3]
_, rec = propose(A, "flows/lclaim.vjs", 2)
pid = rec["id"]
code, text = approve(V, pid, sha(get(A, pid)))
then = record(pid).get("status")
end = time.time() + 15
while time.time() < end and record(pid).get("status") == "pending":
    time.sleep(0.25)
claim = record(pid)
now = claim.get("status")
# the claim carries the write its intent named, and the answer names it
intents = [r.get("write") for r in records(lambda r: r.get("proposal") == pid and r.get("kind") == "proposal-approving")]
good = (code == 503 and "Nothing was written under the claim" in text and then == "pending" and now == "approving"
        and len(intents) == 1 and claim.get("write_id") == intents[0] and intents[0] in text)
print(pid, good, f"{code}, {then} at the answer, then {now} by the write its intent named: {text[:150]}")
PY
read -r LCLAIM GOOD REST < "$S/lclaim.p"
watch "$LCLAIM" "$S/lclaim.seen"
[ "$GOOD" = True ] && grep -q "^lclaim " "$PX/fired" && ok "503, and the claim lands after: $REST" \
  || ko "a claim answered past its timeout: $GOOD $REST"
rules "[]"

echo "── approve and reject at once: one is taken"
q "$A" "$V" <<'PY' > "$S/rr.out"
import sys, time
from q import propose, get, sha, approve, decide, at_once, record, audits, runs
A, V = sys.argv[1:3]
# on one instance, then across the two
pairs = [(A, A), (A, A), (V, V), (V, V), (A, V), (V, A), (A, V), (V, A)]
for n, (yes, no) in enumerate(pairs, 1):
    flow = f"flows/rr{n}.vjs"
    _, rec = propose(A, flow, 2)
    pid, digest = rec["id"], sha(get(A, rec["id"]))
    (c1, t1), (c2, t2) = at_once([(approve, (yes, pid, digest)), (decide, (no, pid, "reject"))])
    # what the audit took before the answers, in the subscriber's file
    time.sleep(0.5)
    status, kinds, applied = record(pid).get("status"), audits(pid), runs(flow) == 2
    # a decision that read the proposal pending names its write first, and
    # that write is refused when the other one came first
    if status == "approved":
        good = (c1 == 200 and c2 == 422 and applied
                and [k for k in kinds if k != "proposal-rejecting"] == ["proposal-approving", "proposal-approved"])
    else:
        good = (status == "rejected" and c2 == 200 and c1 == 422 and not applied
                and [k for k in kinds if k != "proposal-approving"] == ["proposal-rejecting", "proposal-rejected"])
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
while read -r _ name pid _; do watch "$pid" "$S/$name.seen"; done < "$S/late.out"

echo "── a rejection the bus stores after its answer timed out: 503, and the audit names it"
rules '[{"name":"lrej","subject":"$KV.VEJAS_PROPOSALS.*","contains":"\"status\":\"rejected\"","action":"defer","secs":8}]'
q "$A" "$V" <<'PY' > "$S/lrej.out"
import sys, time
from q import propose, decide, record, records
A, V = sys.argv[1:3]
_, rec = propose(A, "flows/lrej.vjs", 2)
pid = rec["id"]
code, text = decide(V, pid, "reject")
then = record(pid).get("status")
end = time.time() + 20
while time.time() < end and record(pid).get("status") != "rejected":
    time.sleep(0.25)
now, said = record(pid), records(lambda r: r.get("proposal") == pid)
intents = [r.get("write") for r in said if r.get("kind") == "proposal-rejecting"]
good = (code == 503 and "did not answer its move to rejected" in text and len(intents) == 1 and intents[0] in text
        and then == "pending" and now.get("status") == "rejected" and now.get("write_id") == intents[0])
print(good, f"{code}, {then} at the answer, then {now.get('status')} by the write the audit named first, audited {[r.get('kind') for r in said]}: {text[:150]}")
PY
grep -q '^True' "$S/lrej.out" && grep -q "^lrej " "$PX/fired" \
  && ok "503, and the rejection that lands is the one its intent named: $(cut -d' ' -f2- "$S/lrej.out" | head -c 220)" \
  || ko "a rejection answered past its timeout: $(head -c 500 "$S/lrej.out")"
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
# of the case's own key alone: no other flow's read of its version is one of them
LOST_R='{"name":"NAMEd","subject":"$JS.API.DIRECT.GET.KV_VEJAS_VERSIONS.*flows_NAME_*","action":"drop_reply","after":"NAME","after_secs":4,"count":COUNT},{"name":"NAMEm","subject":"$JS.API.STREAM.MSG.GET.KV_VEJAS_VERSIONS","contains":"flows_NAME_","action":"drop_reply","after":"NAME","after_secs":4,"count":COUNT}'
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

echo "── with the audit refusing every record, nothing moves"
q "$A" <<'PY' > "$S/aud.p"
import sys
from q import propose, get, sha
_, rec = propose(sys.argv[1], "flows/aud.vjs", 2)
_, two = propose(sys.argv[1], "flows/aud2.vjs", 2)
print(rec["id"], sha(get(sys.argv[1], rec["id"])), two["id"])
PY
read -r ID DIGEST ID2 < "$S/aud.p"
# a record of a later release, which a decision expires
printf '{"id":"p-later-aud","kind":"of-a-later-release","tool":"isolate_host","input":{"host":"h"},"author":"mcp","created_at":%s,"status":"pending"}' \
  "$(date +%s)" | N kv put VEJAS_PROPOSALS p-later-aud > /dev/null
HELD=$(held)
N stream edit VEJAS_AUDIT --discard new --max-msgs "$HELD" -f > /dev/null
C=$(curl -s -o "$S/body" -w "%{http_code}" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d "{\"diff_sha256\":\"$DIGEST\"}" "$A/proposals/$ID/approve")
C2=$(curl -s -o "$S/body2" -w "%{http_code}" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d '{}' "$A/proposals/$ID2/reject")
C3=$(curl -s -o "$S/body3" -w "%{http_code}" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d '{}' "$A/proposals/p-later-aud/reject")
AFTER=$(held)
N stream edit VEJAS_AUDIT --discard old --max-msgs 1000000 -f > /dev/null
q "$ID" <<'PY' > "$S/aud.out"
import sys
from q import record, runs
rec = record(sys.argv[1])
print(rec.get("status") == "pending" and "claimed_on" not in rec and runs("flows/aud.vjs") is None,
      rec.get("status"), rec.get("claimed_on"))
PY
[ "$C" = 503 ] && grep -q "nothing was written: the audit refused the record of the approval" "$S/body" \
  && grep -q "The proposal stays pending" "$S/body" && grep -q '^True' "$S/aud.out" && [ "$AFTER" = "$HELD" ] \
  && ok "an approval: 503, the proposal stays pending and unclaimed, nothing written, and the audit holds what it held" \
  || ko "an approval with the audit refusing: $C $(head -c 200 "$S/body"); $(head -c 200 "$S/aud.out"); the audit held $HELD, then $AFTER"
STILL=$(q "$ID2" <<'PY'
import sys
from q import record
print(record(sys.argv[1]).get("status"))
PY
)
[ "$C2" = 503 ] && grep -q "nothing was rejected: the audit refused the record of the rejection" "$S/body2" && [ "$STILL" = pending ] \
  && ok "a rejection the audit refuses: 503, and the proposal stays pending" \
  || ko "a rejection with the audit refusing: $C2 $(head -c 200 "$S/body2"), the proposal is $STILL"
LATER=$(q <<'PY'
from q import record
print(record("p-later-aud").get("status"))
PY
)
[ "$C3" = 422 ] && grep -q "was not expired: the audit refused the record of its expiry" "$S/body3" && [ "$LATER" = pending ] \
  && ok "an expiry the audit refuses: the record of a later release stays pending" \
  || ko "an expiry with the audit refusing: $C3 $(head -c 300 "$S/body3"), the record is $LATER"
q "$A" "$ID" "$DIGEST" <<'PY' > "$S/aud.again"
import sys
from q import approve, settled, audits, runs
A, pid, digest = sys.argv[1:4]
code, text = approve(A, pid, digest)
rec = settled(pid, within=10)
kinds = audits(pid)
good = code == 200 and rec.get("status") == "approved" and runs("flows/aud.vjs") == 2 and kinds == ["proposal-approving", "proposal-approved"]
print(good, f"{code}, {rec.get('status')}, audited {kinds}: {text[:120]}")
PY
grep -q '^True' "$S/aud.again" \
  && ok "the audit takes records again: the proposal is approved, and the audit holds that approval only: $(cut -d' ' -f2- "$S/aud.again" | head -c 140)" \
  || ko "the approval once the audit took records again: $(head -c 300 "$S/aud.again")"

echo "── the claims whose writes landed late, once the sweep came"
q "$S" <<'PY' > "$S/late.end"
import sys
from q import became
for name in ("late1", "late2"):
    rec, kinds = became(f"{sys.argv[1]}/{name}.seen")
    good = (rec.get("status") == "approved" and rec.get("resolved") == "found applied" and "proposal-resolving" in kinds
            and [k for k in kinds if k != "proposal-resolving"] == ["proposal-approving", "proposal-resolved"])
    print(good, name, f"{rec.get('status')}, {rec.get('resolved') or 'not resolved'}, audited {kinds}")
PY
[ "$(grep -c '^True' "$S/late.end")" = 2 ] \
  && ok "the sweep found both applied: $(grep late2 "$S/late.end" | cut -d' ' -f3- | head -c 160)" \
  || ko "the claims of the late writes: $(tr '\n' '|' < "$S/late.end" | head -c 500)"
q "$S" <<'PY' > "$S/sup.end"
import sys
from q import became, runs
rec, kinds = became(f"{sys.argv[1]}/sup.seen")
good = (rec.get("status") == "approved" and rec.get("resolved") == "found applied, replaced since" and runs("flows/sup.vjs") == 3
        and kinds.count("proposal-resolved") == 1 and "proposal-approved" not in kinds)
print(good, f"{rec.get('status')}, {rec.get('resolved') or 'not resolved'}, the flow runs LEVEL = {runs('flows/sup.vjs')}, audited {kinds}")
PY
grep -q '^True' "$S/sup.end" && ok "a claim whose write was replaced since: $(cut -d' ' -f2- "$S/sup.end" | head -c 200)" \
  || ko "the claim replaced since: $(head -c 400 "$S/sup.end")"
q "$S" <<'PY' > "$S/lclaim.end"
import sys
from q import became, runs
rec, kinds = became(f"{sys.argv[1]}/lclaim.seen")
good = (rec.get("status") == "failed" and rec.get("resolved") == "not applied" and rec.get("writes") == "version"
        and "version_at" in rec and runs("flows/lclaim.vjs") is None and kinds.count("proposal-approving") == 1
        and "proposal-fencing" in kinds and kinds.count("proposal-resolved") == 1)
print(good, f"{rec.get('status')}, {rec.get('resolved') or 'not resolved'}, audited {kinds}")
PY
grep -q '^True' "$S/lclaim.end" && ok "the claim that landed after its answer: $(cut -d' ' -f2- "$S/lclaim.end" | head -c 200)" \
  || ko "the claim that landed late: $(head -c 400 "$S/lclaim.end")"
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
from q import call, runs, version, records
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
landed = version("flows/promo2.vjs").get("hash")
intents = records(lambda r: r.get("kind") == "promote-intent" and r.get("file") == "flows/promo2.vjs")
named = [r for r in intents if r.get("version") == landed and r.get("after") == 7 and r.get("name") == "LEVEL"]
good = code == 503 and "did not answer" in text and then is None and now == 7 and len(intents) == 1 and named and landed in text
print(good, f"{code} {text[:150]}; the flow ran LEVEL = {then} at the answer, then {now}, named by {len(named)} intent")
PY
grep -q '^True' "$S/promo2.out" && grep -q "^promo2 " "$PX/fired" \
  && ok "a promote whose write the bus stores after its answer timed out: $(cut -d' ' -f2- "$S/promo2.out" | head -c 220)" \
  || ko "a promote answered past its timeout: $(head -c 500 "$S/promo2.out")"
rules "[]"

HELD=$(held)
N stream edit VEJAS_AUDIT --discard new --max-msgs "$HELD" -f > /dev/null
C=$(curl -s -o "$S/body" -w "%{http_code}" -X POST "${J[@]}" -d '{"file":"flows/promo3.vjs","name":"LEVEL","key":"-","value":7}' "$V/surface/set")
AFTER=$(held)
N stream edit VEJAS_AUDIT --discard old --max-msgs 1000000 -f > /dev/null
WROTE=$(q <<'PY'
from q import runs
print(runs("flows/promo3.vjs"))
PY
)
[ "$C" = 503 ] && grep -q "the promote wrote nothing: the audit refused its record" "$S/body" && [ "$WROTE" = None ] && [ "$AFTER" = "$HELD" ] \
  && ok "a promote whose record the audit refuses: 503, and nothing written" \
  || ko "a promote with the audit refusing: $C $(head -c 200 "$S/body"); the flow runs LEVEL = $WROTE; the audit held $HELD, then $AFTER"
stop

echo "── a claim lives 8 s here, and both instances reach the bus through the proxy"
start d1 NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=16; RA=$LAST; A=$BASE
start d2 NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=16; RB=$LAST

echo "── two sweeps resolve one claim at once: it is resolved once"
# once v is dead, each read of the flow's version waits 2 s at the proxy, so
# that the sweeps of d1 and d2 read it at once. The bucket drops a record 16 s
# after its last change: each is read as soon as it is resolved
SLOW='{"name":"slowm-NAME","subject":"$JS.API.STREAM.MSG.GET.KV_VEJAS_VERSIONS","contains":"flows_NAME_","action":"delay","secs":2,"count":400},{"name":"slowd-NAME","subject":"$JS.API.DIRECT.GET.KV_VEJAS_VERSIONS.*flows_NAME_*","action":"delay","secs":2,"count":400}'
: > "$S/tw.out"
for entry in 'tw1|{"name":"tw1","subject":"$KV.VEJAS_VERSIONS.flows_tw1_*","action":"hold"}' \
             'tw3|{"name":"tw3","subject":"vxaudit.proposals","contains":"proposal-approved","action":"hold"}'; do
  IFS='|' read -r step rule <<< "$entry"
  start dv NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=16; RV=$LAST; V=$BASE
  rules "[$rule]"
  q "$A" "flows/$step.vjs" <<'PY' > "$S/$step.p"
import sys
from q import propose, get, sha
_, rec = propose(sys.argv[1], sys.argv[2], 5)
print(rec["id"], sha(get(sys.argv[1], rec["id"])))
PY
  read -r ID DIGEST < "$S/$step.p"
  curl -s -o "$S/$step.answer" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d "{\"diff_sha256\":\"$DIGEST\"}" \
    "$V/proposals/$ID/approve" & CURL=$!
  if acted "$step"; then kill -9 "$RV"; else ko "$step: v never came to the write the rule holds"; kill "$RV"; fi
  wait "$RV" 2>/dev/null; wait "$CURL" 2>/dev/null; RV=""; CURL=""
  MARK=$(wc -l < "$PX/fired")
  rules "[${SLOW//NAME/$step}]"
  q "$ID" <<'PY'
import sys, time
from q import settled
settled(sys.argv[1], within=30)
time.sleep(4.5)
PY
  rules "[]"
  tail -n +$((MARK + 1)) "$PX/fired" | grep '^slow' > "$S/$step.slow"
  q "$S" "$step" "$ID" <<'PY' >> "$S/tw.out"
import sys
from q import record, audits, events, runs
S, step, pid = sys.argv[1:4]
slow = [l.split() for l in open(f"{S}/{step}.slow") if l.strip()]
stamps = sorted(float(l[3]) for l in slow)
both = len({l[2] for l in slow}) >= 2 and any(b - a < 2.0 for a, b in zip(stamps, stamps[1:]))
rec, kinds = record(pid), audits(pid)
moves = [m for m in events(pid) if m in ("approved", "failed")]
want = "approved" if step == "tw3" else "failed"
good = (kinds.count("proposal-resolved") == 1 and len(moves) == 1 and rec.get("status") == want
        and (runs(f"flows/{step}.vjs") == 5) == (step == "tw3") and both)
print(good, step, f"{rec.get('status')}, {rec.get('resolved')}, audited {kinds}, announced {moves}; the sweeps read at once: {both}")
PY
done
[ "$(grep -c '^True' "$S/tw.out")" = 2 ] \
  && ok "killed before its write, and after it: one resolution, one event each: $(grep tw3 "$S/tw.out" | cut -d' ' -f3- | head -c 200)" \
  || ko "two sweeps at once: $(tr '\n' '|' < "$S/tw.out" | head -c 700)"

echo "── a sweep whose read of the version fails: the claim waits, and the log says why"
# a read the bus never answers takes 10 s: a claim lives 25 s here, and the
# bucket keeps its record 50 s
stop
start s1 NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=50; RA=$LAST; A=$BASE
start s2 NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=50; RB=$LAST
start sv NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=50; RV=$LAST; V=$BASE
rules '[{"name":"sr","subject":"vxaudit.proposals","contains":"proposal-approved","action":"hold"}]'
q "$A" <<'PY' > "$S/sr.p"
import sys
from q import propose, get, sha
_, rec = propose(sys.argv[1], "flows/sr.vjs", 5)
print(rec["id"], sha(get(sys.argv[1], rec["id"])))
PY
read -r ID DIGEST < "$S/sr.p"
curl -s -o "$S/sr.answer" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d "{\"diff_sha256\":\"$DIGEST\"}" \
  "$V/proposals/$ID/approve" & CURL=$!
if acted sr; then kill -9 "$RV"; else ko "sr: v never came to its outcome audit"; kill "$RV"; fi
wait "$RV" 2>/dev/null; wait "$CURL" 2>/dev/null; RV=""; CURL=""
# from 4 s before the claim ends, the next two reads of the flow's version get
# no answer: the sweeps', one on each instance
q "$ID" <<'PY'
import sys, time
from q import record
at = record(sys.argv[1]).get("decided_at") or time.time()
time.sleep(max(0, at + 21 - time.time()))
PY
rules '[{"name":"srm","subject":"$JS.API.STREAM.MSG.GET.KV_VEJAS_VERSIONS","contains":"flows_sr_","action":"drop_reply","count":2},{"name":"srd","subject":"$JS.API.DIRECT.GET.KV_VEJAS_VERSIONS.*flows_sr_*","action":"drop_reply","count":2}]'
q "$ID" <<'PY' > "$S/sr.out"
import sys
from q import settled, audits, runs
pid = sys.argv[1]
rec, kinds = settled(pid, within=45), audits(pid)
good = (rec.get("status") == "approved" and rec.get("resolved") == "found applied" and runs("flows/sr.vjs") == 5
        and kinds.count("proposal-resolved") == 1)
print(good, f"{rec.get('status')}, {rec.get('resolved') or 'not resolved'}, audited {kinds}")
PY
rules "[]"
SAID=$(cat "$S/s1.log" "$S/s2.log" | grep "proposal $ID: the sweep could not tell what became of the change it carries" | head -1)
grep -q '^True' "$S/sr.out" && [ -n "$SAID" ] && grep -q "^sr[md] " "$PX/fired" \
  && ok "the claim waits while the read fails, then is found applied once: $(cut -d' ' -f2- "$S/sr.out" | head -c 160); the log: ${SAID:0:160}" \
  || ko "a sweep whose read fails: $(head -c 300 "$S/sr.out"); the log: ${SAID:-nothing}; reads lost: $(grep -c '^sr[md] ' "$PX/fired")"

echo "── while the audit refuses records, the sweep writes no fence and resolves nothing"
# ra: v dies before its write, so the sweep has a fence to write; rb: v dies
# after its write, so the sweep has the resolution to write. The audit refuses
# every record from then until 4 s past the end of rb's claim, the later one
for name in ra rb; do
  start sv NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=50; RV=$LAST; V=$BASE
  case $name in
    ra) rules '[{"name":"ra","subject":"$KV.VEJAS_VERSIONS.flows_ra_*","action":"hold"}]' ;;
    *) rules '[{"name":"rb","subject":"vxaudit.proposals","contains":"proposal-approved","action":"hold"}]' ;;
  esac
  q "$A" "flows/$name.vjs" <<'PY' > "$S/$name.p"
import sys
from q import propose, get, sha
_, rec = propose(sys.argv[1], sys.argv[2], 5)
print(rec["id"], sha(get(sys.argv[1], rec["id"])))
PY
  read -r ID DIGEST < "$S/$name.p"
  curl -s -o "$S/$name.answer" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d "{\"diff_sha256\":\"$DIGEST\"}" \
    "$V/proposals/$ID/approve" & CURL=$!
  if acted "$name"; then kill -9 "$RV"; else ko "$name: v never came to the write the rule holds"; kill "$RV"; fi
  wait "$RV" 2>/dev/null; wait "$CURL" 2>/dev/null; RV=""; CURL=""
  rules "[]"
done
read -r RA_ID _ < "$S/ra.p"; read -r RB_ID _ < "$S/rb.p"
HELD=$(held)
N stream edit VEJAS_AUDIT --discard new --max-msgs "$HELD" -f > /dev/null
q "$RA_ID" "$RB_ID" <<'PY' > "$S/ra.mid"
import sys, time
from q import record, last_write
ra, rb = sys.argv[1:3]
at = record(rb).get("decided_at") or time.time()
time.sleep(max(0, at + 29 - time.time()))
print(record(ra).get("status"), record(rb).get("status"), last_write("flows/ra.vjs") is None)
PY
AFTER=$(held)
N stream edit VEJAS_AUDIT --discard old --max-msgs 1000000 -f > /dev/null
q "$RA_ID" "$RB_ID" <<'PY' > "$S/ra.out"
import sys
from q import settled, audits, runs, first_kinds, fence_named
ra, rb = sys.argv[1:3]
# both instances sweep once the audit takes records: each writes its intents, and one resolution lands
rec, kinds = settled(ra, within=15), audits(ra)
named_first, wrote, named, fences = fence_named(ra, "flows/ra.vjs")
fenced = (rec.get("status") == "failed" and rec.get("resolved") == "not applied" and runs("flows/ra.vjs") is None
          and first_kinds(kinds) == ["proposal-approving", "proposal-fencing", "proposal-resolving", "proposal-resolved"]
          and kinds.count("proposal-resolved") == 1 and named_first)
rec2, kinds2 = settled(rb, within=15), audits(rb)
applied = (rec2.get("status") == "approved" and rec2.get("resolved") == "found applied" and runs("flows/rb.vjs") == 5
           and first_kinds(kinds2) == ["proposal-approving", "proposal-resolving", "proposal-resolved"]
           and kinds2.count("proposal-resolved") == 1)
print(fenced and applied, f"ra {rec.get('status')}, {rec.get('resolved') or 'not resolved'}, audited {kinds}, the fence {wrote},"
      f" named by the resolution as {named}, the audit named {fences} first; rb {rec2.get('status')},"
      f" {rec2.get('resolved') or 'not resolved'}, audited {kinds2}")
PY
FENCE_SAID=$(cat "$S/s1.log" "$S/s2.log" | grep "proposal $RA_ID: .*the audit refused the record of the fence it would write" | head -1)
RES_SAID=$(cat "$S/s1.log" "$S/s2.log" | grep "proposal $RB_ID: the audit refused the record of its resolution" | head -1)
[ "$(cat "$S/ra.mid")" = "approving approving True" ] && [ "$AFTER" = "$HELD" ] && [ -n "$FENCE_SAID" ] && [ -n "$RES_SAID" ] \
  && grep -q '^True' "$S/ra.out" \
  && ok "both approving while the audit refused, no fence written, then: $(cut -d' ' -f2- "$S/ra.out" | head -c 260)" \
  || ko "the sweep while the audit refuses: $(cat "$S/ra.mid") past the claims, the audit held $HELD then $AFTER; $(head -c 400 "$S/ra.out"); the logs: ${FENCE_SAID:-nothing} | ${RES_SAID:-nothing}"

echo "── the sweeps stop after a fence, before they record the resolution: the next one names that fence"
start sv NATS_URL="$VIA" VEJAS_PROPOSALS_MAX_AGE_SECS=50; RV=$LAST; V=$BASE
rules '[{"name":"fc","subject":"$KV.VEJAS_VERSIONS.flows_fc_*","action":"hold"}]'
q "$A" <<'PY' > "$S/fc.p"
import sys
from q import propose, get, sha
_, rec = propose(sys.argv[1], "flows/fc.vjs", 5)
print(rec["id"], sha(get(sys.argv[1], rec["id"])))
PY
read -r ID DIGEST < "$S/fc.p"
curl -s -o "$S/fc.answer" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d "{\"diff_sha256\":\"$DIGEST\"}" \
  "$V/proposals/$ID/approve" & CURL=$!
if acted fc; then kill -9 "$RV"; else ko "fc: v never came to its write"; kill "$RV"; fi
wait "$RV" 2>/dev/null; wait "$CURL" 2>/dev/null; RV=""; CURL=""
# the records of the resolution stop where they are sent, on s1 and s2 alike:
# the first one stops both, after the fence
rules '[{"name":"fcr","subject":"vxaudit.proposals","contains":"proposal-resolving","action":"hold","count":10}]'
q "$ID" <<'PY'
import sys, time
from q import record
at = record(sys.argv[1]).get("decided_at") or time.time()
time.sleep(max(0, at + 20 - time.time()))
PY
if acted fcr; then kill -9 "$RA" "$RB"; else ko "fc: no sweep came to the record of its resolution"; kill "$RA" "$RB"; fi
wait "$RA" "$RB" 2>/dev/null; RA=""; RB=""
rules "[]"
# an instance that reaches the bus directly comes after them
start s3 VEJAS_PROPOSALS_MAX_AGE_SECS=50; RA=$LAST; A=$BASE
q "$ID" <<'PY' > "$S/fc.out"
import sys
from q import settled, audits, resolved, runs, fencing, last_write
pid = sys.argv[1]
rec, kinds, said = settled(pid, within=30), audits(pid), resolved(pid)
wrote = (last_write("flows/fc.vjs") or {}).get("headers", {}).get("Vejas-Fence")
good = (rec.get("status") == "failed" and rec.get("resolved") == "not applied" and runs("flows/fc.vjs") is None
        and wrote is not None and wrote in fencing(pid) and [r.get("fence") for r in said] == [wrote]
        and [r.get("fenced") for r in said] == [False])
print(good, f"{rec.get('status')}, {rec.get('resolved') or 'not resolved'}, the fence {wrote}, named by the resolution as "
      f"{[r.get('fence') for r in said]}, the audit named {fencing(pid)} before; audited {kinds}")
PY
grep -q '^True' "$S/fc.out" && ok "$(cut -d' ' -f2- "$S/fc.out" | head -c 300)" || ko "a fence whose sweep stopped: $(head -c 500 "$S/fc.out")"
stop

[ $fail -eq 0 ] && echo "AN APPROVAL HOLDS UNDER FAULTS" || echo "APPROVAL FAULTS REGRESSION — do not ship"
exit $fail
