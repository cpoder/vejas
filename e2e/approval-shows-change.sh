#!/bin/bash
# A person approves the change they read, all of it (ADR-0024, amended
# 2026-12-03). When a proposal is submitted the runtime computes what
# approving writes and keeps its line diff with the proposal. The panel shows
# that diff whole and raw, the characters that hide or reorder a line as
# escapes, a value it masks masked. An approval carries the SHA-256 of the
# change shown, which the runtime checks against the change approving makes:
#   - the view the panel reads carries the whole change and its SHA-256, and
#     the panel's own script computes the same SHA-256 (node);
#   - a value the panel masks stays masked, and its line says a secret value
#     changes there; a literal's new value shows whole, what the panel masks
#     in it masked (node);
#   - the panel's script shows a bidirectional override as an escape (node);
#   - an approval without the SHA-256 is refused and the proposal stays
#     pending; one with another SHA-256 is refused, and the proposal expires,
#     audited, with nothing written;
#   - a file moved after the proposal was made: approving it is refused, and
#     the proposal expires, audited;
#   - a proposal kept from before proposals carried their change expires,
#     audited;
#   - the right SHA-256 writes what was shown; in a cluster, the version
#     shown, against the version the flow runs;
#   - a change too big to read and a version that does not parse are refused
#     when submitted.
#   e2e/approval-shows-change.sh      (needs nats-server, the nats CLI and node)
#   BIN=path/to/vejas-runtime e2e/approval-shows-change.sh
set -uo pipefail
cd "$(dirname "$0")/.."

# the newer of release and debug, as e2e/lease-handoff.sh picks it
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
command -v node > /dev/null || { echo "node is needed: the panel's own script is run" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
trap 'kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

AGENT="agent-tok-$$"; HUMAN="human-tok-$$"
mkdir -p "$R/flows" "$R/services"
cat > "$R/flows/route.vjs" <<'VJS'
# flow: route
source "vx.asc.in"
LEVEL = 1
LABEL = "plain"
emit "vx.asc.out", {level: LEVEL, label: LABEL}
VJS
cat > "$R/services/label.vjs" <<'VJS'
# service: label
PREFIX = "old"
API_TOKEN = "tok-before-1"
label = f"{PREFIX}-{x}"
VJS
cat > "$R/services/conn.vjs" <<'VJS'
# service: conn
CONN = {user: "u-1", password: "pw-stays-3"}
conn = f"c-{x}"
VJS

nats-server -js -sd "$S/n" -a 127.0.0.1 -p -1 > "$S/nats.out" 2>&1 & NP=$!
NATS_PORT=""
for _ in $(seq 100); do
  NATS_PORT=$(grep -o 'Listening for client connections on 127.0.0.1:[0-9]*' "$S/nats.out" | grep -o '[0-9]*$')
  [ -n "$NATS_PORT" ] && break
  sleep 0.1
done
[ -n "$NATS_PORT" ] || { echo "nats-server never said its port" >&2; exit 1; }
NATS="nats://127.0.0.1:$NATS_PORT"
PORT=$(free_port); H="http://127.0.0.1:$PORT"

# governed mode: the agent holds VEJAS_TOKEN, the person the approval token;
# a single instance, or a cluster's with CLUSTER=1
start(){
  local cluster=(-u VEJAS_CLUSTER)
  [ "${CLUSTER:-}" = 1 ] && cluster=(VEJAS_CLUSTER=1 VEJAS_INSTANCE=a)
  env "${cluster[@]}" NATS_URL="$NATS" VEJAS_ROOT="$R" VEJAS_REQUIRE_APPROVAL=1 VEJAS_TOKEN="$AGENT" \
    VEJAS_APPROVAL_TOKEN="$HUMAN" VEJAS_HTTP_ADDR="127.0.0.1:$PORT" "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
  for _ in $(seq 300); do
    curl -sf -o /dev/null "$H/healthz" && return 0
    kill -0 $RT 2>/dev/null || { echo "the runtime exited: $(tail -3 "$S/rt.log")" >&2; exit 1; }
    sleep 0.1
  done
  echo "the runtime never answered: $(tail -5 "$S/rt.log")" >&2; exit 1
}
start

J=(-H 'Content-Type: application/json')
# approve a proposal as the person: its id, then the body; the answer in $S/body
approve(){ curl -s -o "$S/body" -w "%{http_code}" -X POST "${J[@]}" -H "X-Approval-Token: $HUMAN" -d "$2" "$H/proposals/$1/approve"; }
# a tools/call as the agent: the tool, then its arguments; prints "ERR <text>" or "OK <text>"
mcp(){
  python3 -c 'import json, sys; print(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
    "params": {"name": sys.argv[1], "arguments": json.loads(sys.argv[2])}}))' "$1" "$2" \
    | curl -s --max-time 30 -X POST "${J[@]}" -H "Authorization: Bearer $AGENT" -d @- "$H/mcp" \
    | python3 -c 'import json, sys
r = json.load(sys.stdin).get("result", {})
print(("ERR " if r.get("isError") else "OK ") + r.get("content", [{}])[0].get("text", ""))'
}
# vejas_propose's arguments for a version: the file, then the file holding the candidate
version(){
  python3 -c 'import json, sys
print(json.dumps({"kind": "version", "payload": {"file": sys.argv[1], "candidate": open(sys.argv[2], encoding="utf-8").read()}}))' "$1" "$2"
}
# the id of the proposal vejas_propose answered
id_of(){ printf '%s' "${1#OK }" | python3 -c 'import json, sys; print(json.load(sys.stdin)["id"])' 2>/dev/null; }
# a proposal as GET /proposals shows it, into $S/p.json; its status printed
fetch(){
  curl -s "$H/proposals" | python3 -c 'import json, sys
p = next((p for p in json.load(sys.stdin)["proposals"] if p["id"] == sys.argv[1]), {})
json.dump(p, open(sys.argv[2], "w"))
print(p.get("status", "none"))' "$1" "$S/p.json"
}
# the text an approval names, rebuilt from the change a proposal shows, and its SHA-256
sha_of(){
  python3 -c 'import hashlib, json, sys
p = json.load(open(sys.argv[1]))
text = "\n".join([p["kind"] + " " + p["payload"]["file"]] + [l[0] + "".join("hidden" if x is None else x for x in l[1]) for l in p["change"]["lines"]])
print(hashlib.sha256(text.encode()).hexdigest())' "$1"
}
# the audit records the bus holds, one per line
audit(){
  local last seq
  last=$(nats -s "$NATS" stream info VEJAS_AUDIT --json 2>/dev/null \
    | python3 -c 'import json, sys; print(json.load(sys.stdin)["state"]["last_seq"])' 2>/dev/null)
  for seq in $(seq 1 "${last:-0}"); do
    nats -s "$NATS" stream get VEJAS_AUDIT "$seq" --json 2>/dev/null \
      | python3 -c 'import base64, json, sys; print(base64.b64decode(json.load(sys.stdin)["data"]).decode())' 2>/dev/null
  done
}
# an audit record of a proposal's expiry that holds a text: the id, the text
expired_audited(){
  local _
  for _ in $(seq 10); do
    audit | grep '"proposal-expired"' | grep "\"$1\"" | grep -q "$2" && return 0
    sleep 0.5
  done
  return 1
}

# a version of flows/route.vjs: two lines change, one holds a bidirectional
# override, and one new line is 5 000 characters long
RLO=$(python3 -c 'print(chr(0x202E), end="")')
LONG=$(python3 -c 'print("n" * 5000, end="")')
cp "$R/flows/route.vjs" "$S/route.before"
sed -e 's/^LEVEL = 1$/LEVEL = 2/' -e "s/^LABEL = \"plain\"$/LABEL = \"pl${RLO}ain\"\nNOTE = \"${LONG}\"/" \
  "$R/flows/route.vjs" > "$S/route.vjs"

echo "── the view the panel reads carries the whole change"
OUT=$(mcp vejas_propose "$(version flows/route.vjs "$S/route.vjs")")
ID=$(id_of "$OUT")
if [ "${OUT:0:3}" = "OK " ] && [ -n "$ID" ]; then ok "a version is proposed"; else ko "vejas_propose answered: ${OUT:0:200}"; fi
fetch "$ID" > /dev/null
WHOLE=$(python3 -c 'import json, sys
p = json.load(open(sys.argv[1]))
lines = p.get("change", {}).get("lines", [])
text = lambda l: "".join(x or "" for x in l[1])
added = [text(l) for l in lines if l[0] == "+"]
removed = [text(l) for l in lines if l[0] == "-"]
want_added = ["LEVEL = 2", "LABEL = \"pl" + chr(0x202E) + "ain\"", "NOTE = \"" + "n" * 5000 + "\""]
print("yes" if added == want_added and removed == ["LEVEL = 1", "LABEL = \"plain\""] else f"added {[a[:40] for a in added]} removed {removed}")' "$S/p.json")
[ "$WHOLE" = yes ] && ok "every line it changes, whole: the 5 000 characters, the override as it is" || ko "the change shown: $WHOLE"
SHA=$(sha_of "$S/p.json")
GIVEN=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["change"]["sha256"])' "$S/p.json")
[ -n "$SHA" ] && [ "$SHA" = "$GIVEN" ] && ok "its SHA-256 names that text" || ko "the SHA-256 shown is '$GIVEN', the text's '$SHA'"

echo "── the panel's own script: the same SHA-256, and the override as an escape"
curl -s "$H/" > "$S/panel.html"
python3 - "$S/panel.html" "$S/review.js" <<'PY'
import sys
lines = open(sys.argv[1], encoding="utf-8").read().splitlines()
at = lambda prefix, after=0: next(i for i, l in enumerate(lines) if i >= after and l.startswith(prefix))
start, end = at("// Reviewed text:"), at("// (end of reviewed text")
# the masks the reviewed text uses: the pattern as served, then keyAsRead to masked
masks = [lines[at("const SECRET_KEY_PATTERN = ")]] + lines[at("const keyAsRead = "):at("const masked = ") + 1]
esc = lines[at("const esc = ")]
open(sys.argv[2], "w", encoding="utf-8").write("\n".join([esc] + masks + lines[start:end]))
PY
cat > "$S/run.js" <<'JS'
const fs = require('fs');
const [code, proposal] = [fs.readFileSync(process.argv[2], 'utf8'), JSON.parse(fs.readFileSync(process.argv[3], 'utf8'))];
const panel = new Function(code + '\nreturn {sha256Hex, reviewText, rawHtml, changeHtml, literalValueHtml};')();
const rlo = String.fromCodePoint(0x202E);
const card = panel.changeHtml(proposal.change.lines);
process.stdout.write(JSON.stringify({
  sha: panel.sha256Hex(panel.reviewText(proposal)),
  abc: panel.sha256Hex('abc'),
  shown: panel.rawHtml('pl' + rlo + 'ain'),
  card_holds_rlo: card.includes(rlo),
  card_shows_escape: card.includes('\\u{202E}'),
  card_holds_long: card.includes('n'.repeat(5000)),
  value: proposal.kind === 'set_literal' ? panel.literalValueHtml(proposal.payload.value, proposal.change.secret) : null,
}));
JS
if node "$S/run.js" "$S/review.js" "$S/p.json" > "$S/node.json" 2> "$S/node.err"; then
  python3 - "$S/node.json" "$SHA" <<'PY' > "$S/node.out"
import json, sys
r = json.load(open(sys.argv[1]))
checks = [
    (r["abc"] == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
     "its SHA-256 of abc is the standard's", f"its SHA-256 of abc is {r['abc']}"),
    (r["sha"] == sys.argv[2], "it computes the SHA-256 the runtime shows",
     f"it computes {r['sha']}, the runtime shows {sys.argv[2]}"),
    (chr(0x202E) not in r["shown"] and "\\u{202E}" in r["shown"] and "rv-esc" in r["shown"],
     "it shows a bidirectional override as an escape", f"it shows the override as {r['shown']!r}"),
    (not r["card_holds_rlo"] and r["card_shows_escape"], "the change it renders holds the escape, never the override",
     "the change it renders holds the override raw, or no escape"),
    (r["card_holds_long"], "the change it renders holds the long line whole", "the long line is not whole"),
]
for good, yes, no in checks:
    print(("ok " + yes) if good else ("ko " + no))
PY
  while read -r verdict what; do
    if [ "$verdict" = ok ]; then ok "the panel: $what"; else ko "the panel: $what"; fi
  done < "$S/node.out"
else
  ko "node could not run the panel's script: $(head -c 300 "$S/node.err")"
fi

echo "── an approval without the SHA-256 is refused, and the proposal stays pending"
C=$(approve "$ID" '{}')
[ "$C" = 422 ] && grep -q 'diff_sha256' "$S/body" && ok "refused ($C), with why" || ko "approved without the SHA-256: $C $(head -c 200 "$S/body")"
[ "$(fetch "$ID")" = pending ] && ok "the proposal stays pending" || ko "the proposal is $(fetch "$ID")"
cmp -s "$R/flows/route.vjs" "$S/route.before" && ok "nothing is written" || ko "flows/route.vjs changed"

echo "── an approval with another SHA-256 is refused, and the proposal expires, audited"
OTHER=$(printf 'x' | sha256sum | cut -d' ' -f1)
C=$(approve "$ID" "{\"diff_sha256\":\"$OTHER\"}")
[ "$C" = 422 ] && grep -q 'not the change approving makes' "$S/body" && ok "refused ($C), with why" || ko "approved with another SHA-256: $C $(head -c 200 "$S/body")"
[ "$(fetch "$ID")" = expired ] && ok "the proposal expires" || ko "the proposal is $(fetch "$ID")"
expired_audited "$ID" "diff_sha256_approved" && ok "its expiry is audited, with both SHA-256" || ko "no audit record of the expiry: $(audit | grep "\"$ID\"" | head -c 300)"
cmp -s "$R/flows/route.vjs" "$S/route.before" && ok "nothing is written" || ko "flows/route.vjs changed"

echo "── the SHA-256 of the change shown writes what was shown"
OUT=$(mcp vejas_propose "$(version flows/route.vjs "$S/route.vjs")")
ID=$(id_of "$OUT")
fetch "$ID" > /dev/null
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
[ "$C" = 200 ] && ok "approved ($C)" || ko "approving with the right SHA-256 answered $C: $(head -c 200 "$S/body")"
cmp -s "$R/flows/route.vjs" "$S/route.vjs" && ok "the file holds the candidate, byte for byte" || ko "flows/route.vjs is not the candidate"
audit | grep '"proposal-approved"' | grep "\"$ID\"" | grep -q '"diff_sha256"' \
  && ok "the approval's audit record names the SHA-256" || ko "the approval's audit record: $(audit | grep "\"$ID\"" | head -c 300)"

echo "── a value the panel masks stays masked, and its line says a secret value changes"
OUT=$(mcp vejas_propose '{"kind":"set_literal","payload":{"file":"services/label.vjs","name":"API_TOKEN","key":"-","value":"tok-after-2"}}')
ID=$(id_of "$OUT")
fetch "$ID" > /dev/null
MASKED=$(python3 -c 'import json, sys
c = json.load(open(sys.argv[1]))["change"]
text = json.dumps(c["lines"])
flagged = [l for l in c["lines"] if l[0] in "+-" and None in l[1] and len(l) > 2 and l[2] is True]
print("yes" if "tok-" not in text and len(flagged) == 2 and c["secret"] is True else text[:300])' "$S/p.json")
[ "$MASKED" = yes ] && ok "the old and the new value are masked, and both lines say a secret value changes" || ko "the change shown: $MASKED"
PANEL=$(node "$S/run.js" "$S/review.js" "$S/p.json" 2>&1 | python3 -c 'import json, sys; print(json.load(sys.stdin)["sha"])' 2>&1)
GIVEN=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["change"]["sha256"])' "$S/p.json")
[ "$PANEL" = "$GIVEN" ] && ok "the panel's script computes the SHA-256 the runtime shows, a mask read as hidden" \
  || ko "the panel computes '$PANEL' for the masked change, the runtime shows $GIVEN"
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
[ "$C" = 200 ] && grep -q 'API_TOKEN = "tok-after-2"' "$R/services/label.vjs" && ok "approving it sets the value ($C)" \
  || ko "approving the masked change answered $C: $(head -c 200 "$S/body")"

echo "── a literal's new value shows whole, a credential in it masked, though it stays"
OUT=$(mcp vejas_propose '{"kind":"set_literal","payload":{"file":"services/conn.vjs","name":"CONN","key":"-","value":{"user":"u-2","password":"pw-stays-3"}}}')
ID=$(id_of "$OUT")
fetch "$ID" > /dev/null
STAYS=$(python3 -c 'import json, sys
c = json.load(open(sys.argv[1]))["change"]
text = json.dumps(c["lines"])
print("yes" if "pw-stays" not in text and "u-2" in text and c["secret"] is False else text[:300])' "$S/p.json")
[ "$STAYS" = yes ] && ok "the change shows the user, masks the password, and says no secret value changes" || ko "the change shown: $STAYS"
VALUE=$(node "$S/run.js" "$S/review.js" "$S/p.json" 2>&1 | python3 -c 'import json, sys; print(json.load(sys.stdin)["value"])' 2>&1)
case "$VALUE" in
  *pw-stays*) ko "the panel shows the new value with its password: $VALUE" ;;
  *u-2*hidden*|*hidden*u-2*) ok "the panel shows the new value whole, its password as hidden" ;;
  *) ko "the panel shows the new value as $VALUE" ;;
esac

echo "── a file moved after the proposal: approving is refused, the proposal expires, audited"
OUT=$(mcp vejas_propose '{"kind":"set_literal","payload":{"file":"flows/route.vjs","name":"LEVEL","key":"-","value":3}}')
ID=$(id_of "$OUT")
fetch "$ID" > /dev/null
SHA=$(sha_of "$S/p.json")
sed -i 's/^LEVEL = 2$/LEVEL = 5/' "$R/flows/route.vjs"   # a deploy
cp "$R/flows/route.vjs" "$S/route.moved"
C=$(approve "$ID" "{\"diff_sha256\":\"$SHA\"}")
[ "$C" = 422 ] && grep -q 'baseline changed' "$S/body" && ok "refused ($C), with why" || ko "approved on a moved file: $C $(head -c 200 "$S/body")"
expired_audited "$ID" "baseline_now" && ok "the proposal expires, audited" || ko "no audit record of the expiry: $(audit | grep "\"$ID\"" | head -c 300)"
cmp -s "$R/flows/route.vjs" "$S/route.moved" && ok "nothing is written" || ko "flows/route.vjs changed"

echo "── a proposal kept from before proposals carried their change expires, audited"
printf '{"id":"p-unshown","kind":"set_literal","payload":{"file":"flows/route.vjs","name":"LEVEL","key":"-","value":7},"author":"mcp","created_at":%s,"baseline":"%s","evidence":{},"status":"pending"}' \
  "$(date +%s)" "$(python3 -c 'import sys
h = 0xcbf29ce484222325
for b in open(sys.argv[1], "rb").read():
    h = ((h ^ b) * 0x100000001b3) & 0xffffffffffffffff
print(format(h, "016x"))' "$R/flows/route.vjs")" | nats -s "$NATS" kv put VEJAS_PROPOSALS p-unshown > /dev/null 2>&1
[ "$(fetch p-unshown)" = expired ] && ok "listing the queue expires it" || ko "p-unshown is $(fetch p-unshown)"
expired_audited p-unshown "no one was shown" && ok "its expiry is audited, with why" || ko "no audit record: $(audit | grep '"p-unshown"' | head -c 300)"

echo "── refused when submitted: a change too big to read, a version that does not parse"
python3 -c 'import sys
open(sys.argv[1], "w").write(open(sys.argv[2]).read() + "".join(f"N{i} = {i}\n" for i in range(600)))' "$S/big.vjs" "$R/flows/route.vjs"
OUT=$(mcp vejas_propose "$(version flows/route.vjs "$S/big.vjs")")
case "$OUT" in
  "ERR "*"too big to read"*"500 lines and 64 KiB"*) ok "600 lines added: refused, with the bound" ;;
  *) ko "a change of 600 lines answered: ${OUT:0:200}" ;;
esac
printf '# flow: route\nsource "vx.asc.in"\nLEVEL = (\n' > "$S/broken.vjs"
OUT=$(mcp vejas_propose "$(version flows/route.vjs "$S/broken.vjs")")
case "$OUT" in
  "ERR "*"does not parse"*) ok "a candidate that does not parse: refused, with why" ;;
  *) ko "a candidate that does not parse answered: ${OUT:0:200}" ;;
esac

echo "── in a cluster: the change against the version the flow runs, and approving writes the version shown"
kill $RT 2>/dev/null; wait $RT 2>/dev/null
PORT=$(free_port); H="http://127.0.0.1:$PORT"
CLUSTER=1 start
# the source of flows/route.vjs's version, VEJAS_VERSIONS's record of flow:route
overlay(){
  local k v
  for k in $(nats -s "$NATS" kv ls VEJAS_VERSIONS 2>/dev/null); do
    v=$(nats -s "$NATS" kv get VEJAS_VERSIONS "$k" --raw 2>/dev/null) || continue
    python3 -c 'import json, sys
r = json.loads(sys.argv[1])
if r.get("flow") == "flow:route":
    print(r.get("source", ""), end="")' "$v" 2>/dev/null
  done
}
propose_level(){ # the level; the proposal into $S/p.json, its id printed
  local out id
  out=$(mcp vejas_propose "{\"kind\":\"set_literal\",\"payload\":{\"file\":\"flows/route.vjs\",\"name\":\"LEVEL\",\"key\":\"-\",\"value\":$1}}")
  id=$(id_of "$out")
  fetch "$id" > /dev/null
  printf '%s' "$id"
}
ID=$(propose_level 8)
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
python3 -c 'import sys; print(open(sys.argv[1]).read().replace("LEVEL = 5", "LEVEL = 8"), end="")' "$R/flows/route.vjs" > "$S/want8"
if [ "$C" = 200 ] && [ "$(overlay)" = "$(cat "$S/want8")" ] && cmp -s "$R/flows/route.vjs" "$S/route.moved"; then
  ok "approving writes the version shown, and leaves the file"
else
  ko "approving in a cluster answered $C: $(head -c 200 "$S/body"); the version holds $(overlay | grep '^LEVEL')"
fi
ID=$(propose_level 9)
FROM=$(python3 -c 'import json, sys
lines = json.load(open(sys.argv[1]))["change"]["lines"]
print(",".join("".join(x or "" for x in l[1]) for l in lines if l[0] == "-"))' "$S/p.json")
[ "$FROM" = "LEVEL = 8" ] && ok "the next change reads against the version the flow runs" || ko "the next change removes '$FROM'"
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
[ "$C" = 200 ] && overlay | grep -qx 'LEVEL = 9' && ok "approving it writes that version ($C)" \
  || ko "the second approval answered $C: $(head -c 200 "$S/body"); the version holds $(overlay | grep '^LEVEL')"

[ $fail -eq 0 ] && echo "AN APPROVAL WRITES THE CHANGE SHOWN" || echo "APPROVAL SCREEN REGRESSION — do not ship"
exit $fail
