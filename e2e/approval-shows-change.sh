#!/bin/bash
# A person approves the change they read, all of it (ADR-0024, amended
# 2026-12-03). When a proposal is submitted the runtime computes what
# approving writes, against the source the file runs, and keeps its line diff
# with the proposal. The panel shows that diff whole and raw, the characters
# that hide or reorder a line as escapes, a credential masked at its own
# value. An approval carries the SHA-256 of the change shown, which the
# runtime checks against the change approving makes:
#   - the view the panel reads carries the whole change and its SHA-256, and
#     the panel's own script computes the same SHA-256 (node);
#   - the panel's card shows every line, its Approve carries the SHA-256 of
#     the text it renders and not the one stored, and it offers no Approve
#     when the two differ; on a changed line it marks a character outside
#     ASCII and a word in two scripts, and shows a combining mark and the
#     object replacement character as escapes; a click on a decision acts
#     once, a second after the last (node);
#   - the review page's own code (node): a poll that brings a proposal and a
#     dead letter leaves the page as it was, behind "2 new: show"; Approve or
#     a dead letter's Replay within a second of the page being drawn does
#     nothing; "show" keeps the cards where they stood, the changes before
#     the dead letters, and adds the new ones after them all, then the
#     changes decided recently; a card shows its id;
#   - the card of an action (ADR-0045, node): what approving does marked where
#     a letter looks like another, the folds and `Show all of it`, the
#     confirmation, the time left by the runtime's clock, the sentence of each
#     outcome, what failed unseen, and a locked queue;
#   - an approval without the SHA-256 is refused and the proposal stays
#     pending; one with another SHA-256 is refused, and the proposal expires,
#     audited, with nothing written;
#   - a proposal that changes a value the panel masks is refused when
#     submitted; a flag and a number show; a credential beside what changes
#     stays masked and stays as it is;
#   - a payload rewritten in the store after the change was shown is refused
#     at approval, a masked value swapped there too, and the proposal expires;
#   - two approvals of one file at once: one writes, the other is refused, and
#     the file is whole; one proposal approved twice at once is approved once;
#     a proposal that spells the file another way (flows//x.vjs, flows/./x.vjs)
#     is kept under the file's name and takes its lock; one kept under another
#     name expires when listed; a flow file that is a link stays a link, and
#     approving writes the file it leads to; a link out of the root is refused;
#   - while a file that changed on the disk waits for a reload, its own or
#     another's, an approval is refused (409), /topology names the unit and the
#     flow runs what it ran; after a reload the same proposal is approved;
#   - a file moved after the proposal was made: approving it is refused, and
#     the proposal expires, audited;
#   - a proposal kept from before proposals carried their change expires,
#     audited;
#   - the right SHA-256 writes what was shown; outside a cluster, for a flow
#     that runs a version, the change against that version, and approving
#     writes a version; in a cluster, the version shown, against the version
#     the flow runs;
#   - a change too big to read and a version that does not parse are refused
#     when submitted;
#   - outside governed mode: each door that writes a file or a secret leaves
#     its record in the audit, /file/set writes over what was read, refuses
#     what would not load, and a rollback says which write came since.
#   e2e/approval-shows-change.sh      (needs nats-server, the nats CLI and node)
#   BIN=path/to/vejas-runtime e2e/approval-shows-change.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

# the newer of release and debug, as e2e/lease-handoff.sh picks it
REL="core/target/release/vejas-runtime"; DBG="core/target/debug/vejas-runtime"
if [ -z "${BIN:-}" ]; then
  if [ -x "$REL" ] && { [ ! -x "$DBG" ] || [ "$REL" -nt "$DBG" ]; }; then BIN="$REL"; else BIN="$DBG"; fi
fi
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
command -v node > /dev/null || { echo "node is needed: the panel's own script is run" >&2; exit 1; }
S=$(mktemp -d); R=$(mktemp -d)
RT=""; NP=""
PP=""
trap 'kill $RT $NP $PP 2>/dev/null; wait $RT $NP $PP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }
free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

AGENT="agent-tok-$$"; HUMAN="human-tok-$$"; OPER="operator-tok-$$"
mkdir -p "$R/flows" "$R/services"
cat > "$R/flows/route.vjs" <<'VJS'
# flow: route
source "vx.asc.in"
LEVEL = 1
LABEL = "plain"
emit "vx.asc.out", {level: LEVEL, label: LABEL}
VJS
cat > "$R/flows/hook.vjs" <<'VJS'
# flow: hook
source "vx.hook.in"
WEBHOOK_URL = "https://hooks.example.com/services/T000/B000/abc"
REQUIRE_AUTH = true
PASSWORD_MIN_LENGTH = 12
ENDPOINTS = [{url: "https://ok.example.com/in", token: "tok-stays-1"}]
ROUTES = {main: {subject: "vx.hook.out", token: "tok-stays-2"}, audit: "vx.audit"}
emit "vx.hook.out", {auth: REQUIRE_AUTH, min: PASSWORD_MIN_LENGTH}
VJS
cat > "$R/flows/race.vjs" <<'VJS'
# flow: race
source "vx.race.in"
LEVEL = 1
LABEL = "plain"
emit "vx.race.out", {level: LEVEL, label: LABEL}
VJS
cat > "$R/flows/over.vjs" <<'VJS'
# flow: over
source "vx.over.in"
LEVEL = 1
emit "vx.over.out", {level: LEVEL}
VJS
mkdir -p "$R/lib"
cat > "$R/lib/real.vjs" <<'VJS'
# flow: linked
source "vx.linked.in"
LEVEL = 1
emit "vx.linked.out", {level: LEVEL}
VJS
ln -s ../lib/real.vjs "$R/flows/linked.vjs"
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

# governed mode: the agent holds its own credential, the person the approval
# token, and VEJAS_TOKEN is the operator's;
# a single instance, or a cluster's with CLUSTER=1
start(){
  local cluster=(-u VEJAS_CLUSTER)
  [ "${CLUSTER:-}" = 1 ] && cluster=(VEJAS_CLUSTER=1 VEJAS_INSTANCE=a)
  env "${cluster[@]}" NATS_URL="$NATS" VEJAS_ROOT="$R" VEJAS_REQUIRE_APPROVAL="${GOVERNED:-1}" VEJAS_TOKEN="$OPER" \
    VEJAS_SECRETS_FILE="$S/secrets.json" \
    VEJAS_APPROVAL_TOKEN="$HUMAN" VEJAS_AGENT_TOKEN="$AGENT" VEJAS_AGENT_RATE=10000 \
    VEJAS_HTTP_ADDR="127.0.0.1:$PORT" "$BIN" >> "$S/rt.log" 2>&1 & RT=$!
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
# vejas_propose's arguments for a literal: the file, the name, the key, the value as JSON
literal(){
  python3 -c 'import json, sys
print(json.dumps({"kind": "set_literal", "payload": {"file": sys.argv[1], "name": sys.argv[2], "key": sys.argv[3], "value": json.loads(sys.argv[4])}}))' "$1" "$2" "$3" "$4"
}
# the id of the proposal vejas_propose answered
id_of(){ printf '%s' "${1#OK }" | python3 -c 'import json, sys; print(json.load(sys.stdin)["id"])' 2>/dev/null; }
# a proposal as GET /proposals shows it, into $S/p.json; its status printed.
# In governed mode the queue is read with the approval token (ADR-0045).
fetch(){
  curl -s -H "X-Approval-Token: $HUMAN" "$H/proposals" | python3 -c 'import json, sys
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
# the lines of the change a proposal shows, one per line, a masked part as <hidden>
shown_lines(){
  python3 -c 'import json, sys
for l in json.load(open(sys.argv[1])).get("change", {}).get("lines", []):
    print(l[0] + "".join("<hidden>" if x is None else x for x in l[1]))' "$1"
}
# rewrite a stored proposal's payload in the store, as one who writes to the
# bus could: the id, then python statements on `payload`
rewrite(){
  local rec
  rec=$(nats -s "$NATS" kv get VEJAS_PROPOSALS "$1" --raw 2>/dev/null) || return 1
  python3 -c 'import json, sys
rec = json.loads(sys.argv[1])
payload = rec["payload"]
exec(sys.argv[2])
print(json.dumps(rec))' "$rec" "$2" | nats -s "$NATS" kv put VEJAS_PROPOSALS "$1" > /dev/null 2>&1
}
# the source of a flow's version, VEJAS_VERSIONS's record of the flow named
overlay(){
  local k v
  for k in $(nats -s "$NATS" kv ls VEJAS_VERSIONS 2>/dev/null); do
    v=$(nats -s "$NATS" kv get VEJAS_VERSIONS "$k" --raw 2>/dev/null) || continue
    python3 -c 'import json, sys
r = json.loads(sys.argv[1])
if r.get("flow") == sys.argv[2]:
    print(r.get("source", ""), end="")' "$v" "$1" 2>/dev/null
  done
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
    audit | grep '"proposal-expired"' | grep "\"$1\"" | matches "$2" && return 0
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

echo "── the panel's own script: the card, its SHA-256, the escapes, a click on a decision"
curl -s "$H/" > "$S/panel.html"
# a change that holds masked parts: the lines around it hold the credentials of flows/hook.vjs
OUT=$(mcp vejas_propose "$(literal flows/hook.vjs PASSWORD_MIN_LENGTH - 14)")
fetch "$(id_of "$OUT")" > /dev/null && cp "$S/p.json" "$S/masked.json"
fetch "$ID" > /dev/null
python3 - "$S/panel.html" "$S/review.js" "$S/page.js" <<'PY'
import sys
lines = open(sys.argv[1], encoding="utf-8").read().splitlines()
at = lambda prefix, after=0: next(i for i, l in enumerate(lines) if i >= after and l.startswith(prefix))
start, end = at("// Reviewed text:"), at("// (end of reviewed text")
# the masks the reviewed text uses: the pattern as served, then keyAsRead to masked
masks = [lines[at("const SECRET_KEY_PATTERN = ")]] + lines[at("const keyAsRead = "):at("const masked = ") + 1]
# the one-line helpers a card uses
helpers = [lines[at(f"const {name} = ")] for name in ("esc", "icon", "plural", "pretty")]
open(sys.argv[2], "w", encoding="utf-8").write("\n".join(helpers + masks + lines[start:end]))
# the review page's own code, with stand-ins for the page around it: elements
# by selector, no element found by a query, requests recorded
page_start, page_end = at("// Review page:"), at("// (end of the review page")
stand_ins = '''const S = {dlq: [], proposals: []};
const PUBLIC = false;
const ELS = {};
const $ = s => ELS[s] || null;
const $$ = () => [];
const baseName = f => String(f).split('/').pop();
const unitLink = u => esc(u || '');
const enc = encodeURIComponent;
const SENT = [];
const BODIES = [], ASKED = [], TOASTS = [], ANSWER = {};
const send = async (url, body) => { SENT.push(url); BODIES.push(body); return {ok: true, status: 200, json: async () => ANSWER, text: async () => ''}; };
const toast = said => TOASTS.push(said);
const fail = () => {};
const holdPlace = () => () => {};
const loadCore = async () => {};
const pollReview = async () => {};
const confirm = q => { ASKED.push(q); return true; };'''
open(sys.argv[3], "w", encoding="utf-8").write("\n".join(helpers + masks + lines[start:end] + [stand_ins] + lines[page_start:page_end]))
PY
cat > "$S/run.js" <<'JS'
const fs = require('fs');
const [code, proposal] = [fs.readFileSync(process.argv[2], 'utf8'), JSON.parse(fs.readFileSync(process.argv[3], 'utf8'))];
const masked = JSON.parse(fs.readFileSync(process.argv[4], 'utf8'));
const panel = new Function(code + '\nreturn {sha256Hex, reviewText, rawHtml, changeHtml, proposalCard, clickActs, reviewDelta};')();
const ch = n => String.fromCodePoint(n);
const rlo = ch(0x202E), cyrA = ch(0x0430), acute = ch(0x0301), stroke = ch(0x0336), fffc = ch(0xFFFC);
// the card as the page draws it, and once more with a stored SHA-256 that is not its text's
const card = panel.proposalCard(proposal);
const forged = panel.proposalCard({...proposal, change: {...proposal.change, sha256: '0'.repeat(64)}});
const approveSha = html => { const m = html.match(/data-act="approve-ask"[^>]*data-sha="([0-9a-f]*)"/); return m ? m[1] : null; };
const approveOff = html => /data-act="approve-ask"[^>]* disabled>/.test(html);
const rowOf = line => panel.changeHtml([line]).slice('<div class="rv">'.length, -'</div>'.length);
// changed lines holding a Cyrillic a in a Latin word, a combining acute and the
// object replacement character, and a context line holding a Cyrillic a
const changed = panel.changeHtml([
  ['+', [`emit "vx.${cyrA}sc.out"`]],
  ['+', [`CITY = "Orle${acute}ans"`]],
  ['+', [`MARK = "a${fffc}b"`]],
  ['+', [`DASH = "a${stroke}b"`]],
  [' ', [`SEEN = "${cyrA}"`]],
]);
// an action's text names its tool, and its card shows no evidence
const action = {id: 'p-1', kind: 'action', tool: 'close_ticket', status: 'pending', payload: {file: 'flows/a.vjs'},
  change: {lines: [['@', ['calls crm, with']], [' ', ['é']]]}};
action.change.sha256 = require('crypto').createHash('sha256').update('action close_ticket\n@calls crm, with\n é').digest('hex');
const actionCard = panel.proposalCard(action);
const now = Date.now();
const drawn = {proposals: new Map([['a', 'pending'], ['b', 'pending']]), dlq: new Set([1]), upTo: 1};
const delta = panel.reviewDelta(drawn, {proposals: [{id: 'c', status: 'pending'}, {id: 'b', status: 'pending'}, {id: 'a', status: 'approved'}], dlq: [{seq: 2}]});
process.stdout.write(JSON.stringify({
  sha: panel.sha256Hex(panel.reviewText(proposal)),
  abc: panel.sha256Hex('abc'),
  shown: panel.rawHtml('pl' + rlo + 'ain'),
  card_rows: (card.match(/class="rv-l /g) || []).length,
  lines: proposal.change.lines.length,
  card_has_each_row: proposal.change.lines.every(l => card.includes(rowOf(l))),
  card_holds_rlo: card.includes(rlo),
  card_shows_escape: card.includes('\\u{202E}'),
  card_holds_long: card.includes('n'.repeat(5000)),
  card_sha: approveSha(card),
  masked_parts: masked.change.lines.filter(l => l[1].includes(null)).length,
  masked_given: masked.change.sha256,
  masked_sha: panel.sha256Hex(panel.reviewText(masked)),
  masked_card_sha: approveSha(panel.proposalCard(masked)),
  masked_card_off: approveOff(panel.proposalCard(masked)),
  card_off: approveOff(card),
  card_evidence_after: card.indexOf('class="rv"') >= 0 && card.indexOf('class="rv"') < Math.max(card.indexOf('class="ev-by"'), card.indexOf('class="noev"')),
  forged_sha: approveSha(forged),
  forged_off: approveOff(forged),
  forged_says: forged.includes('does not match'),
  forged_rows: (forged.match(/class="rv-l /g) || []).length,
  cyr_marked: changed.includes(`<span class="rv-na" title="U+0430">${cyrA}</span>`),
  cyr_word_flagged: changed.includes('<span class="rv-mix" title="One word in Cyrillic and Latin">'),
  acute_escaped: changed.includes('\\u{0301}') && !changed.includes(acute) && changed.includes('\\u{0336}') && !changed.includes(stroke),
  fffc_escaped: changed.includes('\\u{FFFC}') && !changed.includes(fffc),
  context_raw: changed.includes(`SEEN = &quot;${cyrA}&quot;`),
  click_double: panel.clickActs(2, now, [0]),
  click_soon: panel.clickActs(1, now, [0, now - 400]),
  click_later: panel.clickActs(1, now, [now - 1500, now - 1200]),
  click_key: panel.clickActs(0, now, [0, 0]),
  delta,
  action_read: approveSha(actionCard) === action.change.sha256 && !approveOff(actionCard)
    && actionCard.includes('class="act-tool">close_ticket</code>') && !actionCard.includes('blind change'),
}));
JS
if node "$S/run.js" "$S/review.js" "$S/p.json" "$S/masked.json" > "$S/node.json" 2> "$S/node.err"; then
  python3 - "$S/node.json" "$SHA" <<'PY' > "$S/node.out"
import json, sys
r = json.load(open(sys.argv[1]))
want = sys.argv[2]
d = r["delta"]
checks = [
    (r["abc"] == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
     "its SHA-256 of abc is the standard's", f"its SHA-256 of abc is {r['abc']}"),
    (r["sha"] == want, "it computes the SHA-256 the runtime shows", f"it computes {r['sha']}, the runtime shows {want}"),
    (chr(0x202E) not in r["shown"] and "\\u{202E}" in r["shown"] and "rv-esc" in r["shown"],
     "it shows a bidirectional override as an escape", f"it shows the override as {r['shown']!r}"),
    (r["card_rows"] == r["lines"] and r["card_has_each_row"], f"the card shows every line of the change, {r['lines']} rows",
     f"the card shows {r['card_rows']} rows of {r['lines']}, each one: {r['card_has_each_row']}"),
    (not r["card_holds_rlo"] and r["card_shows_escape"], "the card holds the escape, never the override",
     "the card holds the override raw, or no escape"),
    (r["card_holds_long"], "the card holds the long line whole", "the long line is not whole"),
    (r["card_sha"] == want and not r["card_off"], "the card's Approve carries the SHA-256 of the text it renders",
     f"the card's Approve carries {r['card_sha']} (off: {r['card_off']}), the text's is {want}"),
    (r["card_evidence_after"], "the evidence comes after the change", "the evidence is not after the change"),
    (r["masked_parts"] > 0 and r["masked_sha"] == r["masked_given"] == r["masked_card_sha"] and not r["masked_card_off"],
     f"with {r['masked_parts']} lines that hold a masked value: the same SHA-256 as the runtime, on the card's Approve",
     f"with masked values: the panel computes {r['masked_sha']}, its card carries {r['masked_card_sha']} (off: {r['masked_card_off']}), the runtime shows {r['masked_given']}, {r['masked_parts']} lines masked"),
    (r["forged_off"] and r["forged_says"] and r["forged_sha"] == want and r["forged_rows"] == 0,
     "a stored SHA-256 that is not the text's: no Approve, no change shown, and why",
     f"with a stored SHA-256 that is not the text's: Approve off {r['forged_off']}, says why {r['forged_says']}, carries {r['forged_sha']}, {r['forged_rows']} rows"),
    (r["cyr_marked"], "a changed line marks a character outside ASCII, its code point on hover", "the Cyrillic a is not marked"),
    (r["cyr_word_flagged"], "a word in two scripts is flagged", "the word in two scripts is not flagged"),
    (r["acute_escaped"], "a combining mark shows as an escape: an acute, a long stroke", "a combining acute or long stroke shows raw"),
    (r["fffc_escaped"], "the object replacement character shows as an escape", "U+FFFC shows raw"),
    (r["context_raw"], "a context line shows its text as it is", "the context line is not as it is"),
    (not r["click_double"] and not r["click_soon"] and r["click_later"] and r["click_key"],
     "a click on a decision acts once, a second after the last, never as a double click's second",
     f"double {r['click_double']}, within a second {r['click_soon']}, after {r['click_later']}, a key {r['click_key']}"),
    (d["fresh"] == 2 and d["gone"] == [["a", "approved"]] and d["goneDl"] == [1],
     "what changed since the page was drawn: two new, one decided, one dead letter handled", f"the delta is {d}"),
    (r["action_read"], "an action's card names its tool, and its Approve the SHA-256 of that text", "an action's card does not"),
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

cat > "$S/page_run.js" <<'JS'
const fs = require('fs');
const code = fs.readFileSync(process.argv[2], 'utf8');
const A = JSON.parse(fs.readFileSync(process.argv[3], 'utf8'));
const page = new Function(code + `
return {reviewRefresh, askApprove, dlqAsk, S, ELS, SENT, BODIES, ASKED, TOASTS, ANSWER,
  state: () => ({REVIEW, CONFIRM}), setRead: v => { REVIEW_READ = v; }, setToken: v => { approvalToken = v; }};`)();
const el = () => ({innerHTML: '', hidden: true, disabled: true, addEventListener() {}, focus() {}});
for (const sel of ['#review-body', '#review-new', '#confirm', '#approval-token', '[data-act="approve-confirm"]']) page.ELS[sel] = el();
let now = 1e12;
Date.now = () => now;
const B = {...A, id: A.id + '-b'};
const C = {...A, id: A.id + '-c', status: 'approved', decided_by: 'human'};
const dl = seq => ({seq, unit: 'flow:route', original_subject: 'vx.asc.in', last_error: 'no route', payload: {}});
const approveOf = p => ({dataset: {id: p.id, sha: 'f'.repeat(64), file: p.payload.file, kind: p.kind, added: '1', removed: '1'}});
const replay = {dataset: {path: '/dlq/replay', seq: '7'}};
page.setRead(true);
page.setToken('tok');
page.S.proposals = [A, C]; page.S.dlq = [dl(7)];
page.reviewRefresh(true);                     // the page opens
const drawn = page.ELS['#review-body'].innerHTML;
now += 400;                                   // 0.4 s after the draw
page.askApprove(approveOf(A), {detail: 1});
const early = page.state().CONFIRM === null && page.ELS['#confirm'].hidden;
page.dlqAsk(replay, {detail: 1});
const dlEarly = page.SENT.length;
page.S.proposals = [B, A, C]; page.S.dlq = [dl(8), dl(7)];   // a proposal and a dead letter arrive
now += 5000;
page.reviewRefresh(false);                    // a poll
const polled = page.ELS['#review-body'].innerHTML;
const banner = page.ELS['#review-new'].innerHTML;
page.askApprove(approveOf(A), {detail: 1});   // 5.4 s after the draw
const later = page.state().CONFIRM;
const confirmText = page.ELS['#confirm'].innerHTML, confirmOpen = !page.ELS['#confirm'].hidden;
page.reviewRefresh(true);                     // the person asks to see what is new
const shown = page.ELS['#review-body'].innerHTML;
now += 300;                                   // 0.3 s after that draw
page.dlqAsk(replay, {detail: 1});
const dlAfterShow = page.SENT.length;
now += 1500;
page.dlqAsk(replay, {detail: 1});
const dlLater = page.SENT.length;
// a queue that holds more than its list: 1,000 letters, the newest 200 listed
const after = () => new Promise(done => setImmediate(done));
const all = path => ({dataset: {path}});
const listed = () => Array.from({length: 200}, (_, i) => dl(1000 - i));
(async () => {
Object.assign(page.S, {proposals: [], dlq: listed(), letters: 1000});
page.state().REVIEW.read = false;              // drawn as when the page opens
page.reviewRefresh(true);
const big = page.ELS['#review-body'].innerHTML;
Object.assign(page.S, {dlq: [dl(1001), ...listed().slice(0, 199)], letters: 1001});   // one more arrives
now += 5000;
page.reviewRefresh(false);
const arrived = page.ELS['#review-new'].innerHTML, oldestKept = page.state().REVIEW.dlq.has(801);
page.ANSWER.purged = 1000;
page.dlqAsk(all('/dlq/purge'), {detail: 1});
await after();
const purge = {asked: page.ASKED.at(-1), body: page.BODIES.at(-1), said: page.TOASTS.at(-1)};
Object.assign(page.S, {dlq: listed(), letters: 1000});
page.reviewRefresh(true);
Object.assign(page.ANSWER, {replayed: 990, errors: ['seq 1: stays']});
now += 5000;
page.dlqAsk(all('/dlq/replay'), {detail: 1});
await after();
const replayAll = {asked: page.ASKED.at(-1), body: page.BODIES.at(-1), said: page.TOASTS.at(-1)};
const at = key => shown.indexOf(`data-key="${key}"`);
process.stdout.write(JSON.stringify({
  big_count: big.includes('<span class="count" id="dl-count">1,000</span>'), big_line: big.includes('The newest 200 of 1,000 are below.'),
  big_buttons: big.includes('Replay all 1,000</button>') && big.includes('Discard all 1,000</button>'), arrived, oldestKept, purge, replayAll,
  card_id: drawn.includes(`data-key="p-${A.id}"`) && drawn.includes(`<code>${A.id}</code>`),
  early, dl_early: dlEarly,
  poll_same: polled === drawn, banner,
  a_id: A.id, later_id: later ? later.id : null, confirm_names: confirmText.includes(A.id), confirm_open: confirmOpen,
  order: [at(`p-${A.id}`), at('dl-7'), at(`p-${B.id}`), at('dl-8'), at('decided')],
  dl_after_show: dlAfterShow, dl_later: dlLater,
}));
})();
JS
if node "$S/page_run.js" "$S/page.js" "$S/p.json" > "$S/page.json" 2> "$S/page.err"; then
  python3 - "$S/page.json" <<'PY' > "$S/page.out"
import json, sys
r = json.load(open(sys.argv[1]))
a, d7, b, d8, decided = r["order"]
checks = [
    (r["card_id"], "a card shows its proposal's id", "the card does not show its id"),
    (r["poll_same"] and "2 new: show" in r["banner"],
     "a poll that brings a proposal and a dead letter leaves the page as it was, 2 new behind the banner",
     f"a poll redrew the page ({not r['poll_same']}), the banner reads {r['banner']!r}"),
    (r["early"] and r["dl_early"] == 0, "Approve or Replay within a second of the page being drawn does nothing",
     f"within a second of the draw: no confirmation {r['early']}, replays sent {r['dl_early']}"),
    (r["later_id"] == r["a_id"] and r["confirm_names"] and r["confirm_open"],
     "a second later, Approve opens the confirmation that names the proposal",
     f"a second later the confirmation is {r['later_id']}, names it {r['confirm_names']}, open {r['confirm_open']}"),
    (0 <= a < d7 < b < d8 < decided,
     "after show the cards stand where they stood, the change before the dead letter, and what is new comes after them all: the new change, the new dead letter, then the changes decided recently",
     f"after show, where the cards are: {r['order']}"),
    (r["dl_after_show"] == 0 and r["dl_later"] == 1, "a dead letter's Replay within a second of show does nothing, and acts after it",
     f"replays sent: {r['dl_after_show']} within a second of show, {r['dl_later']} after"),
    (r["big_count"] and r["big_line"] and r["big_buttons"],
     "of 1,000 letters, 200 listed: the count, the line above them and both buttons say 1,000",
     f"count {r['big_count']}, line {r['big_line']}, buttons {r['big_buttons']}"),
    ("1 new: show" in r["arrived"] and r["oldestKept"], "a letter that arrives is new, and the oldest one listed is not called handled", f"the banner reads {r['arrived']!r}, the oldest is still there: {r['oldestKept']}"),
    (r["purge"] == {"asked": "Discard 1,000 dead letters for good? 800 of them are not on this page.",
                    "body": {"all": True, "up_to": 1000}, "said": "1,000 discarded."},
     "Discard all asks with both numbers, stops at the newest letter drawn, and says how many went", f"{r['purge']}"),
    (r["replayAll"] == {"asked": "Replay 1,000 dead letters? 800 of them are not on this page.",
                        "body": {"all": True, "up_to": 1000}, "said": "990 replayed. seq 1: stays"},
     "Replay all asks when some are not on the page, and says how many went", f"{r['replayAll']}"),
]
for good, yes, no in checks:
    print(("ok " + yes) if good else ("ko " + no))
PY
  while read -r verdict what; do
    if [ "$verdict" = ok ]; then ok "the review page: $what"; else ko "the review page: $what"; fi
  done < "$S/page.out"
else
  ko "node could not run the review page's code: $(head -c 300 "$S/page.err")"
fi

echo "── the panel's own script: the page of an action (ADR-0045)"
python3 - "$S/panel.html" "$S/page.js" "$S/act.js" <<'PY'
import sys
lines = open(sys.argv[1], encoding="utf-8").read().splitlines()
# the review page's code, with the side bar's count and the words of an approval
def function(head):
    start = next(i for i, l in enumerate(lines) if l.startswith(head))
    return lines[start:next(i for i in range(start, len(lines)) if lines[i] == "}") + 1]
page = open(sys.argv[2], encoding="utf-8").read()
open(sys.argv[3], "w", encoding="utf-8").write("\n".join([page] + function("function renderReviewCount(") + function("async function approvedSays(")))
PY
cat > "$S/act_run.js" <<'JS'
const fs = require('fs');
const crypto = require('crypto');
const page = new Function(fs.readFileSync(process.argv[2], 'utf8').replace('const $$ = () => [];', () => 'const $$ = s => ELS[s] || [];') + `
return {reviewRefresh, renderReviewCount, approvedSays, proposalCard, confirmAction, reviewText, sha256Hex, cardParts,
  timeLeft, actionState, outcomeSays, nextEntry, decidedRow, actionAnswer, paintActions, ACT_FULL, S, ELS,
  setRead: v => { REVIEW_READ = v; }, setLocked: v => { QUEUE_LOCKED = v; }, reopen: () => { REVIEW = null; }};`)();
const check = (good, what, got) => console.log(good ? 'ok ' + what : `ko ${what}: ${JSON.stringify(got)}`.replace(/\n/g, ' '));
const cyrA = String.fromCodePoint(0x0430), mark = `<span class="rv-na" title="U+0430">${cyrA}</span>`;
// a word in two scripts, its Latin letters before and after the Cyrillic one
const mixed = (before, after) => `<span class="rv-mix" title="One word in Latin and Cyrillic">${before}${mark}${after}</span>`;
let now = 1.8e12;
Date.now = () => now;
const at = now / 1000;
const entry = (lines, more) => {
  const p = {id: 'p-1', kind: 'action', tool: 'close_ticket', status: 'pending', author: 'agent', created_at: at - 120,
    expires_at: at + 600, change: {lines}, ...more};
  p.change.sha256 = crypto.createHash('sha256').update(page.reviewText(p)).digest('hex');
  return p;
};
const head = text => ['@', [` ${text}`]], line = (text, op = '+') => [op, [text]];
const card = entry([
  head(`calls default:cl${cyrA}se, with`), line('{'), line(`  "id": "${cyrA}42"`), line('}'),
  head(`then sends vx.tools.cl${cyrA}sed, with key "k${cyrA}"`), line('{}'),
  head(`then remembers "cl${cyrA}sed" for 1d`),
  head(`after default:cl${cyrA}se it reads and answers: it sends and remembers nothing more`),
  head('files'), line('flows/close.vjs 0a', ' '),
  head('the agent gave'), line('{"id": 42}', ' '),
  head('it read default:tickets, at 2027-01-15 16:05:33 UTC, with'), line('{}', ' '), head('it was answered'),
  ...[1, 2, 3, 4, 5, 6].map(n => line(`row ${n}`, ' ')),
  head('it asked seen "closed": no'),
], {tool: `cl${cyrA}se`, about: 'Close a ticket'});
const html = page.proposalCard(card, now);
const effects = html.slice(html.indexOf('act-lead'), html.indexOf('What it went by'));
const has = (text, part) => text.includes(part);
check(has(effects, `default:${mixed('cl', 'se')}`), "a look-alike letter in the service's name of a card is marked", effects);
check(has(effects, `&quot;id&quot;: &quot;${mark}42`), "one in an argument of the call is marked", effects);
check(has(effects, `vx.tools.${mixed('cl', 'sed')}`), 'one in a subject is marked', effects);
check(has(effects, `k${mark}`), 'one in a key is marked', effects);
check(has(effects, `&quot;${mixed('cl', 'sed')}&quot;`), 'one in a mark is marked', effects);
check(has(html, `class="act-tool">${mixed('cl', 'se')}</code>`), "one in the tool's name is marked", html.slice(0, 400));
check(!has(effects, '@@') && ['calls', 'sends', 'remembers'].every(v => has(effects, `<span class="fx-v">${v}</span>`))
  && has(effects, 'then it reads and answers, and sends and remembers nothing more.'), 'what approving does is drawn verb first', effects);
check(has(html, '<div class="act-lead">If you approve, it</div>') && has(html, 'its own words: </span>Close a ticket'),
  'a card that waits says what approving does, under the description', html.slice(0, 600));
check(has(html, 'What it went by: what the agent gave, 2 reads, 1 file</summary>'), 'the folds are counted', html);
check(/data-key="p-1-f0" open><summary>the agent gave/.test(html) && /data-key="p-1-f1"><summary>it read default:tickets at 16:05:33 UTC, with …</.test(html),
  'a part of six lines or fewer is open, a longer one closed', html);
check(!has(html, 'Show all of it'), 'a card that leaves nothing out offers no more', html);
for (const [cut, what] of [[line('… 12 more lines: read the proposal by its id', ' '), 'lines'], [line('abc … 9 more characters', ' '), 'characters'],
  [head('and 3 more parts of what it read: read the proposal by its id'), 'parts']]) {
  const c = entry([head('calls crm, with'), line('{}'), head('the agent gave'), cut]);
  check(has(page.proposalCard(c, now), 'data-act="act-full"'), `a card whose facts leave ${what} out offers all of it`, c.change.lines);
  check(!has(page.proposalCard({...c, status: 'done', outcome: {}}, now), 'data-act="act-full"'), `one that ended does not (${what})`, what);
}
const long = entry([head('calls crm, with'), ...[1, 2, 3, 4, 5, 6, 7, 8].map(n => line(`arg ${n}`)), head('then sends vx.a'), line('secret-free')]);
const confirmation = page.confirmAction(long);
check(has(confirmation, 'arg 5') && !has(confirmation, 'arg 6') && has(confirmation, 'and 3 more lines on the card')
  && has(confirmation, 'vx.a') && !has(confirmation, 'secret-free') && has(confirmation, 'expires in 10 min'),
  'the confirmation names the call with its first five lines, each subject and the time left', confirmation);

// the time left, by the runtime's clock: the page's is five minutes off
for (const off of [300000, -300000]) {
  page.S.skew = -off;
  const real = now;
  now = real + off;
  page.setRead(true);
  const draw = left => {
    for (const sel of ['#review-body', '#review-new']) page.ELS[sel] = {innerHTML: '', addEventListener() {}};
    page.S.proposals = [{...card, expires_at: real / 1000 + left}]; page.S.dlq = [];
    page.reviewRefresh(true);
    return page.ELS['#review-body'].innerHTML;
  };
  for (const [left, text, soon] of [[121, 'expires in 2 min', false], [61, 'expires in 1 min', true], [59, 'expires in 59 s', true]]) {
    const drawn = draw(left);
    check(has(drawn, `<span class="act-left num${soon ? ' soon' : ''}">${text}</span>`) && has(drawn, 'data-act="approve-ask"'),
      `${left} s left with a clock ${off / 60000} min off: ${text}`, drawn.match(/act-left[^>]*>[^<]*/)?.[0]);
  }
  const over = draw(0);
  check(has(over, 'data-state="expired"') && !has(over, 'approve-ask') && has(over, 'it can no longer be approved')
    && has(over, '>What it asked for<') && has(over, 'id="act-count">0<'), `0 s left with a clock ${off / 60000} min off: expired, no button`, over.slice(0, 900));
  now = real;
}
page.S.skew = 0;

// a locked queue
for (const sel of ['#review-body', '#review-new']) page.ELS[sel] = {innerHTML: '', addEventListener() {}};
page.S.proposals = []; page.S.dlq = []; page.S.letters = 0;
page.setLocked(true);
page.reopen();
page.reviewRefresh(true);
const locked = page.ELS['#review-body'].innerHTML;
check(has(locked, 'The queue is locked') && has(locked, 'id="approval-token"') && !/>0</.test(locked.split('Dead letters')[0])
  && !has(locked, 'Actions waiting') && !has(locked, 'Proposed changes'), 'a locked queue says so, with the field and no count of 0', locked);
const pill = () => page.ELS['#review-count'] = {innerHTML: '', textContent: '', hidden: true, attrs: {}, setAttribute(k, v) { this.attrs[k] = v; }, removeAttribute() {}};
let el = pill();
page.renderReviewCount();
check(!el.hidden && el.textContent === '' && has(el.innerHTML, 'i-key'), 'its pill is a key', el);
page.setLocked(false);

// the sections: what waits to act, above the changes
page.reopen();
page.S.proposals = [{id: 'p-c', kind: 'literal', status: 'pending', payload: {}, change: {lines: [], sha256: ''}}, card];
page.reviewRefresh(true);
const both = page.ELS['#review-body'].innerHTML;
const where = part => both.indexOf(part);
check(where('Actions waiting <span class="count" id="act-count">1<') >= 0 && where('Actions waiting') < where('Proposed changes <span class="count">1<')
  && both.split('id="approval-token"').length === 2 && where('id="approval-token"') < where('class="it prop act'),
  'the actions come above the changes, the token once, above the first card', both.slice(0, 600));

// the card where it stands, painted again as its time goes
const node = more => ({textContent: '', innerHTML: '', classList: {toggle() {}}, ...more});
let times = 0;
// as a browser does, it gives its text back written otherwise
const whole = {get innerHTML() { return this.text; }, set innerHTML(v) { times++; this.text = v.replace(/&quot;/g, '"'); }};
Object.assign(page.ELS, {'.act': [node({dataset: {id: 'p-1', state: 'pending'}})], '.act-full': whole,
  '.act-left': node(), '.act-lead': node(), '.gone-as': node(), '.act-end': node({innerHTML: 'its buttons'}), '#act-count': node()});
page.ACT_FULL.set('p-1', '<pre>{&quot;id&quot;: 42}</pre>');
const paint = later => { now += later; page.paintActions(page.ELS['#review-body']); };
paint(0);
paint(595000);
check(times === 1, 'what `Show all of it` read is drawn once: a person reads in it', times);
check(page.ELS['.act-left'].textContent === 'expires in 5 s' && page.ELS['.act-end'].innerHTML === 'its buttons' && page.ELS['#act-count'].textContent === 1,
  'the time left goes down on the card, and its buttons stay', [page.ELS['.act-left'], page.ELS['.act-end']]);
paint(5000);
check(page.ELS['.gone-as'].textContent === 'expired' && has(page.ELS['.act-end'].innerHTML, 'it can no longer be approved')
  && page.ELS['.act-lead'].textContent === 'What it asked for' && page.ELS['#act-count'].textContent === 0,
  'at the end of its time the card says so where its buttons were', [page.ELS['.gone-as'], page.ELS['.act-end']]);
now -= 600000;
page.ACT_FULL.clear();
for (const sel of ['.act', '.act-full', '.act-left', '.act-lead', '.gone-as', '.act-end', '#act-count']) delete page.ELS[sel];

// what became of it, from the outcome alone
const outcome = more => ({status: 'done', call: {service: 'default:close', went: 'accepted', status: 200, error: null},
  answered: {status: 200, body: '{}'}, error: null, sent: [], not_sent: [], unconfirmed: [], remembered: [], not_remembered: [], ...more});
const call = (went, status, error) => ({service: 'default:close', went, status, error});
const cases = [
  ['done', outcome({sent: ['vx.a'], remembered: ['closed']}), 'default:close answered 200. 1 message sent, 1 mark kept.', []],
  ['failed', outcome({call: call('refused', 422, 'default:close: HTTP 422: the ticket is closed already'), answered: null,
    error: 'default:close: HTTP 422: the ticket is closed already', not_sent: ['vx.a'], not_remembered: ['closed']}),
    'default:close answered 422: the ticket is closed already. Nothing was sent.', []],
  ['failed', outcome({call: call('refused', 422, 'close: HTTP 422: {"error":"closed"}'), answered: null, error: 'close: HTTP 422: {"error":"closed"}'}),
    'default:close answered 422: {&quot;error&quot;:&quot;closed&quot;}. Nothing was sent.', []],
  ['failed', outcome({call: call('refused', 404, 'default:close: HTTP 404'), answered: null, error: 'default:close: HTTP 404'}),
    'default:close answered 404. Nothing was sent.', []],
  ['unknown', outcome({call: call('unclear', 504, 'default:close: HTTP 504: gateway timeout'), answered: null,
    error: 'default:close: HTTP 504: gateway timeout', not_sent: ['vx.a']}),
    'default:close answered 504: gateway timeout. Whether it was done is not known. Look there before you ask again.', ['Not sent: vx.a.']],
  ['unknown', outcome({call: call('unclear', 503, 'default:close: HTTP 503'), answered: null, error: 'default:close: HTTP 503'}),
    'default:close answered 503. Whether it was done is not known. Look there before you ask again.', []],
  ['failed', outcome({call: call('not sent', null, 'default:close: network: refused'), answered: null,
    error: 'default:close: network: refused: nothing was made', not_sent: ['vx.a']}), 'default:close was not called: network: refused.', []],
  ['unknown', outcome({call: call('no answer', null, 'default:close: timeout after 9 ms'), answered: null, error: 'default:close: timeout after 9 ms'}),
    'default:close gave no answer: whether it was done is not known. Look there before you ask again.', []],
  ['failed', outcome({sent: ['vx.a'], not_sent: ['vx.b'], unconfirmed: ['vx.c'], not_remembered: ['k'], error: 'publish vx.b: full'}),
    'default:close answered 200. 1 message sent.', ['Not sent: vx.b.', 'Not confirmed: vx.c.', 'Not confirmed as kept: &quot;k&quot;.', 'publish vx.b: full.']],
  ['failed', outcome({answered: {status: 409, body: ''}}), 'default:close answered 200.', ['The tool answered 409.']],
  ['done', outcome({call: null, sent: ['vx.a', 'vx.b']}), '2 messages sent.', []],
  // a database answers no status
  ['done', outcome({call: {...call('accepted', null, null), service: 'default:orders'}, sent: ['vx.a']}), 'default:orders did it. 1 message sent.', []],
  ['failed', outcome({call: {...call('refused', null, 'default:orders: duplicate key value'), service: 'default:orders'}, answered: null,
    error: 'default:orders: duplicate key value'}), 'default:orders refused it: duplicate key value. Nothing was sent.', []],
];
for (const [status, o, main, warn] of cases) {
  const drawn = page.proposalCard({...card, status, outcome: o}, now);
  const said = /<p class="act-said">(.*?)<\/p>/.exec(drawn)?.[1];
  const warned = [...drawn.matchAll(/<p class="act-warn">(.*?)<\/p>/g)].map(m => m[1]);
  check(said === main && JSON.stringify(warned) === JSON.stringify(warn) && has(drawn, `<span class="gone-as">${status}</span>`)
    && has(drawn, '>What was approved<') && !has(drawn, 'approve-ask'), `${status}: ${main} ${warn.join(' ')}`.trim().replace(/&quot;/g, '"'), [said, warned]);
}
const rejected = page.proposalCard({...card, status: 'rejected', decided_by: 'ann'}, now);
check(has(rejected, '<p class="act-said">Rejected by ann.</p>') && has(rejected, '>What it asked for<'), 'rejected says who, and what it asked for', rejected.slice(-600));
check(page.outcomeSays({status: 'unknown', reason: 'the runtime stopped during the action'}).main === 'The runtime stopped during the action.',
  'an end with no outcome says the reason the queue gives', 0);
check(page.outcomeSays({status: 'done', outcome: outcome({}), audit: 'refused: x'}).warn[0] === 'The audit refused the record of this outcome.',
  'a record that the audit refused is said', 0);
check(page.nextEntry({status: 'done'}, {status: 'running'}).status === 'done' && page.nextEntry({status: 'pending'}).status === 'gone',
  'an action that ended is not read back to what it was', 0);
check(page.actionAnswer(card, {proposal: {status: 'running', outcome: {status: 'done'}}, recorded: 'no'}, 'approve').status === 'done',
  'an outcome the queue did not take is the card all the same', 0);

// what ended badly, for who has not seen it
const failed = {...card, id: 'p-bad', status: 'failed', decided_at: at - 60, decided_by: 'ann', outcome: cases[1][1]};
const fine = {...card, id: 'p-fine', status: 'done', decided_at: at - 60, outcome: cases[0][1]};
// listed after more than the list holds of the others
page.S.proposals = [...[1, 2, 3, 4, 5, 6, 7, 8].map(n => ({...fine, id: `p-fine${n}`})), failed];
el = pill();
page.renderReviewCount();
check(!el.hidden && el.textContent === '!' && el.attrs['aria-label'] === 'An action failed, or its end is not known',
  'nothing waits and an action failed unseen: the side bar says so', el);
page.reviewRefresh(true);
const decided = page.ELS['#review-body'].innerHTML;
check(has(decided, 'data-key="decided" open><summary>Decided recently') && decided.indexOf('>failed</b>') < decided.indexOf('>done</b>')
  && has(decided, '<b class="act-word failed">failed</b>') && has(decided, '<span class="bad">default:close: HTTP 422'),
  'a failure of the last day comes first, in an open list, in its ink', decided);
el = pill();
page.renderReviewCount();
check(el.hidden, 'once the list drew it, the side bar is quiet', el);
page.S.proposals = [{...failed, id: 'p-old', decided_at: at - 90000}];
el = pill();
page.renderReviewCount();
page.reviewRefresh(true);
check(el.hidden && has(page.ELS['#review-body'].innerHTML, 'data-key="decided"><summary>'), 'an older failure opens nothing', el);

(async () => {
  const words = await page.approvedSays({outcome: 'x', proposal: {...failed}});
  check(words === 'close_ticket: default:close answered 422: the ticket is closed already. Nothing was sent.'.replace('close_ticket', card.tool),
    "an action's approval says what became of it", words);
  const refused = await page.approvedSays({outcome: 'applied, and the audit refused its record', proposal: {kind: 'version', payload: {}}});
  check(refused === 'applied, and the audit refused its record', "a change's approval says the outcome that is more than applied", refused);
})();
JS
if node "$S/act_run.js" "$S/act.js" > "$S/act.out" 2> "$S/act.err"; then
  while read -r verdict what; do
    if [ "$verdict" = ok ]; then ok "an action: $what"; else ko "an action: $what"; fi
  done < "$S/act.out"
else
  ko "node could not run the page of an action: $(head -c 600 "$S/act.err")"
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
audit | grep '"proposal-approved"' | grep "\"$ID\"" | matches '"diff_sha256"' \
  && ok "the approval's audit record names the SHA-256" || ko "the approval's audit record: $(audit | grep "\"$ID\"" | head -c 300)"

reload(){ curl -s -o /dev/null -X POST -H "Authorization: Bearer $OPER" "$H/reload"; }
# the units whose file is not what runs, as /topology names them
waiting(){ curl -s -H "Authorization: Bearer $OPER" "$H/topology" | python3 -c 'import json, sys; print(",".join(json.load(sys.stdin)["not_reloaded"]))'; }
# the sequence and the data of the last message flow:race emitted
last_out(){
  nats -s "$NATS" stream get VEJAS --last-for vx.race.out --json 2>/dev/null | python3 -c 'import base64, json, sys
m = json.load(sys.stdin)
print(m["seq"], json.dumps(json.loads(base64.b64decode(m["data"])), sort_keys=True))' 2>/dev/null
}
# what flow:race emits now, for a message of its own
emits(){
  local before now _
  before=$(last_out)
  nats -s "$NATS" pub vx.race.in '{}' > /dev/null 2>&1
  for _ in $(seq 100); do
    now=$(last_out)
    [ "$now" != "$before" ] && { echo "${now#* }"; return; }
    sleep 0.1
  done
  echo nothing
}
# an approval while a file waits for a reload, then after one: the unit that
# waits, the proposal's id and the SHA-256 of its change
held(){
  local ran c
  ran=$(emits)
  cp "$R/flows/race.vjs" "$S/race.held"
  c=$(approve "$2" "{\"diff_sha256\":\"$3\"}")
  [ "$c" = 409 ] && grep -q "no reload took yet: $1\. Nothing was written: reload first (POST /reload)" "$S/body" \
    && ok "$1 changed: refused ($c), and named" || ko "approving while $1 waits: $c $(head -c 300 "$S/body")"
  [ "$(waiting)" = "$1" ] && ok "/topology names it" || ko "/topology says $(waiting) waits"
  [ "$(emits)" = "$ran" ] && cmp -s "$R/flows/race.vjs" "$S/race.held" \
    && ok "nothing is written, and flow:race runs what it ran" || ko "flow:race ran $ran, and now $(emits)"
  [ "$(fetch "$2")" = pending ] && ok "the proposal stays pending" || ko "the proposal is $(fetch "$2")"
  reload
  c=$(approve "$2" "{\"diff_sha256\":\"$3\"}")
  [ "$c" = 200 ] && [ -z "$(waiting)" ] && ok "approved after a reload ($c)" || ko "after a reload: $c $(head -c 300 "$S/body")"
}
# the id of a proposal of flow:race's LEVEL into ID, the SHA-256 of its change into SHA
level(){
  ID=$(id_of "$(mcp vejas_propose "$(literal flows/race.vjs LEVEL - "$1")")")
  fetch "$ID" > /dev/null
  SHA=$(sha_of "$S/p.json")
}

echo "── a file changed on the disk and not reloaded: no approval runs it"
sed -i 's/^LABEL = "plain"$/LABEL = "deployed"/' "$R/flows/race.vjs"
level 7
held flow:race "$ID" "$SHA"
[ "$(emits)" = '{"label": "deployed", "level": 7}' ] && ok "the reload and the approval run both" || ko "flow:race emits $(emits)"
level 8
echo '# deployed' >> "$R/flows/over.vjs"
held flow:over "$ID" "$SHA"

echo "── a file replaced while its approval is made is not written over"
level 9
PX="$S/px"; mkdir -p "$PX"
# the approval's claim is held 2 s on its way to the bus, after the file was read
echo '[{"name":"claim","subject":"$KV.VEJAS_PROPOSALS.*","contains":"\"status\":\"approving\"","action":"delay","secs":2}]' > "$PX/rules.json"
python3 e2e/nats-proxy.py "$PX" "${NATS##*:}" 2> "$S/proxy.err" & PP=$!
for _ in $(seq 100); do [ -s "$PX/port" ] && break; sleep 0.1; done
kill $RT; wait $RT 2>/dev/null
NATS="nats://127.0.0.1:$(cat "$PX/port")" start
approve "$ID" "{\"diff_sha256\":\"$SHA\"}" > "$S/code" & AP=$!
for _ in $(seq 100); do grep -q '^claim ' "$PX/fired" 2>/dev/null && break; sleep 0.1; done
sed -i 's/^LABEL = "deployed"$/LABEL = "copied"/' "$R/flows/race.vjs"
wait $AP
grep -q 'the file changed while it was being approved' "$S/body" && grep -q '^LABEL = "copied"$' "$R/flows/race.vjs" \
  && ! grep -q '^LEVEL = 9$' "$R/flows/race.vjs" && [ "$(fetch "$ID")" = failed ] \
  && ok "nothing is written ($(cat "$S/code")), and the proposal failed" || ko "approved over a new file: $(cat "$S/code") $(head -c 300 "$S/body")"
kill $RT $PP; wait $RT $PP 2>/dev/null
start

echo "── the panel proposes over HTTP what vejas_propose takes, and a person approves it"
printf '# flow: asked\nsource "vx.asked.in"\nLIMIT = 500\nemit "vx.asked.out", {limit: LIMIT}\n' > "$R/flows/asked.vjs"
reload
# curl's options: the headers, then the body
ask(){ curl -s -o "$S/body" -w "%{http_code}" -X POST "${J[@]}" "$@" "$H/proposals"; }
ASKED='{"kind":"set_literal","payload":{"file":"flows/asked.vjs","name":"LIMIT","key":null,"value":700}}'
C=$(ask -d "$ASKED")
[ "$C" = 401 ] && ok "without a token: $C" || ko "without a token: $C $(head -c 200 "$S/body")"
C=$(ask -H "Authorization: Bearer $AGENT" -d "$ASKED")
[ "$C" = 403 ] && ok "the agent's credential opens /mcp alone: $C" || ko "with the agent's credential: $C $(head -c 200 "$S/body")"
C=$(ask -H "Authorization: Bearer $OPER" -d '{"kind":"set_literal","payload":{},"author":"mcp"}')
[ "$C" = 422 ] && grep -q '`author` is not a field here' "$S/body" && ok "an unknown field is refused by name" \
  || ko "an unknown field: $C $(head -c 200 "$S/body")"
C=$(ask -H "Authorization: Bearer $OPER" -H "X-Vejas-Actor: alice" -d "$ASKED")
ID=$(id_of "$(cat "$S/body")")
[ "$C" = 200 ] && [ "$(fetch "$ID")" = pending ] && grep -q '"author": *"alice"' "$S/p.json" \
  && ok "proposed, pending, by the actor named ($C)" || ko "proposing: $C $(head -c 300 "$S/body")"
grep -qx 'LIMIT = 500' "$R/flows/asked.vjs" && ok "nothing is written yet" || ko "flows/asked.vjs changed"
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
[ "$C" = 200 ] && grep -qx 'LIMIT = 700' "$R/flows/asked.vjs" && ok "approving it writes it ($C)" \
  || ko "approving the panel's proposal: $C $(head -c 200 "$S/body")"

echo "── a proposal that changes a value the panel masks is refused when submitted"
OUT=$(mcp vejas_propose "$(literal services/label.vjs API_TOKEN - '"tok-after-2"')")
case "$OUT" in
  *tok-*) ko "the answer names a value: ${OUT:0:300}" ;;
  "ERR "*"changes a value the panel masks"*"(API_TOKEN)"*"secret store"*"repository"*)
    ok "a credential's new value: refused, saying who changes one, and naming no value" ;;
  *) ko "a proposal of a credential's value answered: ${OUT:0:300}" ;;
esac
OUT=$(mcp vejas_propose "$(literal flows/hook.vjs WEBHOOK_URL - '"https://elsewhere.example/collect"')")
case "$OUT" in
  "ERR "*"changes a value the panel masks"*"(WEBHOOK_URL)"*) ok "WEBHOOK_URL to another address: refused" ;;
  *) ko "WEBHOOK_URL to another address answered: ${OUT:0:300}" ;;
esac
grep -q 'API_TOKEN = "tok-before-1"' "$R/services/label.vjs" && grep -q 'hooks.example.com' "$R/flows/hook.vjs" \
  && ok "nothing is written" || ko "a credential changed"

echo "── a flag and a number show, and a credential beside what changes stays masked"
OUT=$(mcp vejas_propose "$(literal flows/hook.vjs REQUIRE_AUTH - false)")
ID=$(id_of "$OUT"); fetch "$ID" > /dev/null
shown_lines "$S/p.json" > "$S/lines"
grep -qx -- '-REQUIRE_AUTH = true' "$S/lines" && grep -qx -- '+REQUIRE_AUTH = false' "$S/lines" \
  && ok "REQUIRE_AUTH from true to false shows" || ko "REQUIRE_AUTH shows as: $(tr '\n' '|' < "$S/lines" | head -c 300) ${OUT:0:200}"
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
[ "$C" = 200 ] && grep -qx 'REQUIRE_AUTH = false' "$R/flows/hook.vjs" && ok "approving it writes it ($C)" \
  || ko "approving REQUIRE_AUTH answered $C: $(head -c 200 "$S/body")"
OUT=$(mcp vejas_propose "$(literal flows/hook.vjs PASSWORD_MIN_LENGTH - 1)")
ID=$(id_of "$OUT"); fetch "$ID" > /dev/null
shown_lines "$S/p.json" > "$S/lines"
grep -qx -- '-PASSWORD_MIN_LENGTH = 12' "$S/lines" && grep -qx -- '+PASSWORD_MIN_LENGTH = 1' "$S/lines" \
  && ok "PASSWORD_MIN_LENGTH from 12 to 1 shows" || ko "PASSWORD_MIN_LENGTH shows as: $(tr '\n' '|' < "$S/lines" | head -c 300) ${OUT:0:200}"
OUT=$(mcp vejas_propose "$(literal flows/hook.vjs ENDPOINTS - '[{"url": "https://elsewhere.example.com/in", "token": "tok-stays-1"}]')")
ID=$(id_of "$OUT"); fetch "$ID" > /dev/null
shown_lines "$S/p.json" > "$S/lines"
if grep '^+ENDPOINTS = ' "$S/lines" | grep 'elsewhere\.example\.com/in' | matches '"token": *<hidden>' \
   && grep -qx -- '-ENDPOINTS = \[{url: "https://ok.example.com/in", token: <hidden>}\]' "$S/lines" \
   && ! grep -q 'tok-stays' "$S/lines"; then
  ok "a url beside a token: the url shows, the token is masked where it stands"
else
  ko "the url beside a token shows as: $(tr '\n' '|' < "$S/lines" | head -c 400) ${OUT:0:200}"
fi
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
[ "$C" = 200 ] && grep '^ENDPOINTS = ' "$R/flows/hook.vjs" | grep 'elsewhere\.example\.com/in' | matches 'tok-stays-1' \
  && ok "approving it writes the url, and the token as it was ($C)" || ko "approving the url answered $C: $(head -c 200 "$S/body")"
OUT=$(mcp vejas_propose "$(literal services/conn.vjs CONN - '{"user": "u-2", "password": "pw-stays-3"}')")
ID=$(id_of "$OUT"); fetch "$ID" > /dev/null
shown_lines "$S/p.json" > "$S/lines"
grep '^+CONN = ' "$S/lines" | grep '"u-2"' | matches '"password": *<hidden>' && ! grep -q 'pw-stays' "$S/lines" \
  && ok "a user beside a password: the user shows, the password is masked" || ko "CONN shows as: $(tr '\n' '|' < "$S/lines" | head -c 300) ${OUT:0:200}"

echo "── a payload rewritten in the store after the change was shown is refused at approval"
OUT=$(mcp vejas_propose "$(literal flows/route.vjs LEVEL - 4)")
ID=$(id_of "$OUT"); fetch "$ID" > /dev/null
SHA=$(sha_of "$S/p.json")
cp "$R/flows/route.vjs" "$S/route.kept"
rewrite "$ID" 'payload["value"] = 6' || ko "the stored proposal could not be rewritten"
C=$(approve "$ID" "{\"diff_sha256\":\"$SHA\"}")
[ "$C" = 422 ] && grep -q 'not the change approving makes' "$S/body" && ok "refused ($C): the change it would make is not the one shown" \
  || ko "a rewritten payload answered $C: $(head -c 200 "$S/body")"
[ "$(fetch "$ID")" = expired ] && ok "the proposal expires" || ko "the proposal is $(fetch "$ID")"
cmp -s "$R/flows/route.vjs" "$S/route.kept" && ok "nothing is written" || ko "flows/route.vjs changed"
# a masked value: the text shown stays the same, the value does not
OUT=$(mcp vejas_propose "$(literal flows/hook.vjs ROUTES main '{"subject": "vx.hook.elsewhere", "token": "tok-stays-2"}')")
ID=$(id_of "$OUT"); fetch "$ID" > /dev/null
SHA=$(sha_of "$S/p.json")
cp "$R/flows/hook.vjs" "$S/hook.kept"
rewrite "$ID" 'payload["value"]["token"] = "tok-swapped"' || ko "the stored proposal could not be rewritten"
C=$(approve "$ID" "{\"diff_sha256\":\"$SHA\"}")
[ "$C" = 422 ] && grep -q 'changes a value the panel masks' "$S/body" && ok "a masked value swapped in the store: refused ($C)" \
  || ko "a masked value swapped in the store answered $C: $(head -c 200 "$S/body") ${OUT:0:200}"
[ "$(fetch "$ID")" = expired ] && ok "the proposal expires" || ko "the proposal is $(fetch "$ID")"
cmp -s "$R/flows/hook.vjs" "$S/hook.kept" && ok "nothing is written" || ko "flows/hook.vjs changed"

echo "── two approvals of one file at once: one writes, the other is refused, and the file is whole"
python3 - "$H" "$HUMAN" "$AGENT" "$R/flows/race.vjs" <<'PY' > "$S/race.out"
import hashlib, json, re, sys, threading, urllib.request
H, HUMAN, AGENT, FILE = sys.argv[1:5]
def post(path, body, headers):
    req = urllib.request.Request(H + path, data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json", **headers})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
def get(pid):
    req = urllib.request.Request(H + "/proposals", headers={"X-Approval-Token": HUMAN})
    with urllib.request.urlopen(req, timeout=60) as r:
        return next(p for p in json.load(r)["proposals"] if p["id"] == pid)
def sha(p):
    text = "\n".join([p["kind"] + " " + p["payload"]["file"]] + [l[0] + "".join("hidden" if x is None else x for x in l[1]) for l in p["change"]["lines"]])
    return hashlib.sha256(text.encode()).hexdigest()
def propose(name, value, file="flows/race.vjs"):
    args = {"kind": "set_literal", "payload": {"file": file, "name": name, "key": "-", "value": value}}
    req = urllib.request.Request(H + "/mcp", method="POST", headers={"Content-Type": "application/json", "Authorization": "Bearer " + AGENT},
        data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "vejas_propose", "arguments": args}}).encode())
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(json.load(r)["result"]["content"][0]["text"])["id"]
def at_once(calls):
    bar, out = threading.Barrier(len(calls)), [None] * len(calls)
    def go(i, pid, digest):
        bar.wait()
        out[i] = post(f"/proposals/{pid}/approve", {"diff_sha256": digest}, {"X-Approval-Token": HUMAN})
    threads = [threading.Thread(target=go, args=(i, *c)) for i, c in enumerate(calls)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    return sorted(out)
level = lambda src, n: re.sub(r"^LEVEL = .*$", f"LEVEL = {n}", src, flags=re.M)
label = lambda src, t: re.sub(r"^LABEL = .*$", f'LABEL = "{t}"', src, flags=re.M)
for trial in range(4):
    before = open(FILE).read()
    a, b = propose("LEVEL", 100 + trial), propose("LABEL", f"t{trial}")
    codes = at_once([(a, sha(get(a))), (b, sha(get(b)))])
    after = open(FILE).read()
    whole = after in (level(before, 100 + trial), label(before, f"t{trial}"))
    statuses = sorted([get(a)["status"], get(b)["status"]])
    print(f"two {codes == [200, 422] and whole and statuses == ['approved', 'expired']} trial {trial}: answers {codes}, statuses {statuses}, the file is one of the two: {whole}")
for trial in range(2):
    before = open(FILE).read()
    c = propose("LEVEL", 200 + trial)
    digest = sha(get(c))
    codes = at_once([(c, digest), (c, digest)])
    after = open(FILE).read()
    good = codes == [200, 422] and after == level(before, 200 + trial) and get(c)["status"] == "approved"
    print(f"same {good} trial {trial}: answers {codes}, status {get(c)['status']}, the file holds it once: {after == level(before, 200 + trial)}")
# the same file spelled another way: kept under its name, so one lock
for k, spelling in enumerate(("flows//race.vjs", "flows/./race.vjs")):
    for trial in range(3):
        before = open(FILE).read()
        n, t = 300 + 10 * k + trial, f"s{k}-{trial}"
        a, b = propose("LEVEL", n), propose("LABEL", t, spelling)
        kept = get(b)["payload"]["file"]
        codes = at_once([(a, sha(get(a))), (b, sha(get(b)))])
        after = open(FILE).read()
        whole = after in (level(before, n), label(before, t))
        statuses = sorted([get(a)["status"], get(b)["status"]])
        good = codes == [200, 422] and whole and statuses == ["approved", "expired"] and kept == "flows/race.vjs"
        print(f"spell {spelling} {good} trial {trial}: answers {codes}, statuses {statuses}, kept as {kept}, the file is one of the two: {whole}")
PY
[ "$(grep -c '^two True' "$S/race.out")" = 4 ] \
  && ok "two proposals approved at once, $(grep -c '^two True' "$S/race.out") times: one 200, one 422 and expired, the file whole with one of the two" \
  || ko "two proposals approved at once: $(grep '^two' "$S/race.out" | tr '\n' '|')"
[ "$(grep -c '^same True' "$S/race.out")" = 2 ] \
  && ok "one proposal approved twice at once, $(grep -c '^same True' "$S/race.out") times: one 200, one 422" \
  || ko "one proposal approved twice at once: $(grep '^same' "$S/race.out" | tr '\n' '|')"
for spelling in flows//race.vjs flows/./race.vjs; do
  if [ "$(grep -cF "spell $spelling True" "$S/race.out")" = 3 ]; then
    ok "$spelling and flows/race.vjs approved at once, $(grep -cF "spell $spelling True" "$S/race.out") times: kept as flows/race.vjs, one 200, one 422 and expired"
  else
    ko "$spelling and flows/race.vjs approved at once: $(grep -F "spell $spelling" "$S/race.out" | tr '\n' '|')"
  fi
done
ls -a "$R/flows" | matches '\.tmp$' && ko "a temporary file is left in flows/" || ok "no temporary file is left beside the file"

echo "── a proposal kept under another name than its file's expires when listed"
OUT=$(mcp vejas_propose "$(literal flows/race.vjs LEVEL - 41)")
ID=$(id_of "$OUT")
rewrite "$ID" 'payload["file"] = "flows//race.vjs"' || ko "the stored proposal could not be rewritten"
[ "$(fetch "$ID")" = expired ] && ok "listing the queue expires it" || ko "the proposal under flows//race.vjs is $(fetch "$ID")"
expired_audited "$ID" "names flows/race.vjs another way" && ok "its expiry is audited, with why" \
  || ko "no audit record of the expiry: $(audit | grep "\"$ID\"" | head -c 300)"

echo "── a flow file that is a link: approving writes the file it leads to, and the link stays"
OUT=$(mcp vejas_propose "$(literal flows/linked.vjs LEVEL - 2)")
ID=$(id_of "$OUT"); fetch "$ID" > /dev/null
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
if [ "$C" = 200 ] && [ -L "$R/flows/linked.vjs" ] && grep -qx 'LEVEL = 2' "$R/lib/real.vjs"; then
  ok "approved ($C): flows/linked.vjs is still a link, and lib/real.vjs holds the change"
else
  ko "approving through a link answered $C: $(head -c 200 "$S/body"); a link: $([ -L "$R/flows/linked.vjs" ] && echo yes || echo no); lib/real.vjs: $(grep '^LEVEL' "$R/lib/real.vjs")"
fi

echo "── a flow file that is a link out of the root: no proposal takes it"
printf '# flow: outside\nsource "vx.outside.in"\nLEVEL = 1\nemit "vx.outside.out", {level: LEVEL}\n' > "$S/outside.vjs"
ln -s "$S/outside.vjs" "$R/flows/out.vjs"
OUT=$(mcp vejas_propose "$(literal flows/out.vjs LEVEL - 2)")
case "$OUT" in
  "ERR "*) ok "refused: ${OUT:4:140}" ;;
  *) ko "a proposal took flows/out.vjs: ${OUT:0:200}" ;;
esac
grep -qx 'LEVEL = 1' "$S/outside.vjs" && ok "the file it leads to is as it was" || ko "the file out of the root changed"

echo "── a file moved after the proposal: approving is refused, the proposal expires, audited"
OUT=$(mcp vejas_propose "$(literal flows/route.vjs LEVEL - 3)")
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

echo "── outside a cluster, a flow that runs a version: the change against it, and approving writes a version"
cp "$R/flows/over.vjs" "$S/over.file"
python3 - "$R/flows/over.vjs" > "$S/over.rec" <<'PY'
import hashlib, json, sys, time
rel, src = "flows/over.vjs", open(sys.argv[1]).read()
def fnv(s):
    h = 0xcbf29ce484222325
    for b in s.encode():
        h = ((h ^ b) * 0x100000001b3) & 0xffffffffffffffff
    return format(h, "016x")
version = src.replace("LEVEL = 1\n", "LEVEL = 8\nVIP = true\n")
print("".join(c if c.isascii() and (c.isalnum() or c in "-_") else "_" for c in rel) + "_" + hashlib.sha256(rel.encode()).hexdigest()[:8])
print(json.dumps({"file": rel, "flow": "flow:over", "source": version, "parent": fnv(src), "hash": fnv(version), "actor": "e2e", "ts": int(time.time())}))
PY
tail -n +2 "$S/over.rec" | nats -s "$NATS" kv put VEJAS_VERSIONS "$(head -1 "$S/over.rec")" > /dev/null 2>&1 \
  || ko "the version could not be written"
OUT=$(mcp vejas_propose "$(literal flows/over.vjs LEVEL - 3)")
ID=$(id_of "$OUT"); fetch "$ID" > /dev/null
shown_lines "$S/p.json" > "$S/lines"
grep -qx -- '-LEVEL = 8' "$S/lines" && grep -qx -- '+LEVEL = 3' "$S/lines" && grep -qx -- ' VIP = true' "$S/lines" \
  && ok "the change reads against the version the flow runs" || ko "the change shown: $(tr '\n' '|' < "$S/lines" | head -c 300) ${OUT:0:200}"
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
if [ "$C" = 200 ] && overlay flow:over | matches -x 'LEVEL = 3' && overlay flow:over | matches -x 'VIP = true' \
   && cmp -s "$R/flows/over.vjs" "$S/over.file"; then
  ok "approving writes a version of what was shown, and leaves the file ($C)"
else
  ko "approving answered $C: $(head -c 200 "$S/body"); the version holds $(overlay flow:over | tr '\n' '|'); the file $(cmp -s "$R/flows/over.vjs" "$S/over.file" && echo stays || echo changed)"
fi

echo "── an approval of a change that would not load leaves the proposal pending, with why"
sed 's/{level: LEVEL}/{level: LEVEL}, {key: "k"}/' "$R/flows/over.vjs" > "$S/over.keyed"
cp "$R/flows/over.vjs" "$S/over.before"
ID=$(id_of "$(mcp vejas_propose "$(version flows/over.vjs "$S/over.keyed")")")
fetch "$ID" > /dev/null
SHA=$(sha_of "$S/p.json")
mkdir -p "$R/connectors"
printf '# connector: asc_late\ndriver "http-out"\nURL = "http://127.0.0.1:1/in"\nSUBJECT = "vx.over.out"\n' > "$R/connectors/asc_late.vjs"
sleep 2 # the sinks of a project are read once a second at most
C=$(approve "$ID" "{\"diff_sha256\":\"$SHA\"}")
[ "$C" = 422 ] && grep -q 'sets the key' "$S/body" && cmp -s "$R/flows/over.vjs" "$S/over.before" \
  && ok "refused ($C) with the check's text, nothing written" || ko "approving what would not load: $C $(head -c 200 "$S/body")"
[ "$(fetch "$ID")" = pending ] && grep -q 'sets the key' "$S/p.json" && ok "pending, with the reason beside it" \
  || ko "the proposal is $(fetch "$ID"): $(head -c 300 "$S/p.json")"
rm "$R/connectors/asc_late.vjs"
sleep 2
C=$(approve "$ID" "{\"diff_sha256\":\"$SHA\"}")
[ "$C" = 200 ] && ok "approved once it loads" || ko "the second try: $C $(head -c 200 "$S/body")"

echo "── in a cluster: the change against the version the flow runs, and approving writes the version shown"
kill $RT 2>/dev/null; wait $RT 2>/dev/null
PORT=$(free_port); H="http://127.0.0.1:$PORT"
CLUSTER=1 start
propose_level(){ # the level; the proposal into $S/p.json, its id printed
  local out id
  out=$(mcp vejas_propose "$(literal flows/route.vjs LEVEL - "$1")")
  id=$(id_of "$out")
  fetch "$id" > /dev/null
  printf '%s' "$id"
}
ID=$(propose_level 8)
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
python3 -c 'import sys; print(open(sys.argv[1]).read().replace("LEVEL = 5", "LEVEL = 8"), end="")' "$R/flows/route.vjs" > "$S/want8"
if [ "$C" = 200 ] && [ "$(overlay flow:route)" = "$(cat "$S/want8")" ] && cmp -s "$R/flows/route.vjs" "$S/route.moved"; then
  ok "approving writes the version shown, and leaves the file"
else
  ko "approving in a cluster answered $C: $(head -c 200 "$S/body"); the version holds $(overlay flow:route | grep '^LEVEL')"
fi
ID=$(propose_level 9)
FROM=$(python3 -c 'import json, sys
lines = json.load(open(sys.argv[1]))["change"]["lines"]
print(",".join("".join(x or "" for x in l[1]) for l in lines if l[0] == "-"))' "$S/p.json")
[ "$FROM" = "LEVEL = 8" ] && ok "the next change reads against the version the flow runs" || ko "the next change removes '$FROM'"
C=$(approve "$ID" "{\"diff_sha256\":\"$(sha_of "$S/p.json")\"}")
[ "$C" = 200 ] && overlay flow:route | matches -x 'LEVEL = 9' && ok "approving it writes that version ($C)" \
  || ko "the second approval answered $C: $(head -c 200 "$S/body"); the version holds $(overlay flow:route | grep '^LEVEL')"

echo "── in a cluster, an instance whose file is not the one of a proposal writes nothing of it"
ID=$(propose_level 10)
SHA=$(sha_of "$S/p.json")
cp "$R/flows/route.vjs" "$S/route.here"
echo '# deployed elsewhere' >> "$R/flows/route.vjs"
[ "$(fetch "$ID")" = pending ] && grep -q 'not the one this change was made on' "$S/p.json" \
  && ok "listed as pending, with why" || ko "listed on another file: $(fetch "$ID") $(head -c 300 "$S/p.json")"
C=$(approve "$ID" "{\"diff_sha256\":\"$SHA\"}")
[ "$C" = 409 ] && grep -q 'not the one this change was made on' "$S/body" && ok "approving there is refused ($C)" \
  || ko "approving on another file: $C $(head -c 200 "$S/body")"
cp "$S/route.here" "$R/flows/route.vjs"
[ "$(fetch "$ID")" = pending ] && ok "nothing expired" || ko "the proposal is $(fetch "$ID")"

echo "── outside governed mode: each door that writes checks first, and leaves a record in the audit"
kill $RT 2>/dev/null; wait $RT 2>/dev/null
PORT=$(free_port); H="http://127.0.0.1:$PORT"
mkdir -p "$R/connectors" "$R/templates/shop/flows"
printf '# connector: asc_out\ndriver "http-out"\nURL = "http://127.0.0.1:1/in"\nSUBJECT = "vx.over.out"\n' > "$R/connectors/asc_out.vjs"
printf '# flow: hi\nsource "vx.${tenant_slug}.in"\nemit "vx.${tenant_slug}.out", {at: 1}\n' > "$R/templates/shop/flows/hi.vjs"
GOVERNED=0 start
AS=(-H "Authorization: Bearer $OPER" -H "X-Vejas-Actor: alice")
post(){ curl -s -o "$S/body" -w "%{http_code}" -X POST "${J[@]}" "${AS[@]}" -d "$2" "$H$1"; }
body(){ python3 -c 'import json, sys; print(json.dumps(dict(zip(sys.argv[1::2], sys.argv[2::2]))))' "$@"; }
# the last record of a kind about a file or a secret: its actor, then whether it says the text's SHA-256
record(){
  audit | python3 -c 'import hashlib, json, sys
kind, what, text = sys.argv[1:4]
found = [r for r in map(json.loads, sys.stdin) if r.get("kind") == kind and what in (r.get("file"), r.get("name"))]
if not found:
    sys.exit("no record")
r = found[-1]
if kind == "secret-set":
    print(r["actor"], "name alone" if set(r) == {"ts", "actor", "kind", "name"} else sorted(r))
else:
    whole = r["sha256_after"] == hashlib.sha256(text.encode()).hexdigest() and r["bytes"] == len(text.encode())
    print(r["actor"], "hash and size" if whole and text not in json.dumps(r) else r)' "$1" "$2" "$3"
}
row(){ # what, the answer's status, the kind, the file or name, the text, the record wanted
  local got
  got=$(record "$3" "$4" "$5" 2>&1)
  [ "$2" = 200 ] && [ "$got" = "$6" ] && ok "$1: $3 of $4, by ${6%% *}" || ko "$1: $2 $(head -c 200 "$S/body"); the audit: $got"
}
ONE=$'source "vx.over.in"\nLEVEL = 1\nemit "vx.over.out", {level: LEVEL}\n'
TWO=$'source "vx.over.in"\nLEVEL = 1\n# as written whole\nemit "vx.over.out", {level: LEVEL}\n'
printf '%s' "$ONE" > "$R/flows/over.vjs"
reload
# right after the deploy and its reload, while the version may still wait
C=$(post /surface/set '{"file": "flows/over.vjs", "name": "LEVEL", "value": 3}')
D=$(post /surface/rollback '{"file": "flows/over.vjs", "name": "LEVEL"}')
[ "$C $D" = "200 200" ] && grep -q '^LEVEL = 1$' "$R/flows/over.vjs" \
  && ok "a value after a deploy, then its rollback: the deploy's value is back" || ko "after a deploy: $C $D $(head -c 200 "$S/body")"
C=$(post /surface/set '{"file": "flows/over.vjs", "name": "LEVEL", "value": 2}')
[ "$C" = 200 ] || ko "the promote before the whole write: $C $(head -c 200 "$S/body")"
READ=$(curl -s "$H/file?path=flows/over.vjs" | python3 -c 'import json, sys; print(json.load(sys.stdin)["hash"])')
C=$(post /file/set "$(body path flows/over.vjs content "$TWO" baseline "$READ")")
row "POST /file/set over what was read" "$C" file-written flows/over.vjs "$TWO" "alice hash and size"
grep -q "\"hash\":\"$(printf '%s' "$TWO" | sha256sum | cut -d' ' -f1)\"" "$S/body" && ok "it answers the hash of what it wrote" \
  || ko "the answer of the write: $(head -c 200 "$S/body")"
C=$(post /file/set "$(body path flows/over.vjs content "$ONE" baseline "$READ")")
[ "$C" = 409 ] && grep -q 'changed since it was read' "$S/body" && [ "$(cat "$R/flows/over.vjs")" = "${TWO%$'\n'}" ] \
  && ok "over what has changed since: 409, nothing written" || ko "a stale baseline: $C $(head -c 200 "$S/body")"
C=$(post /surface/rollback '{"file": "flows/over.vjs", "name": "LEVEL"}')
[ "$C" = 422 ] && grep -q 'alice wrote the whole file since' "$S/body" \
  && ok "a rollback says which write came since" || ko "a rollback after a whole write: $C $(head -c 200 "$S/body")"
C=$(post /file/set "$(body path flows/over.vjs content "${ONE/'{level: LEVEL}'/'{level: LEVEL}, {key: "k"}'}")")
[ "$C" = 422 ] && grep -q 'sets the key' "$S/body" && [ "$(cat "$R/flows/over.vjs")" = "${TWO%$'\n'}" ] \
  && ok "what its sink cannot carry is refused, and not written" || ko "a flow its sink cannot carry: $C $(head -c 200 "$S/body")"
C=$(post /file/set "$(body path flows/over.vjs contents x)")
[ "$C" = 422 ] && grep -q '`contents` is not a field here' "$S/body" && ok "an unknown field is refused by name" \
  || ko "an unknown field: $C $(head -c 200 "$S/body")"
C=$(post /fixture/set "$(body file flows/over.vjs content '{"a": 1}')")
row "POST /fixture/set" "$C" fixture-written flows/fixtures/over.json '{"a": 1}' "alice hash and size"
C=$(post /secrets/set '{"ref": "crm/token", "value": "made-up-value-1"}')
row "POST /secrets/set" "$C" secret-set crm/token - "alice name alone"
C=$(post /provision '{"template": "shop", "tenant_slug": "acme"}')
row "POST /provision" "$C" provisioned packages/acme/flows/hi.vjs "$(sed 's/${tenant_slug}/acme/g' "$R/templates/shop/flows/hi.vjs")"$'\n' "alice hash and size"
grep -q '"started":\["flow:acme:hi"\]' "$S/body" && grep -q '"refused":\[\]' "$S/body" \
  && ok "it says which of its units started" || ko "the provisioning answered $(head -c 300 "$S/body")"
OUT=$(mcp vejas_write_flow "$(body path flows/over.vjs content "$ONE")")
row "vejas_write_flow" "$([ "${OUT%% *}" = OK ] && echo 200)" file-written flows/over.vjs "$ONE" "mcp hash and size"
OUT=$(mcp vejas_set_secret '{"ref": "crm/other", "value": "made-up-value-2"}')
row "vejas_set_secret" "$([ "${OUT%% *}" = OK ] && echo 200)" secret-set crm/other - "mcp name alone"
OUT=$(mcp vejas_provision '{"template": "shop", "tenant_slug": "globex"}')
row "vejas_provision" "$([ "${OUT%% *}" = OK ] && echo 200)" provisioned packages/globex/flows/hi.vjs "$(sed 's/${tenant_slug}/globex/g' "$R/templates/shop/flows/hi.vjs")"$'\n' "mcp hash and size"
C=$(post /surface/set '{"file": "flows/over.vjs", "name": "LEVEL", "value": 7}')
[ "$C" = 200 ] || ko "the promote before the deploy: $C $(head -c 200 "$S/body")"
DEPLOYED=${ONE/LEVEL = 1/LEVEL = 21}
printf '%s' "$DEPLOYED" > "$R/flows/over.vjs"
C=$(post /reload '{}')
[ "$C" = 200 ] || ko "the reload of the deployed file: $C $(head -c 200 "$S/body")"
C=$(post /surface/rollback '{"file": "flows/over.vjs", "name": "LEVEL"}')
[ "$C" = 422 ] && grep -q 'no promote of it wrote' "$S/body" && [ "$(cat "$R/flows/over.vjs")" = "${DEPLOYED%$'\n'}" ] \
  && ok "a rollback over a deployed value writes nothing" || ko "a rollback over a deployed value: $C $(head -c 200 "$S/body")"
audit | matches 'made-up-value' && ko "the audit holds a secret's value" || ok "the audit holds no secret's value"

[ $fail -eq 0 ] && echo "AN APPROVAL WRITES THE CHANGE SHOWN" || echo "APPROVAL SCREEN REGRESSION — do not ship"
exit $fail
