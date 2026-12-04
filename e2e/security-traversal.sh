#!/bin/bash
# Regression test for the path-traversal class (ADR-0029 R7, finding F1).
# guard_path once blocked ".." but not SYMLINKS: a link flows/x.vjs ->
# /etc/passwd passed the check and GET /file (unauthenticated — the Bearer
# gate is POST-only) read it in the clear; a link to the secrets file
# exfiltrated every secret. Fixed by canonicalizing the resolved path under
# root.canonicalize() (83dfc34). This guards the invariant forever: every
# escape refused, every legitimate in-root access still works.
# vejas_vpl_check once read any path the host let it (L1, the review of
# ADR-0045): it now reads a .vpl in detects/ or a package's detects/, and
# answers anything else the same way, whether a file is there or not.
#   e2e/security-traversal.sh          (needs the nats CLI)
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
BIN="core/target/release/vejas-runtime"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
ports_free 4275 8746 || exit 1
S=$(mktemp -d); R=$(mktemp -d)
trap 'kill $RT $NP 2>/dev/null; wait $RT $NP 2>/dev/null; rm -rf "$S" "$R"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

mkdir -p "$R/flows"
echo 'source "vx.x"' > "$R/flows/ok.vjs"
printf 'SUPER_SECRET_HOST_CONTENT\n' > "$S/outside-secret.txt"
# the attack plants: symlinks that pass the old check (in flows/, .vjs/.json,
# no "..") but resolve OUTSIDE root
ln -s /etc/passwd            "$R/flows/passwd.vjs"
ln -s "$S/outside-secret.txt" "$R/flows/exfil.json"
# a symlink that stays WITHIN root must remain allowed (not over-blocked)
echo 'source "vx.within"' > "$R/flows/real.vjs"
ln -s "$R/flows/real.vjs"    "$R/flows/link-within.vjs"

nats-server -js -sd "$S/n" -a 127.0.0.1 -p 4275 > /dev/null 2>&1 & NP=$!
sleep 0.5
NATS_URL=nats://127.0.0.1:4275 VEJAS_ROOT="$R" \
  VEJAS_HTTP_ADDR=127.0.0.1:8746 "$BIN" > "$S/rt.log" 2>&1 & RT=$!
until curl -sf -o /dev/null http://127.0.0.1:8746/healthz; do sleep 0.1; done

echo "── path traversal via symlink (F1 regression)"
CODE=$(curl -s -o /dev/null -w "%{http_code}" "http://127.0.0.1:8746/file?path=flows/passwd.vjs")
[ "$CODE" = "400" ] && ok "symlink → /etc/passwd refused ($CODE)" || ko "symlink → /etc/passwd NOT refused ($CODE)"
BODY=$(curl -s "http://127.0.0.1:8746/file?path=flows/exfil.json")
echo "$BODY" | matches "SUPER_SECRET_HOST_CONTENT" && ko "symlink → out-of-root secret LEAKED" || ok "symlink → out-of-root secret refused"

echo "── classic traversal still refused"
for p in "../../../etc/passwd" "/etc/passwd" "%2e%2e/x.json" "flows/../../etc/passwd"; do
  CODE=$(curl -s -o /dev/null -w "%{http_code}" "http://127.0.0.1:8746/file?path=$p")
  [ "$CODE" = "400" ] && ok "refused: $p" || ko "NOT refused: $p ($CODE)"
done

echo "── legitimate in-root access still works (no over-blocking)"
curl -sf "http://127.0.0.1:8746/file?path=flows/ok.vjs" | matches 'vx.x' \
  && ok "real file reads" || ko "real file blocked (over-correction)"
curl -sf "http://127.0.0.1:8746/file?path=flows/link-within.vjs" | matches 'vx.within' \
  && ok "symlink WITHIN root reads (allowed)" || ko "in-root symlink over-blocked"

echo "── vejas_vpl_check reads a detect unit and nothing else (L1)"
mkdir -p "$R/detects"
cat > "$R/detects/big_orders.vpl" <<'VPL'
connector Bus = nats (
    url: "ignored-by-vejas: the bus is NATS_URL"
)

event Order:
    id: str
    total: float

stream Orders = Order
    .from(Bus, topic: "vx.orders")

stream Big = Order
    .where(total > 100.0)
    .emit(id: id)
    .to(Bus, topic: "vx.big")
VPL
# a tools/call: the tool, then its arguments; prints "ERR <text>" or "OK <text>"
check(){
  python3 -c 'import json, sys; print(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
    "params": {"name": "vejas_vpl_check", "arguments": {"file": sys.argv[1]}}}))' "$1" \
    | curl -s --max-time 20 -X POST -H 'Content-Type: application/json' -d @- http://127.0.0.1:8746/mcp \
    | python3 -c 'import json, sys
r = json.load(sys.stdin).get("result", {})
print(("ERR " if r.get("isError") else "OK ") + r.get("content", [{}])[0].get("text", ""))'
}
OUT=$(check detects/big_orders.vpl)
case "$OUT" in
  "OK "*'"ok":true'*) ok "a detect unit is checked" ;;
  *) ko "detects/big_orders.vpl: ${OUT:0:200}" ;;
esac
for p in /etc/passwd /etc/no-such-file-$$ "$S/outside-secret.txt" flows/ok.vjs flows/passwd.vjs detects/../flows/ok.vjs; do
  OUT=$(check "$p")
  if [ "$OUT" = "ERR error: vejas_vpl_check reads a .vpl file in detects/ or in a package's detects/: $p is not one" ]; then
    ok "refused, one answer: $p"
  else
    ko "vejas_vpl_check on $p: ${OUT:0:200}"
  fi
done

[ $fail -eq 0 ] && echo "TRAVERSAL CONTAINED" || echo "TRAVERSAL REGRESSION — do not ship"
exit $fail
