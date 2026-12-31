#!/bin/bash
# `vejas-runtime check` reads a whole workspace, with no bus and no secret:
# one line for each problem, with its file, then the count. The same workspace
# corrected has none, and so have the repository's own.
#   e2e/check-workspace.sh
set -uo pipefail
cd "$(dirname "$0")/.."
BIN="${VEJAS_BIN:-$PWD/core/target/release/vejas-runtime}"
[ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
# no command connects: a bus that is not there
export NATS_URL=nats://127.0.0.1:1
unset VEJAS_ROOT VEJAS_SUBJECT_ROOT VEJAS_CLUSTER
S=$(mktemp -d); W="$S/workspace"
trap 'rm -rf "$S"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

# file LINE...: a file of the workspace
file(){
  local path="$W/$1"; shift
  mkdir -p "$(dirname "$path")"
  printf '%s\n' "$@" > "$path"
}
detect(){ # file, the subject it reads, the last line
  file "$1" 'connector Bus = nats (' '    url: "-"' ')' 'event A:' '    x: int' \
    'stream S = A' "    .from(Bus, topic: \"$2\")" "    $3"
}
# gives STATUS [DIR]: `check DIR` ends with STATUS and prints on stdout what
# this function reads
gives(){
  local status=$1 got; shift
  cat > "$S/wanted"
  timeout 60 "$BIN" check "$@" > "$S/out" 2> "$S/err"; got=$?
  [ $got -eq "$status" ] && ok "check ${*#$S/}: status $status" || ko "check ${*#$S/}: status $got, not $status"
  diff "$S/wanted" "$S/out" > "$S/diff" && ok "and says what is wanted" || { ko "it says otherwise"; cat "$S/diff" "$S/err"; }
}
says(){ # a part of a line on stderr
  grep -qF -- "$1" "$S/err" && ok "stderr says: $1" || { ko "stderr does not say: $1"; cat "$S/err"; }
}

echo "── one mistake of each kind"
file flows/broken.vjs 'source "vx.broken.in"' 'x = )'
file flows/caller.vjs 'source "vx.caller.in"' 'o = invoke absent()'
file flows/across.vjs 'source "vx.across.in"' 'o = invoke shop:hidden()'
file flows/orders.vjs 'api "GET /orders/{id}"' 'respond 200, {}'
file flows/orders_again.vjs 'api "GET /orders/{number}"' 'respond 200, {}'
file flows/echo.vjs 'source "vx.echo.*"' 'emit "vx.echo.out", {}'
file flows/fixtures/echo.json '{"input": '
file connectors/tick.vjs 'driver "timer"' 'SUBJECT = "vx.tick"' 'INTERVAL_SECS = 0'
file connectors/gone.vjs 'driver "carrier-pigeon"' 'SUBJECT = "vx.gone"'
# a secret is not read: its name is all there is
file connectors/poll.vjs 'driver "http-poll"' 'URL = secret("poll/url")' 'SUBJECT = "vx.poll"'
detect detects/rule.vpl vx.rule '.nope()'
detect detects/shop_stock.vpl vx.stock.here '.emit()'
detect packages/shop/detects/stock.vpl vx.stock.there '.emit()'
file packages/shop/package.vjs 'EXPORTS = []'
file packages/shop/services/hidden.vjs 'found = true'
file packages/wrong/package.vjs 'ENABLED = "yes"'
file packages/wrong/flows/waits.vjs 'source "vx.waits.in"'
file packages/off/package.vjs 'ENABLED = false'
file packages/off/flows/old.vjs 'source "vx.old.in"' 'x = )'

wrong='ENABLED is true or false, not "yes"'
vpl='VPL does not parse: Line 8, column 6: unknown stream operation hint: valid operations: .where(), .select(), .emit(), .window(), .aggregate(), .partition_by(), .on(), .within(), .having(), .to(), .not(), .process(), .pattern(), .log(), .print(), .alert(), .watermark(), .allowed_lateness(), .strict(), .stnm(), .stam(), .each(), .longest(), .subsets(), .latest()'
clash='not loaded: it reads the durable consumer detect_shop_stock as'
gives 1 "$W" <<EOF
connectors/gone.vjs: unknown driver "carrier-pigeon"
connectors/tick.vjs: INTERVAL_SECS is a whole number, 1 to 31536000, not 0
detects/rule.vpl:8: $vpl
detects/shop_stock.vpl: $clash detect:shop:stock does; rename one of the two files
flows/across.vjs: invoke shop:hidden: service shop:hidden is not exported by package "shop" (add "hidden" to EXPORTS in its package.vjs, or talk to it over the bus)
flows/broken.vjs:2: unexpected RParen in expression
flows/caller.vjs: invoke absent: unknown service "default:absent" (no $W/services/absent.vjs)
flows/fixtures/echo.json:2: invalid JSON: EOF while parsing a value at line 2 column 0
flows/orders_again.vjs: its route, GET /orders/{number}, is that of flow:orders
packages/off/flows/old.vjs:2: unexpected RParen in expression (its package is disabled)
packages/shop/detects/stock.vpl: $clash detect:shop_stock does; rename one of the two files
packages/wrong/flows/waits.vjs: packages/wrong/package.vjs: $wrong
packages/wrong/package.vjs: $wrong
19 files read, 13 refused
EOF
says "flows/echo.vjs:2: this emit is read by the flow itself"

echo "── the same workspace, corrected"
file flows/broken.vjs 'source "vx.broken.in"' 'x = 1'
file flows/caller.vjs 'source "vx.caller.in"' 'o = invoke present()'
file services/present.vjs 'found = true'
file packages/shop/package.vjs 'EXPORTS = ["hidden"]'
file flows/orders_again.vjs 'api "POST /orders"' 'respond 200, {}'
file flows/echo.vjs 'source "vx.echo.in"' 'emit "vx.echo.out", {}'
file flows/fixtures/echo.json '{"input": {}}'
file connectors/tick.vjs 'driver "timer"' 'SUBJECT = "vx.tick"' 'INTERVAL_SECS = 5'
file connectors/gone.vjs 'driver "timer"' 'SUBJECT = "vx.gone"' 'INTERVAL_SECS = 5'
detect detects/rule.vpl vx.rule '.emit()'
mv "$W/detects/shop_stock.vpl" "$W/detects/stock_here.vpl"
file packages/wrong/package.vjs 'ENABLED = true'
file packages/off/flows/old.vjs 'source "vx.old.in"' 'x = 1'
gives 0 "$W" <<EOF
20 files read, 0 refused
EOF
[ -s "$S/err" ] && { ko "stderr is not empty"; cat "$S/err"; } || ok "and nothing on stderr"

echo "── VEJAS_ROOT, else the current folder"
VEJAS_ROOT="$W" gives 0 <<EOF
20 files read, 0 refused
EOF
got=$(cd "$W" && timeout 60 "$BIN" check 2>&1)
[ "$got" = "20 files read, 0 refused" ] && ok "in its own folder" || ko "in its own folder: $got"

echo "── a folder that cannot be read ends with 2"
gives 2 "$S/none" < /dev/null
says "$S/none cannot be read: "

echo "── the repository's own workspaces pass"
for dir in . docs/examples docs/examples/sap-salesforce-bridge; do
  timeout 60 "$BIN" check "$dir" > "$S/out" 2> "$S/err"; got=$?
  [ $got -eq 0 ] && grep -qx '[0-9]* files read, 0 refused' "$S/out" \
    && ok "check $dir: $(cat "$S/out")" || { ko "check $dir: status $got"; cat "$S/out" "$S/err"; }
done

[ $fail -eq 0 ] && echo "A WORKSPACE IS CHECKED WHOLE, BEFORE IT RUNS" || echo "THE CHECK OF A WORKSPACE IS WRONG: do not ship"
exit $fail
