#!/bin/bash
# The reader of the e2e checks (matches, e2e/lib.sh). `cmd | grep -q` exits at
# the first match, so a writer with more to write dies of SIGPIPE, or fails on
# the closed pipe where SIGPIPE is ignored, as on the CI runners. Under
# pipefail the check then fails though the text matched, and a check that
# something is absent passes though it is there. matches reads its input to
# the end. The cases run both readers on an input larger than a pipe holds,
# then hold every script that sets pipefail to matches, and every script to
# now_ms for a time in milliseconds.
#   e2e/reads-all.sh
set -uo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh
S=$(mktemp -d)
trap 'rm -rf "$S"' EXIT
fail=0
ok(){ echo "  ✓ $1"; }
ko(){ echo "  ✗ $1"; fail=1; }

# about 400 KB, its first line matches; a pipe holds 64 KiB
BIG=$(seq -f 'line %g' 1 40000)
# grep -q as the checks called it, out of reach of the scan at the end
QUIET=(grep -q)

echo "── on an input larger than a pipe, grep -q fails the pipeline and matches does not"
printf '%s\n' "$BIG" 2>/dev/null | "${QUIET[@]}" '^line 1$'; CODE=$?
[ "$CODE" != 0 ] && ok "grep -q: $CODE though line 1 matched, its writer met a closed pipe" \
  || ko "grep -q exited 0: this case no longer shows the fault"
printf '%s\n' "$BIG" | matches '^line 1$' && ok "matches: 0, line 1 matched" || ko "matches missed line 1"
if ! printf '%s\n' "$BIG" 2>/dev/null | "${QUIET[@]}" '^line 1$'; then
  ok "! grep -q: true though line 1 is there, so an absence check passes wrongly"
else
  ko "! grep -q: false, this case no longer shows the fault"
fi
if ! printf '%s\n' "$BIG" | matches '^line 1$'; then
  ko "! matches: true though line 1 is there"
else
  ok "! matches: false, line 1 is there"
fi

echo "── matches answers as grep -q does"
printf '%s\n' "$BIG" | matches '^line 40001$'; CODE=$?
[ "$CODE" = 1 ] && ok "a line that is not there: 1" || ko "a line that is not there: $CODE"
printf 'abc\n' | matches -F 'a.c'; CODE=$?
[ "$CODE" = 1 ] && printf 'a.c\n' | matches -F 'a.c' && ok "-F reads the pattern as text" || ko "-F: $CODE"
printf 'ab\n' | matches -E '^a(b|c)$' && ok "-E reads an extended pattern" || ko "-E"
printf 'LEVEL = 30\n' | matches -x 'LEVEL = 3'; CODE=$?
[ "$CODE" = 1 ] && printf 'LEVEL = 3\n' | matches -x 'LEVEL = 3' && ok "-x matches whole lines" || ko "-x: $CODE"
printf 'ABC\n' | matches -i 'abc' && ok "-i ignores case" || ko "-i"
printf -- '-n\n' | matches -- '-n' && ok "-- ends the options" || ko "--"
matches 'b' <<<"abc" && ok "a here-string is an input too" || ko "here-string"
printf 'x\n' | matches '[' 2>/dev/null; CODE=$?
[ "$CODE" = 2 ] && ok "a pattern grep refuses: 2" || ko "a pattern grep refuses: $CODE"
printf 'x\n' > "$S/file"
OUT=$(matches 'x' "$S/file" </dev/null 2>&1); CODE=$?
[ "$CODE" = 2 ] && [[ "$OUT" == *"pipe into it"* ]] && ok "a file is refused, with why: 2" || ko "a file: $CODE, $OUT"
OUT=$(printf 'x\n' | matches -c 'x' 2>&1); CODE=$?
[ "$CODE" = 2 ] && [[ "$OUT" == *"takes -E -F -i -w -x"* ]] && ok "another option is refused, with why: 2" || ko "-c: $CODE, $OUT"
printf -- '-n\n' | matches '-n' && ok "a pattern that starts with - is a pattern" || ko "a pattern that starts with -"

echo "── every script that sets pipefail pipes into matches, never into grep -q (comments aside)"
# a pipe into grep -q: one |, not the || of a list, which runs grep on its own
PIPED='(^|[^|])\|&?[[:space:]]*grep[[:space:]]+(-[A-Za-z]*q[A-Za-z]*|--quiet|--silent)([[:space:]]|$)'
# the samples name grep through G, so that the scan below does not find them here
G=grep
SAMPLES="a | $G -q x
a |& $G -qE x
  | $G -Fq x
a | $G --quiet x
a || $G -q x f
a | $G -c x
a | matches x"
[ "$(grep -cE "$PIPED" <<<"$SAMPLES")" = 4 ] && ! grep -E "$PIPED" <<<"$SAMPLES" | matches -E '\|\||-c|matches' \
  && ok "the scan finds the four pipes into grep -q, and not || grep -q, grep -c or matches" \
  || ko "the scan reads the samples as: $(grep -E "$PIPED" <<<"$SAMPLES" | tr '\n' '|')"
LEFT=$(find e2e -name '*.sh' -exec grep -l 'pipefail' {} + \
  | xargs -r grep -nE "$PIPED" \
  | grep -vE '^[^:]+:[0-9]+:[[:space:]]*#')
[ -z "$LEFT" ] && ok "none does" || ko "these still do:
$LEFT"

echo "── a time in milliseconds is that of the nanoseconds, zeros first or not"
# a date that says the time it is given, and drops the zeros that %3N begins with
date() { [ "$1" = +%s%N ] && echo "$AT" || echo "${AT:0:10}$(sed 's/^0*//' <<<"${AT:10}" | cut -c1-3)"; }
for AT in 1766665044098765432 1766665044000765432 1766665044500765432; do
  [ "$(now_ms)" = "${AT:0:13}" ] && [ "$(now_ms 2000)" = $((${AT:0:13} + 2000)) ] \
    && ok "$AT: ${AT:0:13}" || ko "$AT: $(now_ms), and 2 s later $(now_ms 2000)"
done
unset -f date

echo "── no script asks date for a part of the nanoseconds (comments aside)"
CUT='%[0-9]+N'
P=%3
[ "$(grep -cE "$CUT" <<<"date +%s${P}N
date +%s%N
date +%s")" = 1 ] && ok "the scan finds the one that does, and not %N" || ko "the scan misreads its samples"
LEFT=$(find e2e bench scripts -name '*.sh' -exec grep -nE "$CUT" {} + | grep -vE '^[^:]+:[0-9]+:[[:space:]]*#')
[ -z "$LEFT" ] && ok "none does" || ko "these do:
$LEFT"

[ $fail -eq 0 ] && echo "EVERY CHECK READS ALL OF ITS INPUT" || echo "A CHECK CAN ANSWER WRONG: do not ship"
exit $fail
