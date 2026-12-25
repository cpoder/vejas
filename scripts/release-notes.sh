#!/bin/bash
# The notes of a release: the section of CHANGELOG.md that its page on GitHub
# shows. Refuses a version with no section, and a section over what GitHub
# takes there (125,000 characters). release.yml asks it before it publishes
# anything; ask it before you tag.
#   scripts/release-notes.sh 0.8.0
set -euo pipefail
cd "$(dirname "$0")/.."

V="${1#v}"
MOST=120000
NOTES=$(awk -v v="$V" '/^## \[/ { if (p) exit } index($0, "## [" v "]") == 1 { p = 1 } p' CHANGELOG.md)
[ -n "$NOTES" ] || { echo "CHANGELOG.md has no section [$V]" >&2; exit 1; }
SIZE=$(printf '%s' "$NOTES" | wc -m)
[ "$SIZE" -le "$MOST" ] || {
  echo "the section [$V] of CHANGELOG.md holds $SIZE characters, over $MOST: keep a page there, and the rest in docs/changes/$V.md" >&2
  exit 1
}
printf '%s\n' "$NOTES"
