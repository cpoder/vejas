#!/usr/bin/env bash
# Audit every Cargo.lock in the repo against the RustSec advisory database.
#
# The runtime (core/) and each connector crate carry their own lockfile, and
# cargo-audit reads .cargo/audit.toml from the current directory only, so this
# runs from the repo root with --file for each lock: one ignore list for all.
# CI runs it on every push and once a day, since advisories land without any
# commit here (.github/workflows/audit.yml).
set -euo pipefail
cd "$(dirname "$0")/.."

fail=0
while IFS= read -r lock; do
  echo "[audit] $lock"
  cargo audit --file "$lock" || fail=1
done < <(git ls-files '*Cargo.lock')

# cargo audit skips a crate a lockfile takes from a path, and the crates
# vendored under third_party/ (tiny_http, rskafka) come from one. Each is
# checked all the same, by name and version, through a lockfile that lists them
# as the crates.io releases they were patched from. An advisory against that
# release is ours until someone reads it against the patches: a fix to port,
# or an ignore in .cargo/audit.toml with the reason.
package_field() { # <manifest> <field>: a string field of its [package] table
  awk -F'"' -v f="$2" '/^\[/ { p = ($0 == "[package]") } p && $1 ~ "^" f " *= *$" { print $2; exit }' "$1"
}
vendored=$(mktemp -d)
trap 'rm -rf "$vendored"' EXIT
echo 'version = 4' > "$vendored/Cargo.lock"
for manifest in third_party/*/Cargo.toml; do
  name=$(package_field "$manifest" name)
  version=$(package_field "$manifest" version)
  if [ -z "$name" ] || [ -z "$version" ]; then
    echo "[audit] $manifest: no name or version in its [package]"
    fail=1
    continue
  fi
  printf '\n[[package]]\nname = "%s"\nversion = "%s"\nsource = "registry+https://github.com/rust-lang/crates.io-index"\n' \
    "$name" "$version" >> "$vendored/Cargo.lock"
  echo "[audit] $manifest: $name $version"
done
echo "[audit] third_party/, by name and version"
cargo audit --file "$vendored/Cargo.lock" || fail=1
exit $fail
