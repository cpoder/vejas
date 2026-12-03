#!/usr/bin/env python3
"""Checks that a vendored crate's lockfile pins the runtime's versions.

    scripts/vendored-lock.py third_party/rskafka/Cargo.lock

The kafka-client job tests third_party/rskafka with --locked, on the lockfile
the crate carries, which is made from core/Cargo.lock (PATCHES.md). Each
package both lockfiles hold, in the same semver-compatible line, must be at
the same version in both. The packages only the crate's tests or its unused
features bring (proptest, async-socks5 and theirs) are free. When core's
lockfile moves, make the crate's again:

    cp core/Cargo.lock third_party/rskafka/Cargo.lock
    cargo update --manifest-path third_party/rskafka/Cargo.toml --workspace
"""
import os
import sys
import tomllib


def line(version):
    """The semver-compatible line of a version: 1.2.3 is 1, 0.2.3 is 0.2."""
    major, minor, patch = (version.split("+")[0].split("-")[0].split(".") + ["0", "0"])[:3]
    if major != "0":
        return major
    return f"0.{minor}" if minor != "0" else f"0.0.{patch}"


def packages(path):
    with open(path, "rb") as f:
        return tomllib.load(f)["package"]


core = {}
for p in packages("core/Cargo.lock"):
    core.setdefault((p["name"], line(p["version"])), set()).add(p["version"])

drift = 0
for p in packages(sys.argv[1]):
    want = core.get((p["name"], line(p["version"])))
    if want is not None and p["version"] not in want:
        print(f"{sys.argv[1]}: {p['name']} {p['version']}, core/Cargo.lock has {', '.join(sorted(want))}")
        drift += 1
if drift:
    lock = sys.argv[1]
    manifest = os.path.join(os.path.dirname(lock), "Cargo.toml")
    print("Make it again from core/Cargo.lock, from the repo's root:")
    print(f"    cp core/Cargo.lock {lock}")
    print(f"    cargo update --manifest-path {manifest} --workspace")
    sys.exit(1)
print(f"{sys.argv[1]}: the versions of core/Cargo.lock")
