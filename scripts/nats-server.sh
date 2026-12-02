#!/usr/bin/env bash
# Install nats-server from its GitHub release, pinned to the 2.10 line that
# docker-compose.yml runs (nats:2.10-alpine), and checked against the SHA-256
# below before anything is unpacked. CI's jobs that need a server install it
# with this script, so that they all test against the same one.
#
#   scripts/nats-server.sh            into /usr/local/bin (with sudo if needed)
#   scripts/nats-server.sh DIR        into DIR
#
# To move the pin: take VERSION and its line of the release's SHA256SUMS for
# nats-server-vVERSION-linux-amd64.tar.gz, and keep the 2.10 line while
# docker-compose.yml does.
set -euo pipefail

VERSION=2.10.29
SHA256=e314da74a83a1d3876db8814c27eb990fe729640fd6452025b441bcede8390da
DIR=${1:-/usr/local/bin}

NAME="nats-server-v$VERSION-linux-amd64"
T=$(mktemp -d)
trap 'rm -rf "$T"' EXIT
curl -fsSL --retry 3 -o "$T/$NAME.tar.gz" \
  "https://github.com/nats-io/nats-server/releases/download/v$VERSION/$NAME.tar.gz"
echo "$SHA256  $T/$NAME.tar.gz" | sha256sum -c --quiet -
tar -xzf "$T/$NAME.tar.gz" -C "$T" "$NAME/nats-server"
if [ -w "$DIR" ]; then
  install -m 0755 "$T/$NAME/nats-server" "$DIR/nats-server"
else
  sudo install -m 0755 "$T/$NAME/nats-server" "$DIR/nats-server"
fi
"$DIR/nats-server" --version
