#!/usr/bin/env bash
# Install nats-server from its GitHub release, pinned, and checked against the
# SHA-256 below before anything is unpacked: the line that docker-compose.yml
# runs (nats:2.14-alpine) or, for `oldest`, the oldest line that the runtime
# runs on. CI's jobs that need a server install it with this script.
#
#   scripts/nats-server.sh              into /usr/local/bin (with sudo if needed)
#   scripts/nats-server.sh DIR          into DIR
#   scripts/nats-server.sh DIR oldest   the oldest line, into DIR
#
# To move a pin: take the version and its line of the release's SHA256SUMS for
# nats-server-vVERSION-linux-amd64.tar.gz, and keep the first one on the line
# that docker-compose.yml runs.
set -euo pipefail

DIR=${1:-/usr/local/bin}
case ${2:-} in
  "")
    VERSION=2.14.11
    SHA256=8f3a687c2bce0c5fb24755ed8ba2538dce7ac55b8d2076749da2660599abe883
    ;;
  oldest)
    VERSION=2.10.29
    SHA256=e314da74a83a1d3876db8814c27eb990fe729640fd6452025b441bcede8390da
    ;;
  *)
    echo "nats-server.sh: '$2' is no line: leave it out, or say 'oldest'" >&2
    exit 1
    ;;
esac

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
