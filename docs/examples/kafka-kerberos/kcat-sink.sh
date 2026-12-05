#!/bin/bash
# kcat-sink.sh: runs a kcat producer for the exec-sink driver, with one
# message's body on its stdin, and refuses a body kcat would not write as
# one record.
#
#   CMD = "... exec /etc/vejas/kcat-sink.sh kcat -P -b <brokers> -t <topic> ..."
#
# kcat -P writes one record for each line of its stdin, and on an empty
# stdin it writes nothing and exits 0. The driver acks a message when the
# command exits 0, so a body with a line break would be several records, and
# an empty body would be acked with no record. kcat-sink.sh refuses both:
# the reason goes to stderr, which the driver logs with the failed delivery,
# and the exit code is 2. Any other body goes to kcat as it came.
set -u
say() { echo "kcat-sink.sh: $*" >&2; }
[ $# -ge 2 ] || { say "usage: kcat-sink.sh kcat <its arguments>"; exit 2; }

body=$(mktemp) || exit 2
cat > "$body"
if [ ! -s "$body" ]; then
  rm -f "$body"
  say "refused: the body is empty, and kcat -P writes no record for an empty input but exits 0, so the message would be acked with nothing written."
  exit 2
fi
if [ "$(tr -cd '\n' < "$body" | wc -c)" -gt 0 ]; then
  rm -f "$body"
  say "refused: the body holds a line break, and kcat -P writes one record for each line, so the message would be several records."
  exit 2
fi
# kcat reads the body from a file the shell no longer names: nothing is
# left behind, and no shell waits on kcat
exec 3< "$body"
rm -f "$body"
exec "$@" <&3 3<&-
