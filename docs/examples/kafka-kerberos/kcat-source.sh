#!/bin/bash
# kcat-source.sh: starts a kcat consumer for the exec-stream-source driver,
# and refuses to when it would read several partitions under one offset.
#
#   CMD = "exec /etc/vejas/kcat-source.sh kcat -C -u -q -J -b <brokers> -t <topic> -p <n> -o $OFFSET ..."
#
# The driver keeps one offset for the command (OFFSET_KV) and hands it to
# kcat as -o $OFFSET. A command that pins no partition with -p reads every
# partition from that one offset, and one offset for several partitions
# would skip or repeat records in silence. So a command without -p starts
# only on a topic of one partition: at each start, kcat-source.sh reads the
# count with kcat -L and the command's own -b, -X and -F settings. A command
# with -p and a partition's number starts as it is; -p -1, which kcat reads
# as every partition, is refused. A refusal goes to stderr, which is the
# runtime's log, and the exit code is 2.
set -u
say() { echo "kcat-source.sh: $*" >&2; }
[ $# -ge 2 ] || { say "usage: kcat-source.sh kcat <its arguments>"; exit 2; }

# kcat's options that take a value (its getopt string), so that a value is
# never read as an option; a cluster such as -qJp 0 is read as getopt reads it
TAKES=GtpbzoDKkHdFXcfsrmM
args=("$@") topic="" pinned="" meta=()
i=1
while [ "$i" -lt "${#args[@]}" ]; do
  a=${args[i]}
  if [ "$a" = -- ]; then break; fi
  if [ "${#a}" -ge 2 ] && [ "${a:0:1}" = - ]; then
    j=1
    while [ "$j" -lt "${#a}" ]; do
      c=${a:j:1}
      if [[ $TAKES == *"$c"* ]]; then
        if [ $((j + 1)) -lt "${#a}" ]; then v=${a:j+1}; else i=$((i + 1)); v=${args[i]-}; fi
        case $c in
          t) topic=$v ;;
          p) pinned=$v ;;
          b|X|F) meta+=("-$c" "$v") ;;
        esac
        break
      fi
      j=$((j + 1))
    done
  fi
  i=$((i + 1))
done

if [ -n "$pinned" ]; then
  case $pinned in
    *[!0-9]*)
      say "refused: -p $pinned names no partition, and kcat reads -p -1 as every partition under one offset. Give one partition's number, 0 or more."
      exit 2
      ;;
  esac
  exec "$@"
fi
if [ -z "$topic" ]; then
  say "refused: the command names no topic with -t, so the partitions it would read under one offset cannot be counted"
  exit 2
fi
# the metadata of that topic alone; a query that names a topic never makes it
out=$("${args[0]}" -L -t "$topic" -m 10 ${meta[@]+"${meta[@]}"} -X allow.auto.create.topics=false 2>&1)
count=$(printf '%s\n' "$out" | sed -n "s/^ *topic \"${topic//./\\.}\" with \([0-9][0-9]*\) partitions:\$/\1/p" | head -1)
if [ -z "$count" ] || [ "$count" -lt 1 ]; then
  say "refused: the partitions of topic $topic cannot be counted, and the command pins none with -p: $(printf '%s\n' "$out" | tail -1 | sed 's/^ *//')"
  exit 2
fi
if [ "$count" -gt 1 ]; then
  say "refused: topic $topic has $count partitions and the command pins none with -p. The exec driver keeps one offset for the command (OFFSET_KV), and one offset for several partitions would skip or repeat records in silence. Write one manifest per partition, each with its -p and its own OFFSET_KV."
  exit 2
fi
exec "$@"
