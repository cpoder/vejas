# What the e2e scripts share. A script sources it from the repository's root,
# after its `cd`:
#   . e2e/lib.sh
# It defines functions and starts nothing.

# ports_free PORT...: succeeds when nothing answers on any of these ports on
# 127.0.0.1, and names on stderr each port that answers. A script that binds a
# fixed port calls it before it starts anything, and stops when it fails:
#   ports_free 4270 8740 || exit 1
# On a taken port the script's own server cannot bind, and the script would
# talk to whatever listens there, a demo on the same machine for one. A fixed
# port is below 32768: from there on Linux gives them out to connections.
ports_free() {
  local port taken=()
  for port in "$@"; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then taken+=("$port"); fi
  done
  if [ ${#taken[@]} -eq 0 ]; then return 0; fi
  for port in "${taken[@]}"; do
    echo "port $port is already taken on 127.0.0.1: $(basename "$0") binds it, so it stops before it talks to whatever listens there" >&2
  done
  return 1
}

# now_ms [MS]: the milliseconds since 1970, MS more when it is given. They are
# cut from the nanoseconds: some versions of date (uutils 0.10) drop the zeros
# that %3N begins with, and give .987 for .0987. e2e/reads-all.sh holds every
# script to it.
now_ms() { echo $(($(date +%s%N) / 1000000 + ${1:-0})); }

# cmd | matches [-E] [-F] [-i] [-w] [-x] [--] PATTERN: succeeds when its input
# holds a line that PATTERN matches, as `cmd | grep -q PATTERN` does, and reads
# that input to its end. It reads its input and nothing else: given a file, or
# any other option, it says so and fails with 2, as grep does on a bad pattern. grep -q exits at the first match, so a writer with more to write
# dies of SIGPIPE, or fails on the closed pipe where SIGPIPE is ignored; under
# pipefail the pipeline then fails though the text matched, and a check that something is absent, `! cmd | grep -q secret`,
# passes though the secret is there. A script that sets pipefail pipes into
# matches, never into grep -q; e2e/reads-all.sh holds every script to it.
matches() {
  local opts=() rc=0
  while [[ ${1-} =~ ^-[EFiwx]+$ ]]; do opts+=("$1"); shift; done
  [ "${1-}" = -- ] && shift
  if [ $# -ne 1 ]; then
    echo "matches takes -E -F -i -w -x, then one pattern, and reads its input: pipe into it" >&2
    return 2
  fi
  grep -q ${opts[@]+"${opts[@]}"} -e "$1" || rc=$?
  cat >/dev/null
  return "$rc"
}

# wait_for SECONDS CMD...: until CMD succeeds, or SECONDS have passed
wait_for(){
  local until=$(($(now_ms) + $1 * 1000)); shift
  while ! "$@" > /dev/null 2>&1; do
    [ "$(now_ms)" -lt "$until" ] || return 1
    sleep 0.1
  done
}

# What follows is for a script with a PostgreSQL in a container of its own:
# PG_CONTAINER is its name and PGUSER a superuser.

# sql DATABASE STATEMENTS: psql in the server's container, as the superuser
sql(){ docker exec -i "$PG_CONTAINER" psql -X -U "$PGUSER" -d "$1" -v ON_ERROR_STOP=1 -qAt -c "$2" < /dev/null; }

# a signal to every process of the container but its first. One of the health
# check that is being started can refuse it: the others have it, the command
# fails, and it is sent again
signal_all(){
  for _ in $(seq 9); do docker exec "$PG_CONTAINER" sh -c "kill -$1 -1" 2> /dev/null && return; sleep 0.1; done
  docker exec "$PG_CONTAINER" sh -c "kill -$1 -1"
}
# freeze stops the server and thaw lets it go on; FROZEN is not empty between
# the two. One signal from outside reaches the first process alone, whose
# children would go on serving
freeze(){
  FROZEN=1
  docker kill -s STOP "$PG_CONTAINER" > /dev/null
  signal_all STOP
}
thaw(){
  signal_all CONT
  docker kill -s CONT "$PG_CONTAINER" > /dev/null
  FROZEN=""
}

# own KIND NAME CATALOG COLUMN: NAME is not there, or has the comment MADE,
# which says that this script made it; else the script stops
own(){
  local by
  by=$(sql postgres "select coalesce(shobj_description(oid, '$3'), 'somebody else') from $3 where $4 = '$2'")
  [ -z "$by" ] || [ "$by" = "$MADE" ] \
    || { echo "the server has a $1 $2 that this script did not make: give it a server of its own" >&2; exit 1; }
}
