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

# play_page PAGE DIR BASE NATS DATABASE URL: plays the blocks of a guide, in the
# order of the page, against the runtime that listens at BASE with DIR/guide as
# its root and DIR/rt.log as its log. A `sql` block runs on DATABASE, a `bash`
# block with NATS_URL=NATS, and a block without a language is a file that it
# names on its first line, or lines to add to the last connector of a database.
# URL takes the place of the page's postgres://db.example:5432/DATABASE. A
# `text` block is what the block before it prints, letter for letter. It prints
# a line for each block compared, and "✓ all N" when every one was.
play_page(){
  python3 - "$@" "$PG_CONTAINER" "$PGUSER" <<'PY'
import os, re, subprocess, sys, time, urllib.request
page, out, base, nats, database, url, container, user = sys.argv[1:]
root, log = out + "/guide", out + "/rt.log"
book = open(page, encoding="utf-8").read()
blocks = re.findall(r"^```(\w*)\n(.*?)^```$", book, re.M | re.S)

def psql(statements):
    return subprocess.run(["docker", "exec", "-i", container, "psql", "-X", "-U", user, "-d", database, "-v", "ON_ERROR_STOP=1"],
                          input=statements, capture_output=True, text=True, timeout=30)
def shell(commands):
    commands = commands.replace("http://localhost:8686", base)
    return subprocess.run(["bash", "-euo", "pipefail", "-c", commands], capture_output=True, text=True, timeout=30,
                          env={**os.environ, "NATS_URL": nats})
def said(line):
    return open(log, encoding="utf-8", errors="replace").read().count(line)
def wait(what, line, before):
    end = time.time() + 30
    while said(line) <= before:
        if time.time() > end:
            print(f"✗ {what}: the log never says {line!r}")
            return
        time.sleep(0.1)
def plain(text):
    return "\n".join(line.rstrip() for line in text.strip("\n").split("\n")).rstrip()

connector, compared, played = None, 0, 0
def load(path, text):
    # a connector of a database says a line once it has started, a flow says
    # the subject that it consumes
    line = what = None
    if "/connectors/" in path and 'driver "sql-' in text:
        what, line = "the connector", f"[connector:{os.path.basename(path)[:-4]}] sql-"
    source = re.search(r'^source "([^"]+)"', text, re.M)
    if "/flows/" in path and source:
        what, line = "the flow", "consuming " + source.group(1)
    before = said(line) if line else 0
    open(path, "w", encoding="utf-8").write(text)
    urllib.request.urlopen(urllib.request.Request(base + "/reload", data=b"", method="POST"), timeout=30).read()
    if line:
        wait(what, line, before)

for at, (language, body) in enumerate(blocks):
    if language == "text":
        continue
    expected = blocks[at + 1][1] if at + 1 < len(blocks) and blocks[at + 1][0] == "text" else None
    if language == "":
        named = re.match(r"# (connector|service|flow): ([\w-]+)\n", body)
        if named:
            kind, name = named.groups()
            text = body.replace(f"postgres://db.example:5432/{database}", url)
            text = re.sub(r'(?m)^(USERNAME = ".*"\n)', r'\1TLS = false\n', text)
            path = f"{root}/{kind}s/{name}.vjs"
            if kind == "connector" and 'driver "sql-' in text:
                connector = path
            load(path, text)
        elif connector:
            # a line to add to the connector
            load(connector, open(connector, encoding="utf-8").read() + body)
        else:
            print(f"✗ a block that is no file and follows no connector:\n{body}")
        played += 1
        continue
    if language not in ("sql", "bash"):
        print(f"✗ a block of {language!r} is not played")
        continue
    run = psql if language == "sql" else shell
    played += 1
    if expected is None:
        done = run(body)
        if done.returncode:
            print(f"✗ {body}{done.stderr}")
        continue
    compared += 1
    end = time.time() + 20
    while True:
        done = run(body)
        if done.returncode == 0 and plain(done.stdout) == plain(expected):
            print(f"✓ {body.strip()}")
            break
        if time.time() > end:
            print(f"✗ {body.strip()}\n  the page prints\n{expected}  and the answer is\n{done.stdout}{done.stderr}")
            break
        time.sleep(0.2)
fences = len(re.findall(r"^```text$", book, re.M))
if compared and compared == fences:
    print(f"✓ all {compared} text blocks of the page are compared, {played} blocks played")
else:
    print(f"✗ {compared} blocks compared of {fences} text blocks in the page")
PY
}
