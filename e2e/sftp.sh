#!/bin/bash
# Files on an SFTP server: file-poll and file-out as the section "On an SFTP
# server" of docs/book/src/guides/files.md says, with a real bus, the machine's
# own ssh and two servers of OpenSSH.
#
#   BIN=path/to/vejas-runtime e2e/sftp.sh     (core/target/debug by default)
#   VEJAS_IMAGE=vejas:ci e2e/sftp.sh          the two connectors of the page from
#     this image alone, run as the protected deployment runs it; it needs no
#     nats-server and no nats CLI
#
# It needs docker, nats-server, the nats CLI, curl, python3 and OpenSSH's
# client, and binds NATS_PORT (28431), HTTP_PORT (28432), and the ports of the
# servers, PASSWORD_PORT (28433) and KEY_PORT (28434); NOWHERE_PORT (28435) must
# have nothing listening. It builds two images from Debian's and starts a
# container of each, which it removes: vejas-sftp-bookworm, OpenSSH 9.2, where a
# password opens a folder that is all the user sees (internal-sftp in a
# chroot), and vejas-sftp-trixie, OpenSSH 10.0, where a key with a passphrase
# opens the user's own folder (sftp-server, on a port that is not 22).
# What it shows:
#   - a file of 3 MB goes in three parts, which together are the file;
#   - the two connectors of the page, read from it, take a file from a server
#     and write one on the other;
#   - without HOST_KEY the connector test shows the keys of the server, with the
#     SHA256 that the command of the page gives there;
#   - each reason of the page's table is said as the page prints it;
#   - files that go on coming through another program in the place of the one that
#     runs, a server that is killed, a session that is killed and a kill -9 of the
#     runtime are one message each, and all are put away whole;
#   - a password that is changed on the server, then in the secret store, is
#     the next one that the connector gives;
#   - file-out holds its messages while the server is away, then writes them;
#   - a server that stops answering is left, and the next turn goes on;
#   - no secret is an argument or a variable of any program that the runtime
#     starts, nor in the log, in what the bus keeps or in the temporary folder,
#     and no program of a login is left.
set -euo pipefail
cd "$(dirname "$0")/.."
. e2e/lib.sh

BIN="${BIN:-$PWD/core/target/debug/vejas-runtime}"; IMAGE="${VEJAS_IMAGE:-}"
[ -n "$IMAGE" ] || [ -x "$BIN" ] || { echo "build first" >&2; exit 1; }
NP_PORT="${NATS_PORT:-28431}"; HP="${HTTP_PORT:-28432}"
PP="${PASSWORD_PORT:-28433}"; KP="${KEY_PORT:-28434}"; NOWHERE="${NOWHERE_PORT:-28435}"
NURL=nats://127.0.0.1:$NP_PORT; H=http://127.0.0.1:$HP
PAGE=docs/book/src/guides/files.md
ports_free "$NP_PORT" "$HP" "$PP" "$KP" "$NOWHERE" || exit 1

S=$(mktemp -d); R=$S/root; B=$S/bookworm; T=$S/trixie
mkdir -p "$R/connectors" "$S"/{bus,page,tmp,keys} "$B"/{in,out,stock} "$T/out"
RT=""; NP=""; DEAF=""; WRITER=""; fail=0
ok(){ echo "✓ $1"; }
ko(){ echo "✗ $1"; fail=1; }
cleanup(){
  kill $RT $NP $DEAF $WRITER 2>/dev/null || true
  wait $RT $NP $DEAF $WRITER 2>/dev/null || true
  docker rm -f vejas-sftp-bookworm vejas-sftp-trixie vejas-sftp-runtime vejas-sftp-bus > /dev/null 2>&1 || true
  rm -rf "$S"
}
trap cleanup EXIT

# wait_for SECONDS CMD...: until CMD succeeds, or SECONDS have passed
wait_for(){
  local until=$(($(now_ms) + $1 * 1000)); shift
  while ! "$@" > /dev/null 2>&1; do
    [ "$(now_ms)" -lt "$until" ] || return 1
    sleep 0.2
  done
}
count(){ nats -s $NURL stream subjects VEJAS --json 2>/dev/null \
  | python3 -c 'import json,sys; print((json.load(sys.stdin) or {}).get(sys.argv[1], 0))' "$1"; }
counts(){ [ "$(count "$1")" = "$2" ]; }
there(){ [ -e "$1" ]; }
logged(){ matches -F -- "$1" < "$S/rt.log"; }
printed(){ matches -F -- "$1" < "$PAGE" || ko "the page does not say: $1"; }
pub(){ nats -s $NURL pub "$1" "$2" > /dev/null 2>&1; }

# ---- the two servers ----------------------------------------------------

# a password that a shell, a URL or a format would read as something else. No
# secret is given to a program but by its input, from here on
PASSWORD="o'k \"é\" %h \$HOME \\ $(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')"
PHRASE="a phrase & $(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')"
LATER="another one $(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')"
ssh-keygen -q -t ed25519 -N "$PHRASE" -C partner -f "$S/partner_key"
cp "$S/partner_key.pub" "$S/keys/partner"
ssh-keygen -q -t ed25519 -N '' -C other -f "$S/other_key"

image(){ # NAME RELEASE, the steps of its own on the input
  { printf 'FROM debian:%s-slim\n' "$2"
    printf 'RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends openssh-server && rm -rf /var/lib/apt/lists/* && mkdir -p /run/sshd\n'
    # the files that come from here are the user's, and so are those it writes
    printf 'RUN useradd -u %s -M -d /home/partner -s /bin/sh partner && usermod -p "*" partner\n' "$(id -u)"
    cat
    printf 'CMD ["/usr/sbin/sshd", "-D", "-e"]\n'
  } | docker build -q -t "$1" - > /dev/null
}
echo "── two servers of OpenSSH"
image vejas-sftp-bookworm bookworm <<'EOF'
RUN mkdir -p /srv/partner && printf '%s\n' 'Port 22' 'PasswordAuthentication yes' 'KbdInteractiveAuthentication no' 'UsePAM no' 'Subsystem sftp internal-sftp' \
  'Match User partner' '  ChrootDirectory /srv/partner' '  ForceCommand internal-sftp' > /etc/ssh/sshd_config
EOF
# a session that is killed counts there as one that the client broke
image vejas-sftp-trixie trixie <<'EOF'
RUN mkdir -p /home/partner && chown partner /home/partner && printf '%s\n' 'Port 2222' 'PasswordAuthentication no' 'KbdInteractiveAuthentication no' 'UsePAM no' \
  'PerSourcePenalties no' 'StrictModes no' 'AuthorizedKeysFile /etc/ssh/keys/%u' 'Subsystem sftp /usr/lib/openssh/sftp-server' > /etc/ssh/sshd_config
EOF
docker run -d --name vejas-sftp-bookworm -p "127.0.0.1:$PP:22" -v "$B/in:/srv/partner/in" -v "$B/out:/srv/partner/out" -v "$B/stock:/srv/partner/stock" vejas-sftp-bookworm > /dev/null
docker run -d --name vejas-sftp-trixie -p "127.0.0.1:$KP:2222" -v "$S/keys:/etc/ssh/keys:ro" -v "$T/out:/home/partner/out" vejas-sftp-trixie > /dev/null
printf 'partner:%s\n' "$PASSWORD" | docker exec -i vejas-sftp-bookworm chpasswd
answers(){ ssh-keyscan -T 2 -p "$1" 127.0.0.1 2> /dev/null | matches ssh-ed25519; }
wait_for 30 answers "$PP" && wait_for 30 answers "$KP" || { echo "a server does not start" >&2; exit 1; }
host_key(){ docker exec "$1" cat /etc/ssh/ssh_host_ed25519_key.pub | cut -d' ' -f1,2; }
PASSWORD_KEY=$(host_key vejas-sftp-bookworm); KEY_KEY=$(host_key vejas-sftp-trixie)
for server in bookworm trixie; do docker exec "vejas-sftp-$server" dpkg-query -W -f "  $server: openssh-server \${Version}\n" openssh-server; done

# ---- the declarations, read from the page -------------------------------

python3 - "$PAGE" "$S/page" <<'EOF'
import re, sys
page, out = open(sys.argv[1]).read(), sys.argv[2]
for block in re.findall(r'^```\n(# connector: (?:\w+)\n.*?)^```$', page, re.M | re.S):
    open(f"{out}/{re.match('# connector: (.*)', block)[1]}", 'w').write(block)
EOF
# declare NAME KEY [LINE...]: that of the page, with the key of a server
declare_connector(){
  local name=$1 key=$2; shift 2
  { sed -e "s#files.example.com:2222#127.0.0.1:$KP#; s#files.example.com#127.0.0.1:$PP#" -e "s#^HOST_KEY = .*#HOST_KEY = \"$key\"#" "$S/page/$name"
    printf 'TIMEOUT_MS = 6000\n'; [ $# = 0 ] || printf '%s\n' "$@"; } > "$R/connectors/$name.vjs"
}
quick=('INTERVAL_SECS = 1' 'SETTLE_SECS = 0')
# the connector of "Larger than a message" (its stock_in), on the server that a password opens
{ sed -e "s#^URL = .*#URL = \"sftp://127.0.0.1:$PP/stock\"#" "$S/page/stock_in"
  printf 'USERNAME = "partner"\nPASSWORD = secret("partner/password")\nHOST_KEY = "%s"\nTIMEOUT_MS = 6000\n' "$PASSWORD_KEY"
  printf '%s\n' "${quick[@]}"; } > "$R/connectors/stock_in.vjs"
declare_connector partner_in "$PASSWORD_KEY" "${quick[@]}"
declare_connector partner_out "$KEY_KEY"
# the same login, for what the page says in words: LINE... after the URL
connector(){ # NAME URL KEY PASSWORD-LINES LINE...
  local name=$1 url=$2 key=$3; shift 3
  { printf 'driver "file-poll"\nURL = "%s"\nUSERNAME = "partner"\n' "$url"
    [ -z "$key" ] || printf 'HOST_KEY = "%s"\n' "$key"
    printf 'SUBJECT = "vx.tried"\nBODY = "text"\nAFTER = "done"\nTIMEOUT_MS = 6000\n'; printf '%s\n' "$@"; } > "$R/connectors/$name.vjs"
}

# ---- the bus and the runtime --------------------------------------------

printf '%s' "$PASSWORD" > "$S/password"; printf '%s' "$PHRASE" > "$S/phrase"; printf '%s' "$LATER" > "$S/later"
# the file of the secret store, with the password that is in FILE
store(){
  python3 - "$S" "$1" > "$S/written.json" <<'EOF'
import json, sys
read = lambda name: open(f"{sys.argv[1]}/{name}").read()
print(json.dumps({"partner/password": read(sys.argv[2]), "partner/key": read("partner_key"), "partner/passphrase": read("phrase"), "partner/wrong": "a wrong one", "partner/other": read("other_key")}))
EOF
  mv "$S/written.json" "$S/secrets.json"
}
store password
healthy(){ curl -sf -o /dev/null -m 2 $H/healthz; }
# what the connector test answers of NAME
tried(){ curl -s -m 60 -X POST -d "{\"file\": \"connectors/$1.vjs\"}" $H/connectors/test \
  | python3 -c 'import json,sys; a = json.load(sys.stdin); print("yes" if a["ok"] else "no", a["detail"])'; }
opens(){ # NAME ANSWER WHAT
  local got; got=$(tried "$1")
  [ "$got" = "yes $2" ] && ok "$3" || ko "$1: $got"
}

if [ -n "$IMAGE" ]; then
  echo "── the two connectors of the page, from the image"
  chmod 755 "$S"; chmod 644 "$S/secrets.json"
  docker run -d --name vejas-sftp-bus --network host nats:2.14-alpine -js -a 127.0.0.1 -p "$NP_PORT" > /dev/null
  # as examples/protected/docker-compose.yml has it
  docker run -d --name vejas-sftp-runtime --network host --init --user 10001:10001 --read-only --tmpfs /tmp --cap-drop ALL \
    --security-opt no-new-privileges:true -v "$R:/workspace:ro" -v "$S/secrets.json:/secrets/secrets.json:ro" \
    -e NATS_URL=$NURL -e VEJAS_ROOT=/workspace -e VEJAS_HTTP_ADDR=127.0.0.1:$HP -e VEJAS_SECRETS_FILE=/secrets/secrets.json "$IMAGE" > /dev/null
  wait_for 60 healthy || { echo "✗ the runtime does not start"; docker logs vejas-sftp-runtime 2>&1 | tail -30; exit 1; }
  opens partner_in '0 files of the folder match "*" · the folder can be written' "the password opens the one"
  opens partner_out 'the folder can be written' "the key opens the other"
  printf 'id,amount\nA-1,40\n' > "$B/in/orders.csv"
  wait_for 30 there "$B/in/done/orders.csv" && ok "a file is taken and put away" || ko "the file is not taken"
  [ $fail = 0 ] && echo "THE IMAGE REACHES AN SFTP SERVER" || { echo FAILED; docker logs vejas-sftp-runtime 2>&1 | tail -40; }
  exit $fail
fi

# each program that the runtime starts by its name is this one, which writes down
# all that it was given and becomes the program of that name. Its output is not
# its own: that of the program that waits is a file that ssh reads
mkdir "$S"/{programs,started}
cat > "$S/programs/.any" <<EOF
#!/bin/bash
name=\${0##*/}
/bin/cat /proc/\$\$/cmdline /proc/\$\$/environ >> "$S/started/\$\$"; echo "\$name" >> "$S/names"
exec -a "\$name" "\$(PATH='$PATH'; type -P "\$name")" "\$@"
EOF
chmod 755 "$S/programs/.any"
python3 - "$PATH" "$S/programs" <<'EOF'
import os, sys
for folder in filter(os.path.isdir, sys.argv[1].split(":")):
    for name in os.listdir(folder):
        if not os.path.lexists(f"{sys.argv[2]}/{name}"):
            os.symlink(".any", f"{sys.argv[2]}/{name}")
EOF

nats-server -js -sd "$S/bus" -a 127.0.0.1 -p "$NP_PORT" >> "$S/nats.log" 2>&1 & NP=$!
wait_for 20 nats -s $NURL server check connection || { echo "no bus" >&2; exit 1; }
start(){ # [PATH]
  env PATH="${1:-$S/programs}" TMPDIR="$S/tmp" NATS_URL=$NURL VEJAS_ROOT="$R" VEJAS_HTTP_ADDR=127.0.0.1:$HP VEJAS_SECRETS_FILE="$S/secrets.json" \
    "$S/vejas-runtime" >> "$S/rt.log" 2>&1 & RT=$!
  wait_for 30 healthy || { echo "✗ the runtime does not start"; tail -30 "$S/rt.log"; exit 1; }
}
stop(){ kill "$RT"; wait "$RT" 2>/dev/null || true; RT=""; }
# as an upgrade does it: another file under the name of the one that runs
installed(){ cp "$BIN" "$S/next" && mv "$S/next" "$S/vejas-runtime"; }
installed
# the page prints TEXT, and the test of NAME says it, once SED has put the
# server of this script in place of the page's
says(){ # NAME TEXT [SED]
  local text got
  printed "$2"; text=$(sed "${3:-s#a#a#}" <<< "$2"); got=$(tried "$1")
  matches -F -- "$text" <<< "$got" && ok "said: $2" || ko "$1 should say: $text, and says: $got"
}

echo "── why a server cannot be reached"
# a connector that is only tried stands beside those that run, out of the load
mkdir -p "$S/none"; ln -s "$(command -v sleep)" "$S/none/sleep"
secret='PASSWORD = secret("partner/password")'
start "$S/none"
says partner_in 'ssh is not installed on this machine: it comes with the package openssh-client'
stop
start
tried_only(){ connector "$@"; }
tried_only t_name sftp://no-such-host.invalid/in "$PASSWORD_KEY" "$secret"
tried_only t_refused "sftp://127.0.0.1:$NOWHERE/in" "$PASSWORD_KEY" "$secret"
tried_only t_password "sftp://127.0.0.1:$PP/in" "$PASSWORD_KEY" 'PASSWORD = secret("partner/wrong")'
tried_only t_key "sftp://127.0.0.1:$PP/in" "$KEY_KEY" "$secret"
tried_only t_folder "sftp://127.0.0.1:$PP/elsewhere" "$PASSWORD_KEY" "$secret"
tried_only t_phrase "sftp://127.0.0.1:$KP/~/out" "$KEY_KEY" 'KEY = secret("partner/key")' 'KEY_PASSWORD = secret("partner/wrong")'
tried_only t_other "sftp://127.0.0.1:$KP/~/out" "$KEY_KEY" 'KEY = secret("partner/other")'
tried_only t_none "sftp://127.0.0.1:$PP/in" "" "$secret"
here="s#files.example.com port 22#127.0.0.1 port $NOWHERE#; s#files.example.com#127.0.0.1#"
says t_name 'ssh: Could not resolve hostname files.example.com: Name or service not known' 's#files.example.com#no-such-host.invalid#'
says t_refused 'ssh: connect to host files.example.com port 22: Connection refused' "$here"
# a server whose queue is full takes no connection, and does not say so
python3 - "$NOWHERE" "$S/deaf" <<'EOF' &
import socket, sys, time
at = ("127.0.0.1", int(sys.argv[1]))
full = socket.create_server(at, backlog=0)
waits = [socket.socket() for _ in range(4)]
for one in waits:
    one.setblocking(False)
    one.connect_ex(at)
open(sys.argv[2], "w").close()
time.sleep(600)
EOF
DEAF=$!
wait_for 10 there "$S/deaf"
says t_refused 'ssh: connect to host files.example.com port 22: Connection timed out' "$here"
kill "$DEAF"; wait "$DEAF" 2>/dev/null || true; DEAF=""
says t_password 'the server refuses the login: partner@files.example.com: Permission denied (publickey,password).' "$here"
says t_folder 'No such file'
got=$(tried t_other)
[ "${got#*cannot be read: }" = 'the server refuses the login: partner@127.0.0.1: Permission denied (publickey).' ] && ok "a key that the server does not know is refused" || ko "another key: $got"
got=$(tried t_phrase)
matches -F 'Check KEY_PASSWORD too' <<< "$got" && ok "a wrong passphrase is thought of" || ko "a wrong passphrase: $got"

echo "── the key of the server"
# the command of the page, on the server
command=$(grep -m 1 '^ssh-keygen -l' "$PAGE")
print=$(docker exec vejas-sftp-bookworm $command | cut -d' ' -f2)
says t_key "$(grep -m 1 "^the server's key is not that of HOST_KEY" "$PAGE")" "s#SHA256:[A-Za-z0-9+/]*#$print#"
got=$(tried t_none)
matches -F "no HOST_KEY is needed. [127.0.0.1]:$PP shows the keys below. Ask the server's owner for the SHA256 of theirs: where one is the same, write that key as HOST_KEY · $PASSWORD_KEY is $print" <<< "$got" \
  && ok "the keys of the server are shown, each with the SHA256 that $command gives" || ko "without HOST_KEY: $got"
printed "HOST_KEY is needed. files.example.com shows the keys below. Ask the server's owner for the SHA256 of theirs: where one is the same, write that key as HOST_KEY · ssh-ed25519 AAAA… is SHA256:…"
rm "$R"/connectors/t_*.vjs

echo "── the two connectors of the page"
opens partner_in '0 files of the folder match "*" · the folder can be written' "the password opens the one"
opens partner_out 'the folder can be written' "the key opens the other"
printf 'id,amount\nA-1,40\n' > "$S/orders.csv"
cp "$S/orders.csv" "$B/in/orders.csv"
wait_for 30 there "$B/in/done/orders.csv" && counts vx.partner.file 1 && ok "a file is taken and put away" || ko "the file is not taken: $(tail -3 "$S/rt.log")"
# put back as it was, it is no new message
mv "$B/in/done/orders.csv" "$B/in/orders.csv"
printed 'it is not published twice'
wait_for 30 logged '"orders.csv" is on the bus already' && wait_for 30 there "$B/in/done/orders.csv" && counts vx.partner.file 1 \
  && ok "the same file, put back, is no new message" || ko "put back: $(count vx.partner.file) messages, $(tail -3 "$S/rt.log")"
pub vx.partner.out '{"name": "slip.txt", "body": "é\n"}'
wait_for 30 there "$T/out/slip.txt" && [ "$(cat "$T/out/slip.txt")" = é ] && ok "a file is written" || ko "the file is not written: $(tail -3 "$S/rt.log")"

echo "── a file larger than a message"
python3 -c 'print("id,amount"); [print(f"{n:0>997},1") for n in range(1, 3001)]' > "$S/stock.csv"
cp "$S/stock.csv" "$B/stock/.stock" && mv "$B/stock/.stock" "$B/stock/stock.csv"
wait_for 90 there "$B/stock/done/stock.csv" && ok "the large file is put away" || ko "the large file is not taken: $(tail -3 "$S/rt.log")"
logged '"stock.csv" is cut in 3 parts: 3000010 bytes' && logged '"stock.csv": its last part, 3, is stored' && counts vx.stock.file 3 \
  && ok "in three parts" || ko "$(count vx.stock.file) parts: $(grep stock.csv "$S/rt.log" | tail -3)"
# the records of the parts are those of the file
for seq in $(seq 1 "$(nats -s $NURL stream info VEJAS --json | python3 -c 'import json,sys; print(json.load(sys.stdin)["state"]["last_seq"])')"); do
  nats -s $NURL stream get VEJAS "$seq" --json 2>/dev/null
done | python3 -c 'import base64,json,sys
d = json.JSONDecoder(); text = sys.stdin.read().strip(); at = 0; parts = []
while at < len(text):
    m, at = d.raw_decode(text, at)
    while at < len(text) and text[at].isspace(): at += 1
    if m["subject"] == "vx.stock.file": parts.append(json.loads(base64.b64decode(m["data"])))
assert [(p["part"], p["last"], p["first_record"]) for p in parts] == [(1, False, 1), (2, False, 1001), (3, True, 2001)]
file = open(sys.argv[1]).read()
assert "".join(p["body"][len("id,amount\n"):] for p in parts) == file[len("id,amount\n"):]' "$S/stock.csv" \
  && ok "the parts together are the file" || ko "the parts are not the file"

echo "── files that go on coming, through an upgrade of the program and kills"
installed
ALL=150
# ten a second: whatever is stopped, the next ones need another session
for n in $(seq -w 1 $ALL); do printf 'file %s\n' "$n" > "$B/in/.f-$n" && mv "$B/in/.f-$n" "$B/in/f-$n"; sleep 0.1; done & WRITER=$!
taken(){ [ "$(find "$B/in/done" -name 'f-*' | wc -l)" -ge "$1" ]; }
wait_for 60 taken 15 || ko "nothing is taken"
docker kill vejas-sftp-bookworm > /dev/null; docker start vejas-sftp-bookworm > /dev/null
wait_for 60 taken 45 || ko "nothing is taken once the server is back"
# the sessions of this runtime, and nobody else's
sessions(){ ps -o pid=,comm= --ppid "$RT" | awk '$2 == "ssh" { print $1 }'; }
killed(){ kill -9 $(sessions); }
wait_for 10 killed || ko "no session to kill"
wait_for 60 taken 75 || ko "nothing is taken after a session was killed"
kill -9 "$RT"; wait "$RT" 2>/dev/null || true
start
wait "$WRITER"; WRITER=""
wait_for 60 taken $ALL && ok "all are put away" || ko "$(find "$B/in/done" -name 'f-*' | wc -l) of $ALL are put away"
counts vx.partner.file $((ALL + 1)) && ok "each is one message" || ko "$(count vx.partner.file) messages for $((ALL + 1)) files"
wrong=0; for n in $(seq -w 1 $ALL); do [ "$(cat "$B/in/done/f-$n" 2>/dev/null)" = "file $n" ] || wrong=$((wrong + 1)); done
[ $wrong = 0 ] && [ -z "$(ls "$B/in" -A | grep -v '^done$' || true)" ] && ok "each is whole, and nothing else is there" || ko "$wrong are wrong; in the folder: $(ls -A "$B/in")"

echo "── another password"
printf 'partner:%s\n' "$LATER" | docker exec -i vejas-sftp-bookworm chpasswd
cp "$S/orders.csv" "$B/in/after.csv"
wait_for 30 logged "[connector:partner_in] the folder sftp://127.0.0.1:$PP/in as partner cannot be read: the server refuses the login: " && ok "the server refuses the former one" || ko "nothing says that the login is refused"
store later
wait_for 30 there "$B/in/done/after.csv" && ok "the one that the store has now opens it" || ko "the file that came meanwhile is not taken: $(tail -3 "$S/rt.log")"

# the programs of a login: ssh, and the one that waits, whose input is a file
# without a name
left(){
  local at
  for at in $(grep -lxE 'ssh|sleep' /proc/[0-9]*/comm 2>/dev/null); do
    at=${at%/comm}
    case "$(readlink "$at/fd/0" 2>/dev/null)" in /memfd:*) tr '\0' ' ' < "$at/cmdline" ;; esac
    tr '\0' ' ' < "$at/cmdline" 2>/dev/null | grep -E "^ssh -F none .* -p ($PP|$KP|$NOWHERE) " || true
  done
}
none_left(){ [ -z "$(left)" ]; }

echo "── a server that is away"
docker kill vejas-sftp-trixie > /dev/null
for n in 1 2 3; do pub vx.partner.out "{\"name\": \"held-$n\", \"body\": \"$n\"}"; done
wait_for 60 logged 'held while its system is down' && ok "the messages are held" || ko "nothing says that they are held"
docker start vejas-sftp-trixie > /dev/null
written(){ [ "$(cat "$T"/out/held-* 2>/dev/null | tr -d '\n')" = 123 ]; }
wait_for 90 written && ok "they are written once it is back" || ko "written: $(ls "$T/out")"
printed 'the server gives no answer within 30s'; printed 'Connection timed out during banner exchange'
# its first process is the one that answers
docker kill -s STOP vejas-sftp-bookworm > /dev/null
silent(){ logged 'cannot be read: the server gives no answer within 6s' || logged 'cannot be read: Connection timed out during banner exchange'; }
wait_for 60 silent && ok "a server that is silent is left" || ko "nothing is said of a silent server"
# a runtime that is killed cannot end the program that waits: its time does
waits(){ left | matches '^sleep '; }
idle(){ ! waits; }
# at the beginning of a login, which takes two seconds here
wait_for 20 idle && wait_for 20 waits || true
kill -9 "$RT"; wait "$RT" 2>/dev/null || true
waits && ok "the runtime is killed in the middle of a login" || ko "no login was under way"
start
cp "$S/orders.csv" "$B/in/last.csv"
docker kill -s CONT vejas-sftp-bookworm > /dev/null
wait_for 60 there "$B/in/done/last.csv" && ok "the next turn goes on" || ko "the file that came meanwhile is not taken"

echo "── the secrets"
pub vx.partner.out '{"name": "../slip.txt", "body": "no"}'
letter(){ curl -s -m 5 $H/dlq | matches -F '../slip.txt'; }
wait_for 20 letter && ok "a message that is no file is a dead letter" || ko "no dead letter: $(curl -s -m 5 $H/dlq | cut -c1-300)"
stop
kill "$NP"; wait "$NP" 2>/dev/null || true; NP=""
wait_for 20 none_left && ok "no program of a login is left" || ko "left: $(left)"
# all that the bus keeps is in its files: the messages, the trace record, the
# dead letters
python3 - "$S" <<'EOF' && ok "no secret was an argument or a variable of a program, in $(grep -cx ssh "$S/names") logins, nor is one in the log or on the bus" || ko "a secret was given or written down"
import json, pathlib, sys
at = pathlib.Path(sys.argv[1])
secrets = [*((at / name).read_text() for name in ("password", "later", "phrase")), *(at / "partner_key").read_text().split("\n")[1:-2]]
forms = {form.encode() for secret in secrets for form in (secret, json.dumps(secret)[1:-1], json.dumps(secret, ensure_ascii=False)[1:-1])}
bad = False
# each place is read where something else of this script is found
for place, folder, known in (("the log", at / "rt.log", [b"connector:partner_in"]),
                             ("the bus", at / "bus", [b"A-1,40", b"vxtrace.", b"../slip.txt"]),
                             ("a program", at / "started", [b"\0-F\0none\0", b"\0SSH_ASKPASS=", b"sleep"])):
    files = [folder] if folder.is_file() else [file for file in folder.rglob("*") if file.is_file()]
    text = b"\n".join(file.read_bytes() for file in files)
    for secret in forms:
        if secret in text:
            bad = True
            print(f"  {place} has {secret[:3]}…")
    for other in known:
        if other not in text:
            bad = True
            print(f"  {place} does not have {other}")
sys.exit(bad)
EOF
[ -z "$(ls -A "$S/tmp")" ] && ok "the temporary folder is empty" || ko "in the temporary folder: $(ls -A "$S/tmp")"

[ $fail = 0 ] && echo "FILES ON AN SFTP SERVER ARE TAKEN AND WRITTEN AS THE GUIDE SAYS" || { echo "FAILED"; tail -40 "$S/rt.log"; }
exit $fail
