# A protected deployment

[`examples/protected`](https://github.com/cpoder/vejas/tree/master/examples/protected)
is a folder to copy: Caddy in front with TLS, the runtime confined, and a bus
with a password and encryption. The script `e2e/protected.sh` starts those files
on each change of the repository and checks what this page says they do.

It needs Docker with Compose, a name that points at the machine, and ports 80
and 443 open to it. It runs Vejas 0.10.0 or later. 0.10.0 is the first version
that knows `VEJAS_READ_TOKEN`: an older one ignores it, and the reads are open.

On one machine of a plant or an office, where no proxy stands, the runtime can
serve TLS itself: see [Without a proxy](#without-a-proxy).

## What it protects from, and what it does not

| It does | It does not |
|---|---|
| encrypt what goes between a client and the site | encrypt what goes between the containers of the machine |
| ask a credential for each read and each write | know users or roles: a credential is a shared value |
| keep the panel, the reads, the writes and `/mcp` to the addresses you list | limit how often one address asks |
| keep the bus off the network, behind a password | protect from who administers the machine, who reads `.env` |
| encrypt what the bus writes on its disk | back anything up |
| run the runtime as its own user; keep the three containers from writing their image; leave them no capability, but Caddy the one that binds 80 and 443 | run Caddy and the bus as another user than root; confine what a flow sends out to the network |
| | check who posts a webhook, until a connector has a `SIGNATURE` |

## Start it

From a clone of the repository, for the name `vejas.example.com`:

```bash
cp -r examples/protected ~/vejas && cd ~/vejas
install -m 600 .env.example .env
sed -i "s/^VEJAS_SITE=.*/VEJAS_SITE=vejas.example.com/; s/^BUS_USER=.*/BUS_USER=vejas/" .env
for n in VEJAS_TOKEN VEJAS_READ_TOKEN BUS_PASSWORD BUS_KEY; do sed -i "s/^$n=.*/$n=k$(openssl rand -hex 32)/" .env; done
docker compose up -d --wait
```

The `k` in front of each value matters for the bus: it reads a value from the
environment as a number when it can, and random hex sometimes looks like one.

A start with a value missing stops and names it. Caddy asks for the certificate
of a public name by itself. For a name on a private network, set
`VEJAS_TLS=tls internal` in `.env`: Caddy then signs with an authority of its
own, whose certificate your clients need:

```bash
docker compose cp caddy:/data/caddy/pki/authorities/local/root.crt .
```

Keep a copy of `.env` away from the machine's disk. The bus's data is encrypted
with `BUS_KEY` and cannot be read without it.

### List your addresses

From the start, the panel, the reads, the writes and `/mcp` answer 404 to every
address. Put yours in `.env`, separated by spaces, and start again:

```bash
VEJAS_ADMIN_ADDRESSES=203.0.113.7 198.51.100.0/24
```

```bash
docker compose up -d --wait
```

The address to list is the one Caddy sees. Its log gives it for each request:

```bash
docker compose logs caddy | grep -o '"remote_ip":"[^"]*"' | sort -u
```

If it is an address of a Docker network, do not list it: every client that comes
the same way has it. The ports are published on IPv4 only, since Docker can hand
an IPv6 client over under such an address.

## See that each protection holds

Run these from the folder, with:

```bash
SITE=https://vejas.example.com
READ=$(sed -n 's/^VEJAS_READ_TOKEN=//p' .env)
WRITE=$(sed -n 's/^VEJAS_TOKEN=//p' .env)
```

### The network

HTTP is redirected to HTTPS. This answers `308`:

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://vejas.example.com/
```

Only Caddy publishes ports: the only lines with `->` are its own.

```bash
docker compose ps --format '{{.Service}} {{.Ports}}'
```

The bus is on a network of its own, with no route out. From Caddy's network
nothing answers on its port; this prints `no answer`:

```bash
docker compose exec -T caddy nc -w 3 "$(docker compose exec -T nats hostname -i)" 4222 </dev/null || echo "no answer"
```

The bus refuses a client without the password, with
`-ERR 'Authorization Violation'`:

```bash
docker compose exec -T vejas bash -c 'exec 3<>/dev/tcp/nats/4222; head -n1 <&3 >/dev/null; printf "CONNECT {}\r\nPING\r\n" >&3; timeout 5 head -n1 <&3'
```

### What is open to every address

`/healthz`, the [API flows](expose-an-api.md) under `/api/`, and `/ingest/`.
The health check needs no token and answers `200`:

```bash
curl -s -o /dev/null -w '%{http_code}\n' $SITE/healthz
```

An API flow asks for the read token: `401` without it, `200` with it.
The read token opens the API flows and, from a listed address, the reads too,
so give it only to clients that may have both. To give each client of the API a
key of its own, for its own routes only, see
[who may call](expose-an-api.md#who-may-call).

```bash
curl -s -o /dev/null -w '%{http_code}\n' $SITE/api/status
curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $READ" $SITE/api/status
```

A webhook is taken with `202`, and the flow `flows/orders.vjs` runs on it:

```bash
curl -s -o /dev/null -w '%{http_code}\n' -d '{"id":"o1","email":"a@example.test"}' $SITE/ingest/shop.orders
```

Anyone who reaches the site can post there. `ALLOW = ["shop"]` in
`connectors/http_in.vjs` keeps them to the subjects under `shop`: another suffix
answers `403` and nothing of it is on the bus. List the suffixes of your own
webhooks there.

```bash
curl -s -o /dev/null -w '%{http_code}\n' -d '{}' $SITE/ingest/billing.orders
```

To check who posts, give the connector the sender's `SIGNATURE`
([settings of `http-in`](../concepts/connectors.md#http-in)).

### What only a listed address reaches

From an address that is not listed, the panel's page and the writes answer
`404`, with `VEJAS_TOKEN` too:

```bash
curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $WRITE" $SITE/
curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $WRITE" -X POST $SITE/reload
```

So does a path that only begins with `/api/`:

```bash
curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $WRITE" --path-as-is $SITE/api/../topology
```

From a listed address, a read answers `401` without a token and `200` with the
read token:

```bash
curl -s -o /dev/null -w '%{http_code}\n' $SITE/topology
curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $READ" $SITE/topology
```

A write answers `401` with the read token and `200` with `VEJAS_TOKEN`:

```bash
curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $READ" -X POST $SITE/reload
curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer $WRITE" -X POST $SITE/reload
```

The webhook you posted is in the trace record:

```bash
curl -s -H "Authorization: Bearer $READ" "$SITE/traces?search=vx.erp.orders"
```

### The containers' processes

The runtime runs as the user 10001, with no capability and no way to gain one
(`Uid: 10001`, `CapEff` and `CapBnd` all zeros, `NoNewPrivs: 1`):

```bash
docker compose exec -T vejas bash -c 'for p in /proc/[0-9]*; do grep -qx "Name:.vejas-runtime" $p/status && grep -E "^(Uid|CapEff|CapBnd|NoNewPrivs):" $p/status; done'
```

It cannot write in its image (`Read-only file system`). `/tmp` is in memory and
is the one folder it writes.

```bash
docker compose exec -T vejas touch /usr/x
```

It holds 1 GiB of memory and 1024 processes and threads at most
(`1073741824 1024`):

```bash
docker inspect -f '{{.HostConfig.Memory}} {{.HostConfig.PidsLimit}}' "$(docker compose ps -q vejas)"
```

Caddy and the bus cannot write their image either: the bus writes its volume
`/data`, Caddy `/data` and `/config`. The bus holds no capability and Caddy only
the one that binds 80 and 443 (`CapEff`, all zeros for `nats`, `...0400` for
`caddy`):

```bash
for s in nats caddy; do docker compose exec -T $s grep CapEff /proc/1/status; docker compose exec -T $s touch /usr/x; done
```

### The disk and the logs

A word of a message is in no file of the bus. After the webhook above, this
prints `not found`:

```bash
docker compose exec -T nats grep -ril a@example.test /data || echo "not found"
```

The tokens, the password and the key are not in the logs. This prints `0`:

```bash
docker compose logs | grep -cF -e "$READ" -e "$WRITE" -e "$(sed -n 's/^BUS_PASSWORD=//p' .env)" -e "$(sed -n 's/^BUS_KEY=//p' .env)"
```

Caddy logs each request without its headers, which carry the credentials.

### A restart

What the bus holds stays through `docker compose down`: the search of the trace
record gives the webhook again. `down -v` removes it.

```bash
docker compose down
docker compose up -d --wait
```

## Renew a token

Put a new value and start again. The old one is then refused.

```bash
for n in VEJAS_TOKEN VEJAS_READ_TOKEN BUS_PASSWORD; do sed -i "s/^$n=.*/$n=k$(openssl rand -hex 32)/" .env; done
docker compose up -d --wait
```

Leave `BUS_KEY` as it is: the data on the disk is read with it.

## Folders the runtime writes in

`flows/` and `connectors/` are mounted read-only: deploy them from git. When the
panel or an agent writes in them, remove the `:ro` of those lines in
`docker-compose.yml` and give the folders to the runtime's user:

```bash
sudo chown -R 10001:10001 flows connectors
```

`services/` and `packages/` are not mounted: add them the same way.

For a [secrets file](../concepts/secrets.md), put it in a folder of its own,
mode 600, given to the user 10001, and mount the folder with a file
`docker-compose.override.yml`:

```yaml
services:
  vejas:
    environment:
      VEJAS_SECRETS_FILE: /secrets/secrets.json
    volumes:
      - ./secrets:/secrets:ro
```

The runtime reads it. To let it set secrets, remove the `:ro`.

## A bus on another machine

Give `NATS_URL` with `tls://` and the runtime asks the bus for TLS and checks
its certificate against the name in the URL. For an authority of your own, mount
its certificate and name the file in `SSL_CERT_FILE`.

## Left to you

- Users and roles: a proxy that knows them, in front
  ([governed mode](governed-mode.md) separates who proposes from who approves).
- Limits for each client: see [a public demo](public-demo.md).
- Backups of `.env`, of the volume `bus` and of your folders.
- The machine: its updates, its firewall, who logs in.
- Updates: the versions of the three images are in `docker-compose.yml`.

## Without a proxy

The runtime serves TLS itself from two files:

| Setting | The file |
|---|---|
| `VEJAS_TLS_CERT_FILE` | a certificate chain in PEM, the server's own certificate first |
| `VEJAS_TLS_KEY_FILE` | its private key in PEM, not encrypted |

With them, the port of the panel, the API and `/mcp` speaks TLS 1.2 and 1.3 and
nothing else. A request in clear is answered `400`. For a public address, keep
the folder above: Caddy gets the certificate and renews it by itself.

### A certificate of your own authority

Take the two files from the authority of your organisation when there is one.
Otherwise make an authority and a certificate with OpenSSL 3, in a folder where
the runtime will start. Put the machine's name in the place of
`vejas.internal`.

```bash
mkdir tls
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 3650 \
  -subj "/CN=Vejas authority" -keyout tls/ca-key.pem -out tls/ca.pem \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign
openssl req -x509 -CA tls/ca.pem -CAkey tls/ca-key.pem -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc \
  -days 397 -subj "/CN=vejas.internal" -keyout tls/key.pem -out tls/cert.pem \
  -addext basicConstraints=critical,CA:FALSE -addext extendedKeyUsage=serverAuth \
  -addext subjectAltName=DNS:vejas.internal,DNS:localhost,IP:127.0.0.1
```

Who holds `tls/ca-key.pem` can make certificates that your clients trust: keep
it away from the machine. The runtime does not read it.

### Start it

With a bus running, as in [install](../getting-started/install.md#from-source):

```bash
export VEJAS_TLS_CERT_FILE=$PWD/tls/cert.pem VEJAS_TLS_KEY_FILE=$PWD/tls/key.pem
export VEJAS_TOKEN=$(openssl rand -hex 32) VEJAS_READ_TOKEN=$(openssl rand -hex 32)
export VEJAS_HTTP_ADDR=0.0.0.0:8686
vejas-runtime &
VEJAS=$!
```

The log says `panel + monitoring on https://0.0.0.0:8686`. A start with one of
the two files alone, a file that cannot be read or a pair that does not match
stops with a sentence that names the setting and the file.

### What a client needs

A client trusts your authority: it is given `ca.pem`. In the same shell, so
that the two tokens are there (from another machine, put the machine's name in
the place of `localhost`):

```bash
curl --cacert tls/ca.pem https://localhost:8686/healthz
curl --cacert tls/ca.pem -H "Authorization: Bearer $VEJAS_READ_TOKEN" https://localhost:8686/topology
```

For the panel, add `ca.pem` to the authorities that the browser or the system
trusts. A client built on Node.js, as many MCP clients are, reads it from
`NODE_EXTRA_CA_CERTS`. The address of `/mcp` is `https://<name>:8686/mcp`.

### Ask each client for a certificate

With `VEJAS_TLS_CLIENT_CA_FILE`, one or more authorities in PEM, every client
presents a certificate that one of them signed, or the handshake ends. That
includes a health probe. It says who may connect, not who they are: the tokens
stay as they are.

An authority for the clients, and one client:

```bash
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 3650 \
  -subj "/CN=Vejas clients" -keyout tls/client-ca-key.pem -out tls/client-ca.pem \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign
openssl req -x509 -CA tls/client-ca.pem -CAkey tls/client-ca-key.pem -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc \
  -days 397 -subj "/CN=a client" -keyout tls/client-key.pem -out tls/client.pem \
  -addext basicConstraints=critical,CA:FALSE -addext extendedKeyUsage=clientAuth
```

Start the runtime again with the authority:

```bash
kill $VEJAS; wait $VEJAS
export VEJAS_TLS_CLIENT_CA_FILE=$PWD/tls/client-ca.pem
vejas-runtime &
VEJAS=$!
```

```bash
curl --cacert tls/ca.pem --cert tls/client.pem --key tls/client-key.pem https://localhost:8686/healthz
```

Without `--cert`, `curl` fails and the runtime's log says that it refused a
client for its certificate, one line a minute at most.

### Renew a certificate

Write the new certificate and its key over the two files. Here, for the server:

```bash
openssl req -x509 -CA tls/ca.pem -CAkey tls/ca-key.pem -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc \
  -days 397 -subj "/CN=vejas.internal" -keyout tls/key.pem -out tls/cert.pem \
  -addext basicConstraints=critical,CA:FALSE -addext extendedKeyUsage=serverAuth \
  -addext subjectAltName=DNS:vejas.internal,DNS:localhost,IP:127.0.0.1
```

The runtime reads them again once a minute and at `POST /reload`, with no
restart. New connections get the new certificate and open ones keep theirs.
While the two files are not a pair, the former one stays.

The file of the clients' authorities is read the same way. When it changes,
connections that are already open are held to it too: one that is answering
gives its answer whole and closes, and the next request on one that waits is
answered `421 Misdirected Request` and it closes. The client opens a new
connection, which is checked against the new authorities.

```bash
curl --cacert tls/ca.pem --cert tls/client.pem --key tls/client-key.pem \
  -H "Authorization: Bearer $VEJAS_TOKEN" -X POST https://localhost:8686/reload
```

The log then says `TLS: a new certificate is served`.

The log also says when the certificate served ends within 14 days and within
the last fifth of its life, when it has ended and when it has not begun: at the
start, when a new pair is taken and once a day. `/metrics` gives its end as
`vejas_tls_certificate_end_timestamp_seconds`
([an alert on it](observability.md#health-and-failures)). This is the server's
own certificate: the dates of your authorities and of your clients'
certificates are yours to follow. To read the date in a file:

```bash
openssl x509 -noout -enddate -in tls/cert.pem
```

### The ports of `http-in` stay in clear

A [`http-in`](../concepts/connectors.md#http-in) source listens on its own
`PORT` (8787 unless set), on every IPv4 address of the machine, and speaks
HTTP in clear. What a sender posts there, its headers included, can be read on the way.
A `SIGNATURE` says who sent a message and does not hide it. Let the machine's
firewall open that port to the networks you trust only, or keep it closed from
outside and put a proxy with TLS in front of it.

### What it does not do

- No ACME: a certificate comes from your authority, from a tool such as
  `certbot` or from a proxy.
- No second port in clear and no redirect.
- No HTTP/2.
- No revocation lists: for a certificate that must no longer be taken, change
  the authority. A client's certificate is looked at when a connection opens, so
  one that ends meanwhile is served until its connection closes.
