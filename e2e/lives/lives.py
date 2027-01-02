#!/usr/bin/env python3
"""Random lives of a Vejas cluster whose bus is in trouble, and what became of each message.

    lives.py <runtime> <first seed> <how many> [key=value ...]
    lives.py draws <first seed> <how many> [need=<word>] [more=1]

README.md, beside this file, says what is drawn, what is judged and how a seed is played again.
"""
import calendar, collections, http.client, http.server, json, os, random, re, shutil, signal, subprocess, sys, threading, time, zlib

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from bus import PORT as BUS_PORT, Bus, Late, Record

NATSD = os.environ.get('NATSD') or shutil.which('nats-server')
# in the network namespaces of a life, where no port is anybody else's
ROUTE_PORT, HTTP_PORT, HOOK_PORT, SYSTEM_PORT = 32961, 32962, 32963, 32970
ME = '10.77.0.100'                                   # the harness, and the system that the units call
HOSTS = {i: f'10.77.0.{i}' for i in (1, 2, 3)}       # the three machines
MB = 1000 * 1000

# ------------------------------------------------------------------------ the draws
DURATIONS = [2, 4, 7, 12, 20, 30, 40]
FLOWS, RULES = ['one', 'two', 'call'], ['pair', 'big']


def drawn(seed, need='', more=False):
    """The settings of a life and its troubles, from the seed alone.

    A trouble is written kind=what@at+duration, in seconds from the start of the troubles.
    need: draw again until the troubles contain this text. more: three or four troubles.
    """
    rng = random.Random(seed * 7919 + 11)
    settings = dict(inst=rng.choice([2, 3, 3]), ack=rng.choice([10, 10, 30]), url=rng.choice(['own', 'all']),
                    traces=rng.choice(['off', 'off', 'on']), pair=rng.choice(['ops', 'out']), big=rng.choice(['ops', 'out']),
                    ttl=rng.choice([5, 10]), slow=rng.choice([0, 0, 1]))
    while True:
        troubles, servers = [], []
        count = rng.choice([1, 2, 2, 3, 3, 4]) if not more else rng.choice([3, 4, 4])
        for position in range(count):
            at, duration = rng.randint(0, 12), rng.choice(DURATIONS)
            family = (rng.choice(['fill'] * 5 + ['server'] * 4 + ['inst'] * 3 + ['unit'] * 3 + ['person'] * 2) if position
                      else rng.choice(['fill'] * 3 + ['server'] * 2))
            if family == 'fill':
                what = rng.choice(['VEJAS/purge', 'VEJAS/purge', 'VEJAS/age', 'VEJAS/raise', 'OPS/purge', 'OPS/purge',
                                   'OPS/age', 'OPS/raise', 'DLQ/purge', 'store'])
                if what == 'store':
                    troubles.append(f'store={rng.choice([1, 2, 3, 3, "all"])}@{at}+{max(duration, 7)}')
                else:
                    troubles.append(f'fill={what}@{at}+{duration}')
            elif family == 'server':
                free = [i for i in (1, 2, 3) if i not in servers]
                if len(free) < 2:          # two servers at most are struck in a life
                    continue
                servers.append(rng.choice(free))
                troubles.append(f'{rng.choice(["kill", "freeze", "cut"])}={servers[-1]}@{at}+{duration}')
            elif family == 'inst':
                kind = rng.choice(['term', 'term', 'kill9', 'kill9', 'stall'])
                troubles.append(f'{kind}={rng.randint(1, settings["inst"])}@{at + 2}+{min(duration, 20)}')
            elif family == 'unit':
                kind = rng.choice(['reload', 'edit', 'remove', 'rename'])
                troubles.append(f'{kind}={rng.choice(FLOWS + RULES)}@{at + 2}+{min(duration, 20)}')
            else:
                troubles.append(f'{rng.choice(["probe", "release"])}={rng.choice(FLOWS + RULES)}@{at + 3}+0')
        # one filling a stream, and the servers' disk not at the same time as the main stream
        fills = [t.split('@')[0].split('/')[0] for t in troubles if t[:4] in ('fill', 'stor')]
        if (len(set(fills)) == len(fills)
                and not ('store' in ''.join(fills) and 'fill=VEJAS' in fills)
                and (not need or need in ' '.join(troubles))):
            return settings, troubles


def parsed(text):
    kind, rest = text.split('=', 1)
    what, when = rest.split('@')
    at, duration = when.split('+')
    return dict(kind=kind, what=what, at=float(at), dur=float(duration), s=text)


# ------------------------------------------------------------------------ one life, in namespaces of its own
class Life:
    PAD = 'x' * 1500                     # what makes a message big enough to fill a stream
    FILLER = dict(VEJAS='vx.filler.x', OPS='vx.ops.filler', DLQ='vxdlq.filler')
    LIMIT = dict(VEJAS=2500 * 1000, OPS=1500 * 1000, DLQ=60 * 1000)

    def __init__(self, runtime, seed, options, folder):
        self.runtime_program, self.seed, self.options, self.folder = runtime, seed, options, folder
        self.started = time.time()
        self.settings, self.draws = drawn(seed, options.get('need', ''), 'more' in options)
        for pair in options.get('set', '').split():
            key, value = pair.split('=')
            self.settings[key] = type(self.settings.get(key, ''))(value)
        if 'draws' in options:
            self.draws = options['draws'].split()
        self.troubles = [parsed(text) for text in self.draws]
        self.rng = random.Random(seed)
        self.servers, self.instances = {}, {}          # number -> process
        self.instances_out, self.cut = set(), set()    # instances stopped, machines cut off
        self.taken = {}                  # input -> how it was acknowledged to its sender
        self.api_answered = {}           # inputs of the api that got a 200
        self.calls = collections.defaultdict(list)     # id -> [start, end] of each call of the system
        self.posted = collections.Counter()            # id -> times the sink's system got it
        self.met, self.notes = {}, []    # what each trouble found at work; what the harness could not do
        self.names = {unit: unit for unit in FLOWS + RULES}
        self.log_lock, self.unit_lock = threading.Lock(), threading.Lock()
        self.files = {}                  # path in the project -> text, None once removed
        self.over = False                # the senders stop
        self.vejas_max_bytes = None
        self.sent, self.answers = 0, collections.Counter()

    def say(self, *words):
        with self.log_lock, open(self.folder + '/life.log', 'a') as log:
            print(f'{time.time() - self.started:7.2f} {time.strftime("%H:%M:%S", time.gmtime())}', *words, file=log)

    def shell(self, command):
        done = subprocess.run(command, shell=True, capture_output=True, text=True)
        if done.returncode:
            self.say('sh failed:', command, done.stderr.strip()[:200])
        return done

    def persist(self, attempt, what, seconds=60):
        """Try each second until it succeeds. A note of the harness when it never does."""
        end = time.time() + seconds
        while time.time() < end:
            if attempt():
                self.say(what, 'done')
                return True
            time.sleep(1)
        self.notes.append(f'harness: {what} never done')

    # ---- the whole
    def play(self):
        self.network()
        self.bus = Bus(HOSTS)
        # a life that fills the servers' disk gives the struck ones a small one
        small = [t for t in self.troubles if t['kind'] == 'store']
        small_servers = [] if not small else list(HOSTS) if small[0]['what'] == 'all' else [int(small[0]['what'])]
        for i in HOSTS:
            self.server_config(i, (15 if i in small_servers else 2000) * MB)
            self.server(i)
        self.system()
        self.project()
        ready = self.persist(lambda: 'error' not in self.bus.api('INFO', wait=1), 'the bus', 40)
        ready = ready and self.streams(bool(small))
        for i in range(1, self.settings['inst'] + 1):
            self.runtime(i)
        ready = ready and all(self.persist(lambda: self.http(i, 'GET', '/readyz', wait=2)[0] == 200, f'm{i} ready', 60)
                              for i in list(self.instances))
        ready = ready and self.persist(
            lambda: sum(c['name'].startswith(('flow_', 'connector_', 'detect_big')) for c in self.consumers()) >= 6,
            'consumers', 40)
        if not ready:
            return dict(void=' '.join(self.notes))
        self.record_streams()
        for sender in (self.webhooks, self.publishers, self.api_callers):
            threading.Thread(target=sender, daemon=True).start()
        time.sleep(3)
        self.trouble()
        self.settle()
        return self.judge()

    # ---- the machines and the project
    def network(self):
        """A bridge, and three network namespaces on it. A cut machine has its link to the bridge taken down."""
        self.shell('mount -t tmpfs tmpfs /run && mkdir /run/netns; ip link set lo up; ip link add br0 type bridge; '
                   f'ip link set br0 up; ip addr add {ME}/24 dev br0')
        for i in HOSTS:
            self.shell(f'ip netns add h{i} && ip link add v{i} type veth peer name eth0 netns h{i} && '
                       f'ip link set v{i} master br0 up && ip -n h{i} addr add 10.77.0.{i}/24 dev eth0 && '
                       f'ip -n h{i} link set eth0 up && ip -n h{i} link set lo up')

    def server_config(self, i, store):
        os.makedirs(f'{self.folder}/m{i}', exist_ok=True)
        routes = ', '.join(f'"nats://{host}:{ROUTE_PORT}"' for host in HOSTS.values())
        with open(f'{self.folder}/m{i}/nats.conf', 'w') as config:
            config.write(
                f'server_name: "m{i}"\nlisten: "{HOSTS[i]}:{BUS_PORT}"\nclient_advertise: "{HOSTS[i]}:{BUS_PORT}"\n'
                f'jetstream {{\n  store_dir: "{self.folder}/m{i}/js"\n  max_file_store: {store}\n}}\n'
                f'cluster {{\n  name: "vejas"\n  listen: "{HOSTS[i]}:{ROUTE_PORT}"\n  advertise: "{HOSTS[i]}:{ROUTE_PORT}"\n'
                f'  routes: [{routes}]\n}}\n')

    def server(self, i):
        with open(f'{self.folder}/server{i}.log', 'a') as log:
            self.servers[i] = subprocess.Popen(['ip', 'netns', 'exec', f'h{i}', NATSD, '-c', f'{self.folder}/m{i}/nats.conf'],
                                               stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)

    def system(self):
        """The system beyond the runtime: the flow `call` asks it, the sink `post` sends to it."""
        life = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def answer(handler, body):
                handler.send_response(200)
                handler.send_header('Content-Type', 'application/json')
                handler.send_header('Content-Length', str(len(body)))
                handler.end_headers()
                handler.wfile.write(body)

            def do_GET(handler):
                name, now = handler.path.split('/')[-1], time.time()
                call = [now, None]
                life.calls[name].append(call)
                # a slow system answers one call in five after three seconds
                slow = life.settings['slow'] and zlib.crc32(name.encode()) % 5 == 0
                time.sleep(3 if slow else .03)
                call[1] = time.time()
                handler.answer(b'{"ok":true}')

            def do_POST(handler):
                body = handler.rfile.read(int(handler.headers.get('Content-Length', 0)))
                life.posted[json.loads(body).get('id')] += 1
                handler.answer(b'{}')

            def log_message(handler, *args):
                pass

        server = http.server.ThreadingHTTPServer((ME, SYSTEM_PORT), Handler)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()

    def project(self):
        """The same files for each instance: flows, a called service, two connectors and two detects."""
        pad, files = self.PAD, self.files
        files['flows/one.vjs'] = f'# flow: one\nPAD = "{pad}"\nsource "vx.in.one"\nemit "vx.out.one", {{id: id, pad: PAD}}\n'
        files['flows/two.vjs'] = (f'# flow: two\nPAD = "{pad}"\nsource "vx.in.two"\nemit "vx.out.two", {{id: id, pad: PAD}}\n'
                                  'emit "vx.ops.two", {id: id, pad: PAD}\n')
        files['flows/call.vjs'] = (f'# flow: call\nPAD = "{pad}"\nsource "vx.in.call"\nr = invoke count(id: id)\n'
                                   'emit "vx.out.call", {id: id, pad: PAD}\n')
        files['flows/bad.vjs'] = '# flow: bad\nsource "vx.in.bad"\nn = 1 / zero\nemit "vx.out.bad", {id: id, n: n}\n'
        files['flows/order.vjs'] = (f'# flow: order\nPAD = "{pad}"\napi "POST /order"\n'
                                    'emit "vx.out.api", {id: event.id, pad: PAD}\nrespond 200, {ok: true}\n')
        files['services/count.vjs'] = f'driver "http-rpc"\nURL = "http://{ME}:{SYSTEM_PORT}/call/{{id}}"\nTIMEOUT_MS = 8000\n'
        files['connectors/hook.vjs'] = f'# connector: hook\ndriver "http-in"\nPORT = {HOOK_PORT}\n'
        files['connectors/post.vjs'] = (f'# connector: post\ndriver "http-out"\nSUBJECT = "vx.out.one"\n'
                                        f'URL = "http://{ME}:{SYSTEM_PORT}/sink"\n')
        head = 'event Step:\n  k: str\n  n: int\n\nconnector Bus = nats(url: "nats://127.0.0.1:4222")\n\n'
        files['detects/pair.vpl'] = head + (
            'stream Steps = Step\n  .from(Bus, topic: "vx.in.s")\n\n'
            'stream Pair = Steps where n == 1 as a\n    -> Steps where n == 2 and k == a.k as b\n'
            f'    .within(1h)\n    .emit(id: a.k, pad: "{pad}")\n    .to(Bus, topic: "vx.{self.settings["pair"]}.pair")\n')
        files['detects/big.vpl'] = (
            'event Order:\n  id: str\n  total: float\n\nconnector Bus = nats(url: "nats://127.0.0.1:4222")\n\n'
            'stream Orders = Order\n  .from(Bus, topic: "vx.in.big")\n\n'
            f'stream Big = Order\n  .where(total > 100.0)\n  .emit(id: id, pad: "{pad}")\n'
            f'  .to(Bus, topic: "vx.{self.settings["big"]}.big")\n')
        self.write_files()

    def write_files(self):
        """Bring each instance's copy of the project to what self.files says."""
        for i in range(1, self.settings['inst'] + 1):
            for name, text in self.files.items():
                path = f'{self.folder}/w{i}/{name}'
                if text is None:
                    if os.path.exists(path):
                        os.remove(path)
                    continue
                os.makedirs(os.path.dirname(path), exist_ok=True)
                if os.path.exists(path):
                    with open(path) as current:
                        if current.read() == text:
                            continue
                with open(path, 'w') as new:
                    new.write(text)

    def age(self, stream):
        """The stream's maximum age in seconds, in a life that lets it expire messages. 0: none."""
        aging = any(t['kind'] == 'fill' and t['what'] == stream + '/age' for t in self.troubles)
        return int(self.settings.get('age', 20)) if aging else 0

    def streams(self, small_disk):
        """The streams, made beforehand with three copies and small enough to fill."""
        base = dict(storage='file', retention='limits', num_replicas=3, discard='new')

        def kept(stream):
            if self.age(stream):
                return dict(max_age=self.age(stream) * 10**9, duplicate_window=self.age(stream) * 10**9)
            return dict(duplicate_window=120 * 10**9)

        vejas = dict(base, name='VEJAS', **kept('VEJAS'),
                     subjects=['vx.in.>', 'vx.out.>', 'vx.filler.>', 'vx.flow.>', 'vx.dlq.>', 'vx.detect.>',
                               'vx.proposals.>', 'vx.bus.>'])
        if not small_disk:
            self.vejas_max_bytes = vejas['max_bytes'] = self.LIMIT['VEJAS']
        ops_fills = any('OPS/' in t for t in self.draws)
        wanted = [vejas, dict(base, name='OPS', subjects=['vx.ops.>'],
                              max_bytes=self.LIMIT['OPS'] if ops_fills else 6 * MB, **kept('OPS'))]
        if any('DLQ/' in t for t in self.draws):
            wanted.append(dict(base, name='VEJAS_DLQ', subjects=['vxdlq.>'], max_msgs=100000, max_bytes=self.LIMIT['DLQ']))
        made = True
        for config in wanted:
            def create():
                reply = self.bus.api('STREAM.CREATE.' + config['name'], config, wait=5)
                # 10058: the stream is there already, from a try whose answer was lost
                return (reply.get('error', {}).get('err_code', 10058) == 10058
                        and 'state' in self.bus.api('STREAM.INFO.' + config['name']))
            made = made and self.persist(create, 'stream ' + config['name'], 30)
        return made

    def runtime(self, i):
        own = f'nats://{HOSTS[i]}:{BUS_PORT}'
        others = [f'nats://{host}:{BUS_PORT}' for j, host in HOSTS.items() if j != i]
        env = {k: v for k, v in os.environ.items() if not k.startswith(('VEJAS', 'NATS'))}
        env.update(NATS_URL=own if self.settings['url'] == 'own' else ','.join([own] + others),
                   VEJAS_HTTP_ADDR=f'{HOSTS[i]}:{HTTP_PORT}', VEJAS_ROOT=f'{self.folder}/w{i}', VEJAS_INSTANCE=f'm{i}',
                   VEJAS_CLUSTER='1', VEJAS_REPLICAS='3', VEJAS_TOKEN='t',
                   VEJAS_ACK_WAIT_SECS=str(self.settings['ack']), VEJAS_LEASE_TTL_SECS=str(self.settings['ttl']),
                   VEJAS_SNAPSHOT_SECS='2', VEJAS_TRACES=self.settings['traces'], VEJAS_TRACES_MAX_BYTES='3000000',
                   VEJAS_PROPOSALS_PENDING_MAX='1', VEJAS_PROPOSALS_MAX_BYTES='4000000')
        if self.vejas_max_bytes:
            env['VEJAS_STREAM_MAX_BYTES'] = str(self.vejas_max_bytes)
        if self.age('VEJAS'):
            env['VEJAS_STREAM_MAX_AGE_SECS'] = str(self.age('VEJAS'))
        with open(f'{self.folder}/run{i}.log', 'a') as log:
            self.instances[i] = subprocess.Popen(['ip', 'netns', 'exec', f'h{i}', self.runtime_program], env=env,
                                                 cwd=f'{self.folder}/w{i}', stdout=log, stderr=subprocess.STDOUT,
                                                 stdin=subprocess.DEVNULL)

    def record_streams(self):
        """From here on, read what each stream stores, before an age limit or a purge takes it."""
        self.records = {name: Record(self.bus, name) for name in ('VEJAS', 'OPS', 'VEJAS_DLQ')}

        def record():
            while True:
                for stream in self.records.values():
                    try:
                        stream.poll()
                    except Exception as error:
                        self.say('recorder', repr(error))
                time.sleep(.6)
        threading.Thread(target=record, daemon=True).start()

    # ---- asking
    def http(self, i, method, path, body=None, wait=6, port=HTTP_PORT):
        try:
            connection = http.client.HTTPConnection(HOSTS[i], port, timeout=wait)
            data = body if isinstance(body, (bytes, type(None))) else json.dumps(body)
            connection.request(method, path, data, {'Authorization': 'Bearer t', 'Content-Type': 'application/json'})
            answer = connection.getresponse()
            content = answer.read()
            connection.close()
            return answer.status, content
        except (OSError, http.client.HTTPException) as error:
            return 0, str(error).encode()

    def units(self, i, wait=3):
        """What instance i says of each of its units in /topology."""
        status, body = self.http(i, 'GET', '/topology', wait=wait)
        units = {}
        if status == 200:
            for kind, entries in json.loads(body).items():
                for unit in entries if isinstance(entries, list) else []:
                    if isinstance(unit, dict) and 'health' in unit:
                        keys = ('unit', 'flow', 'detect', 'connector', 'name', 'id')
                        name = next((unit[k] for k in keys if isinstance(unit.get(k), str)), '?')
                        units[f'{kind}:{name}'] = unit
        return units

    def live(self):
        return [i for i in self.instances if i not in self.instances_out and i not in self.cut]

    def held(self):
        """unit -> the live instances that hold it back."""
        held = {}
        for i in self.live():
            for name, unit in self.units(i, 2).items():
                if unit['health'] == 'held':
                    held.setdefault(name.split(':', 1)[1].split(':')[-1], []).append(i)
        return held

    def consumers(self, stream='VEJAS'):
        return self.bus.api(f'CONSUMER.LIST.{stream}', {}, wait=2).get('consumers') or []

    def meets(self, trouble, when):
        """Write down what a trouble finds at work: the units held, what is in hand, who leads."""
        consumers = self.consumers()
        found = self.met.setdefault(trouble['s'], {})
        held = self.held()
        found[when] = dict(
            held=sorted(held), hand=sum(c.get('num_ack_pending', 0) for c in consumers),
            wait=sum(c.get('num_pending', 0) for c in consumers),
            leads=dict(collections.Counter(c.get('cluster', {}).get('leader', '?') for c in consumers)))
        for stream in ('VEJAS', 'OPS'):
            found[when][stream] = self.bus.api('STREAM.INFO.' + stream, wait=1).get('cluster', {}).get('leader')
        return held

    # ---- the senders
    def next_input(self, kind):
        """A new id of that kind, and the body that goes with it."""
        with self.log_lock:
            self.sent += 1
            number = self.sent
        name = f'{kind}-{number}'
        body = dict(id=name, total=500.0) if kind == 'big' else dict(id=name, zero=0) if kind == 'bad' else dict(id=name)
        return name, body

    def webhooks(self):
        rng = random.Random(self.seed + 1)
        while not self.over:
            time.sleep(rng.uniform(.1, .5))
            name, body = self.next_input(rng.choice(['one', 'two', 'call', 'big']))
            again, at = rng.random() < .6, rng.randint(1, self.settings['inst'])
            threading.Thread(target=self.webhook, args=(name, body, again, at), daemon=True).start()

    def webhook(self, name, body, again, at):
        """One webhook. A sender that tries again does so eight times, on an instance that is live."""
        for _ in range(8 if again else 1):
            live = self.live() or [at]
            status, _answer = self.http(at if at in live else live[0], 'POST', '/ingest/in.' + name.split('-')[0], body,
                                        12, HOOK_PORT)
            self.answers[f'hook {status}'] += 1
            if 200 <= status < 300:
                self.taken[name] = 'hook'
                return
            if self.over:
                return
            time.sleep(1)

    def publishers(self):
        rng = random.Random(self.seed + 2)
        while not self.over:
            time.sleep(rng.uniform(.1, .5))
            kind = rng.choice(['one', 'two', 'call', 'big', 's', 's'])
            threading.Thread(target=self.publisher, args=(kind, rng.random() < .7), daemon=True).start()

    def publisher(self, kind, again):
        if kind == 's':          # the two steps that the rule `pair` waits for, the second once the first is stored
            name, _ = self.next_input('s')
            for step in (1, 2):
                if not self.put('vx.in.s', dict(k=name, n=step), f'{name}-{step}', True, name + f'/{step}'):
                    return
        else:
            name, body = self.next_input(kind)
            self.put('vx.in.' + kind, body, name, again, name)

    def put(self, subject, body, message_id, again, name):
        """Publish, up to ten times with the same message id until the stream says that it has it."""
        for _ in range(10 if again else 1):
            reply = self.bus.request(subject, json.dumps(body).encode(), message_id, wait=3)
            stored = 'seq' in reply and 'error' not in reply
            self.answers['pub ' + ('ok' if stored else str(reply.get('error', {}).get('err_code', 'none')))] += 1
            if stored:
                self.taken[name] = 'pub'
                return True
            if self.over:
                return False
            time.sleep(1)
        return False

    def api_callers(self):
        rng = random.Random(self.seed + 3)
        while not self.over:
            time.sleep(rng.uniform(.3, .9))
            live = self.live()
            if live:
                name, body = self.next_input('api')
                status, _answer = self.http(rng.choice(live), 'POST', '/api/order', body, 12)
                self.answers[f'api {status}'] += 1
                if status == 200:
                    self.api_answered[name] = 1

    def burst(self, connection, count=25, bad=3):
        """Inputs in one go on one connection: [(name, answer to come)]."""
        asked = []
        if not any('DLQ/' in t for t in self.draws) and self.seed % 4:
            bad = 0          # their letters take a minute
        for _ in range(count):
            for kind in ('one', 'two', 'call', 'big'):
                name, body = self.next_input(kind)
                asked.append((name, connection.ask('vx.in.' + kind, json.dumps(body).encode(), name)))
            name, _body = self.next_input('s')
            for step in (1, 2):
                asked.append((f'{name}/{step}',
                              connection.ask('vx.in.s', json.dumps(dict(k=name, n=step)).encode(), f'{name}-{step}')))
        for _ in range(bad):
            name, body = self.next_input('bad')
            asked.append((name, connection.ask('vx.in.bad', json.dumps(body).encode(), name)))
        return asked

    def note_taken(self, asked):
        end = time.time() + 10
        for name, answer in asked:
            try:
                reply = answer.result(max(.01, end - time.time()))
                if 'seq' in reply and 'error' not in reply:
                    self.taken[name] = 'burst'
            except Late:
                pass

    # ---- the troubles
    def trouble(self):
        """Each trouble in a thread of its own, at its time. Returns when all are over."""
        self.say('traffic', self.settings, self.draws)
        start = time.time()

        def act(trouble):
            time.sleep(max(0, start + trouble['at'] - time.time()))
            self.say('draw', trouble['s'])
            try:
                getattr(self, 'do_' + trouble['kind'])(trouble)
            except Exception as error:
                self.notes.append(f'harness: {trouble["s"]}: {error!r}')
            self.say('over', trouble['s'])

        threads = []
        for trouble in self.troubles:
            threads.append(threading.Thread(target=act, args=(trouble,)))
            threads[-1].start()
        if self.options.get('wrong'):
            self.wrong(self.options['wrong'])
        for thread in threads:
            thread.join()

    def any_connection(self):
        for i in self.bus.up() or list(HOSTS):
            try:
                return self.bus.connection(i)
            except OSError:
                pass
        raise OSError('no server')

    def filler(self, stream, sizes, end):
        """Fill a stream to the last bytes: each size until the stream refuses it."""
        for size in sizes:
            while time.time() < end:
                replies = []
                try:
                    connection = self.any_connection()
                    for answer in [connection.ask(self.FILLER[stream], b'x' * size) for _ in range(4)]:
                        replies.append(answer.result(3))
                except (OSError, Late):
                    time.sleep(.5)
                    continue
                if any('error' in reply for reply in replies):
                    break

    def do_fill(self, trouble):
        """A stream is full, until a purge, an age limit or a higher limit makes room."""
        stream, way = trouble['what'].split('/')
        name = 'VEJAS_DLQ' if stream == 'DLQ' else stream
        sizes = [20000 if stream == 'DLQ' else 60000, 4000, 1500] + ([250, 40] if self.rng.random() < .5 else [])
        if stream == 'VEJAS':      # nearly full first, then the inputs and what fills it behind them, in one write
            for _ in range(80):
                used = self.bus.api('STREAM.INFO.VEJAS').get('state', {}).get('bytes', 0)
                if used > self.LIMIT['VEJAS'] - 260000:
                    break
                try:
                    connection = self.any_connection()
                    messages = max(1, min(8, (self.LIMIT['VEJAS'] - 200000 - used) // 61000))
                    for answer in [connection.ask(self.FILLER[stream], b'x' * 60000) for _ in range(messages)]:
                        answer.result(3)
                except (OSError, Late):
                    time.sleep(.5)
            try:
                connection = self.any_connection()
                asked = self.burst(connection)
                for _ in range(4):
                    connection.ask(self.FILLER[stream], b'x' * 60000)
                self.note_taken(asked)
            except OSError:
                pass
            self.filler(stream, sizes, time.time() + 15)
        else:
            self.filler(stream, sizes, time.time() + 15)
            try:                   # inputs that meet the stream full
                self.note_taken(self.burst(self.any_connection(), bad=8 if stream == 'DLQ' else 3))
            except OSError:
                pass
        end = time.time() + trouble['dur']
        time.sleep(min(1.5, trouble['dur']))
        self.meets(trouble, 'full')
        while time.time() < end:
            if way != 'age':
                self.filler(stream, sizes[2:], end)
            time.sleep(.7)
        self.meets(trouble, 'free')
        if way == 'purge':
            self.persist(lambda: 'error' not in self.bus.api(f'STREAM.PURGE.{name}', {'filter': self.FILLER[stream]}), 'purge')
        elif way == 'raise':
            def raise_limit():
                config = self.bus.api('STREAM.INFO.' + name).get('config')
                return config and 'error' not in self.bus.api('STREAM.UPDATE.' + name,
                                                              dict(config, max_bytes=self.LIMIT[stream] * 6))
            self.persist(raise_limit, 'raise')
            if stream == 'VEJAS':
                self.vejas_max_bytes = self.LIMIT[stream] * 6

    def do_store(self, trouble):
        """One server, or all three, has no room left on its disk, until it is told that it has."""
        struck = list(HOSTS) if trouble['what'] == 'all' else [int(trouble['what'])]
        try:
            connection = self.any_connection()
            asked = self.burst(connection)
            for _ in range(14):
                for answer in [connection.ask(self.FILLER['VEJAS'], b'x' * 120000) for _ in range(10)]:
                    answer.result(5)
            self.note_taken(asked)
            self.note_taken(self.burst(connection))
        except (OSError, Late):
            self.say('store: the filler stopped')
        end = time.time() + trouble['dur']
        time.sleep(2)
        self.meets(trouble, 'full')
        time.sleep(max(0, end - time.time()))
        self.meets(trouble, 'free')
        for i in struck:
            self.server_config(i, 2000 * MB)
            if i in self.servers and self.servers[i].poll() is None:
                self.servers[i].send_signal(signal.SIGHUP)

    def do_kill(self, trouble):
        """A server is killed, frozen (SIGSTOP) or cut from the others, then given back."""
        i = int(trouble['what'])
        self.meets(trouble, 'at')
        self.bus.in_trouble.add(i)
        kind = trouble['kind']
        if kind == 'kill':
            self.servers[i].kill()
            self.servers[i].wait()
        elif kind == 'freeze':
            self.servers[i].send_signal(signal.SIGSTOP)
        else:
            self.cut.add(i)
            self.shell(f'ip link set v{i} down')
        time.sleep(trouble['dur'])
        if kind == 'kill':
            self.server(i)
        elif kind == 'freeze':
            self.servers[i].send_signal(signal.SIGCONT)
        else:
            self.shell(f'ip link set v{i} up')
            self.cut.discard(i)
        connection = self.bus.connections.get(i)
        if connection:
            connection.close()
        time.sleep(1)
        self.bus.in_trouble.discard(i)
    do_freeze = do_cut = do_kill

    def do_term(self, trouble):
        """An instance is stopped (SIGTERM) or killed (SIGKILL) and started again, or stalled (SIGSTOP)."""
        held = self.meets(trouble, 'at')
        i = int(trouble['what'])
        holders = [j for instances in held.values() for j in instances]
        # the one that has messages in hand, where one holds a unit back
        if holders and i not in holders and holders[0] not in self.instances_out and 'fixed' not in self.options:
            i = holders[0]
        if i in self.instances_out:
            return
        self.instances_out.add(i)
        self.met[trouble['s']]['who'] = i
        if trouble['kind'] == 'stall':
            self.instances[i].send_signal(signal.SIGSTOP)
            time.sleep(trouble['dur'])
            self.instances[i].send_signal(signal.SIGCONT)
        else:
            self.instances[i].send_signal(signal.SIGTERM if trouble['kind'] == 'term' else signal.SIGKILL)
            asked_at = time.time()
            try:
                self.instances[i].wait(25)
            except subprocess.TimeoutExpired:
                self.notes.append(f'm{i} did not stop in 25 s')
                self.instances[i].kill()
                self.instances[i].wait()
            self.met[trouble['s']]['stop'] = round(time.time() - asked_at, 1)
            time.sleep(trouble['dur'])
            self.runtime(i)
        self.instances_out.discard(i)
    do_kill9 = do_stall = do_term

    def path(self, unit):
        return f'detects/{self.names[unit]}.vpl' if unit in RULES else f'flows/{self.names[unit]}.vjs'

    def reload_all(self):
        for i in list(self.instances):
            def reload():
                if i in self.instances_out:
                    return self.over
                return self.http(i, 'POST', '/reload', b'', 20)[0] == 200
            self.persist(reload, f'reload of m{i}', 70)

    def do_unit(self, trouble):
        """The files of a unit change on every instance while messages flow, and each instance reloads."""
        unit, kind = trouble['what'], trouble['kind']
        with self.unit_lock:
            self.meets(trouble, 'at')
            path = self.path(unit)
            text = self.files[path]
            if kind == 'edit':
                self.files[path] = text.replace(self.PAD, 'y' + 'x' * 1499)
            elif kind == 'remove':
                self.files[path] = None
            elif kind == 'rename':
                self.files[path] = None
                self.names[unit] = unit + 'b'
                self.files[self.path(unit)] = text.replace(f'# flow: {unit}\n', f'# flow: {unit}b\n')
            self.write_files()
            self.reload_all()
            if kind == 'remove':
                time.sleep(trouble['dur'])
                self.files[path] = text
                self.write_files()
                self.reload_all()
    do_reload = do_edit = do_remove = do_rename = do_unit

    def do_person(self, trouble):
        """A person asks a held unit to probe its bus again, or to let go of what it holds."""
        held = self.meets(trouble, 'at')
        unit = self.names[trouble['what']]
        unit = unit if unit in held or not held else sorted(held)[0]
        for i in held.get(unit, self.live()[:1]):
            prefix = 'detect:' if unit.rstrip('b') in RULES or unit in RULES else 'connector:' if unit == 'post' else 'flow:'
            status, body = self.http(i, 'POST', '/hold/' + trouble['kind'], {'unit': prefix + unit}, 30)
            self.met[trouble['s']].setdefault('answers', []).append(
                f'm{i} {unit} {status} {body[:80].decode(errors="replace")}')
    do_probe = do_release = do_person

    def wrong(self, which):
        """Do to the bus what no run may leave unseen: the judge must answer red."""
        if which == 'drop':        # an input that the stream stored leaves it, behind what a held flow has in hand
            self.persist(lambda: self.held().get('two'), 'a hold of two', 40)
            name, body = self.next_input('two')
            reply = self.bus.request('vx.in.two', json.dumps(body).encode(), name)
            self.taken[name] = 'pub'
            time.sleep(1.5)
            self.say('wrong: dropped', name, reply,
                     self.bus.api('STREAM.MSG.DELETE.VEJAS', dict(seq=reply['seq'])))
        if which == 'double':      # an output is stored a second time
            time.sleep(8)
            subject, data, _headers, _time = next(m for m in list(self.records['VEJAS'].messages.values())
                                                  if m[0] == 'vx.out.call')
            self.say('wrong: doubled', self.bus.request(subject, data))
        if which == 'holder':      # the lease of the rule `pair` is taken by nobody that runs
            def ghost():
                while True:
                    self.bus.request('$KV.VEJAS_LEASES.detect=3Apair', b'ghost')
                    time.sleep(1)
            threading.Thread(target=ghost, daemon=True).start()

    # ---- the end of the life
    def settle(self):
        """Stop the senders, then wait for what the runtime still has to do."""
        calm = time.time()
        self.say('calm')
        time.sleep(4)
        self.over = True
        time.sleep(2)
        most = time.time() + 100
        most_for_letters = time.time() + 5 * self.settings['ack'] + 45      # five runs, an ack wait apart
        late, what = 0, ''
        while time.time() < max(most, most_for_letters):
            missing = self.missing()
            if not missing or (time.time() > most and any(kind != 'letter' for kind, _ in missing)):
                break
            if any(kind != 'letter' for kind, _ in missing):
                late, what = round(time.time() - calm), missing[0]
            time.sleep(1)
        self.late = f'{late}:{"/".join(what)}' if what else 0
        time.sleep(max(12, self.settings['ack'] + 3))      # copies come after an ack wait
        self.missing()

    # ---- the judge
    def table(self):
        """What the streams stored: inputs by kind and id, outputs by subject and id, letters by id."""
        inputs = collections.defaultdict(collections.Counter)
        outputs = collections.defaultdict(collections.Counter)
        letters = collections.defaultdict(list)
        for stream in ('VEJAS', 'OPS'):
            for subject, data, _headers, _time in list(self.records[stream].messages.values()):
                if 'filler' in subject or subject[:6] not in ('vx.in.', 'vx.out', 'vx.ops'):
                    continue
                try:
                    body = json.loads(data)
                except ValueError:
                    continue
                if subject.startswith('vx.in.'):
                    inputs[subject[6:]][f'{body["k"]}/{body["n"]}' if 'k' in body else body.get('id')] += 1
                else:
                    body = body if 'id' in body else body.get('data', body)
                    outputs[subject[3:]][body.get('id')] += 1
        for subject, data, _headers, stored_at in list(self.records['VEJAS_DLQ'].messages.values()):
            if 'filler' in subject:
                continue
            letter = json.loads(data)
            names = set(re.findall(r'\b(?:one|two|call|big|bad|api|s)-[0-9]+', json.dumps(letter.get('payload'))))
            for name in names or {'?'}:
                reason = letter.get('last_error') or letter.get('reason') or letter.get('error')
                letters[name].append((letter.get('unit') or subject, str(reason)[:160], stored_at))
        return inputs, outputs, letters

    def wanted(self, inputs):
        """(subject, id) -> how many outputs, for all the inputs that were stored."""
        wanted = {}
        per_kind = (('one', ['out.one']), ('two', ['out.two', 'ops.two']), ('call', ['out.call']),
                    ('big', [self.settings['big'] + '.big']))
        for kind, subjects in per_kind:
            for name, copies in inputs[kind].items():
                for subject in subjects:
                    wanted[subject, name] = copies
        for name in {x[:-2] for x in inputs['s']}:
            if inputs['s'][name + '/1'] and inputs['s'][name + '/2']:
                wanted[self.settings['pair'] + '.pair', name] = 1
        for name in self.api_answered:
            wanted['out.api', name] = 1
        return wanted

    def missing(self):
        """What is neither done nor in a letter: (subject, id), ('sink', id), ('letter', id)."""
        inputs, outputs, letters = self.table()
        missing = [key for key in self.wanted(inputs) if not outputs[key[0]][key[1]] and key[1] not in letters]
        missing += [('sink', name) for name in outputs['out.one'] if not self.posted[name] and name not in letters]
        missing += [('letter', name) for name in inputs['bad'] if name not in letters]
        return missing

    def judge(self):
        try:
            return self.verdict()
        finally:
            self.write_records()

    def write_records(self):
        """rec.txt: each message read from a stream (sequence, time, subject, id in it, message id)."""
        with open(self.folder + '/rec.txt', 'w') as out:
            for name, record in self.records.items():
                print(name, 'gone', record.gone, file=out)
                for sequence, (subject, data, headers, stored_at) in sorted(record.messages.items()):
                    if 'filler' not in subject:
                        ids = re.findall(rb'"(?:id|k)": ?"([a-z0-9]+-[0-9]+)"', data)
                        message_id = re.search(r'Nats-Msg-Id: *([^\r\n]+)', headers)
                        print(name, sequence, stored_at[11:23], subject, ids[0].decode() if ids else '?',
                              message_id[1] if message_id else '-', file=out)

    def log_of(self, i):
        with open(f'{self.folder}/run{i}.log', errors='replace') as log:
            return log.read()

    def verdict(self):
        """The rules, in the order of README.md. `wrong_lines` makes the life red; `info` does not."""
        wrong_lines, info = [], {}
        inputs, outputs, letters = self.table()
        self.nowhere(wrong_lines, info)
        self.taken_and_stored(inputs, wrong_lines)
        self.once(inputs, outputs, wrong_lines, info)
        self.letters_due(inputs, outputs, letters, wrong_lines, info)
        self.calls_apart(wrong_lines)
        self.last_round(wrong_lines)
        self.state_at_end(wrong_lines, info)
        self.logs_and_figures(inputs, outputs, letters, wrong_lines, info)
        return dict(bad=wrong_lines, info=info, met=self.met, notes=self.notes)

    def nowhere(self, wrong_lines, info):
        """Each stored input has its outputs or a letter, unless the log says that the stream let it go."""
        kinds = collections.defaultdict(list)
        for kind, name in self.missing():
            kinds[kind].append(name)
        said = collections.defaultdict(collections.Counter)      # unit -> instance -> messages said lost
        for i in self.instances:
            for unit, count in re.findall(r'(\S+): the stream let go of messages .*? lost to it, ([0-9]+) of them',
                                          self.log_of(i)):
                said[unit.split(':')[-1].rstrip('b')][i] += int(count)
        units = {'out.one': 'one', 'out.two': 'two', 'ops.two': 'two', 'out.call': 'call', 'sink': 'post',
                 'out.big': 'big', 'ops.big': 'big', 'out.pair': 'pair', 'ops.pair': 'pair'}
        for kind, names in kinds.items():
            count = max(said[units.get(kind)].values(), default=0)
            unseen = len(self.records['OPS' if kind[:3] == 'ops' else 'VEJAS'].gone)
            line = f'NOWHERE {kind}: {len(names)} {sorted(names)[:6]}' + (f' (said {count})' if count else '') + (
                f' (the recorder did not see {unseen} that the stream stored)' if unseen else '')
            if self.age('VEJAS') and count >= len(names):
                info.setdefault('said as let go', []).append(line)
            else:
                wrong_lines.append(line)

    def taken_and_stored(self, inputs, wrong_lines):
        """What a sender was told is taken is in a stream."""
        stored = {name for counter in inputs.values() for name in counter}
        unstored = [name for name in self.taken if name not in stored]
        if unstored:
            wrong_lines.append(f'TAKEN, NOT STORED: {len(unstored)} {unstored[:5]}')

    def once(self, inputs, outputs, wrong_lines, info):
        """No output is stored more often than its input, within the stream's duplicate window."""
        twice = collections.defaultdict(list)
        for (subject, name), count in self.wanted(inputs).items():
            if outputs[subject][name] > count:
                line = f'{name}({count}->{outputs[subject][name]})'
                if count == 1 and self.past_the_window(subject, name):
                    info.setdefault('stored again past the duplicate window', []).append(f'{subject} {line}')
                else:
                    twice[subject].append(line)
        for subject, names in twice.items():
            wrong_lines.append(f'TWICE {subject}: {len(names)} {names[:5]}')

    def past_the_window(self, subject, name):
        """True when each copy was stored more than the duplicate window after the one before it.

        That window cannot be longer than the stream's maximum age, so a life with an age limit has one of a few
        seconds. The two minutes of the other lives are never excused.
        """
        stream = 'OPS' if subject.startswith('ops.') else 'VEJAS'
        window = self.age(stream)
        if not window:
            return False
        times = []
        for stored_subject, data, _headers, stored_at in list(self.records[stream].messages.values()):
            if stored_subject != 'vx.' + subject:
                continue
            body = json.loads(data)
            if (body if 'id' in body else body.get('data', body)).get('id') == name:
                times.append(calendar.timegm(time.strptime(stored_at[:19], '%Y-%m-%dT%H:%M:%S'))
                             + float('0' + stored_at[19:].rstrip('Z')))
        times.sort()
        return len(times) > 1 and all(after - before > window for before, after in zip(times, times[1:]))

    def letters_due(self, inputs, outputs, letters, wrong_lines, info):
        """Only `bad` leaves letters, but for those that the book announces; and done or a letter, not both."""
        wanted = self.wanted(inputs)
        both = [name for name in letters
                if name != '?'
                and all(outputs[subject][name] for subject, other in wanted if other == name)
                and not (letters[name][0][0] == 'connector:post' and not self.posted[name])
                and not name.startswith('bad')]
        reasons = collections.Counter((unit, re.sub(r'[0-9]+', '#', reason)[:130])
                                      for name, entries in letters.items() if not name.startswith('bad')
                                      for unit, reason, _ in entries)
        stopped = any(t['kind'] in ('term', 'reload', 'edit', 'remove', 'rename') for t in self.troubles)
        released = set()
        if any(t['kind'] == 'release' for t in self.troubles):
            released = {answer.split()[1].rstrip('b') for found in self.met.values()
                        for answer in found.get('answers', []) if answer.split()[2] == '200'}
        for (unit, reason), count in reasons.most_common(8):
            base = unit.split(':')[-1].rstrip('b')
            # a rule that stops writes what waits; a person let go of it; the stream's age limit took it
            allowed = (base in RULES and stopped or base in released
                       or self.age('VEJAS') and 'let go of it' in reason)
            line = f'LETTER {count} {unit}: {reason}'
            if allowed:
                info.setdefault('letters allowed', []).append(line)
            else:
                wrong_lines.append(line)
        if both:
            wrong_lines.append(f'DONE AND A LETTER: {len(both)} {both[:5]}')

    def calls_apart(self, wrong_lines):
        """A message's call of the system does not begin while another call for it is under way."""
        at_once = []
        for name, calls in self.calls.items():
            calls = sorted(calls)
            at_once += [name for first, second in zip(calls, calls[1:]) if second[0] < (first[1] or 1e12)]
        if at_once:
            wrong_lines.append(f'CALLED TWICE AT ONCE: {len(at_once)} {at_once[:5]}')

    def last_round(self, wrong_lines):
        """After it all, one more of each input, and a webhook and a request to every instance."""
        self.say('last round')
        last = [self.next_input(kind) for kind in ('one', 'two', 'call', 'big') for _ in range(8)]
        for name, body in last:
            self.put('vx.in.' + name.split('-')[0], body, name, True, name)
        for i in self.instances:
            name, body = self.next_input('one')
            status, answer = self.http(i, 'POST', '/ingest/in.one', body, 12, HOOK_PORT)
            if status // 100 == 2:
                last.append((name, body))
            else:
                wrong_lines.append(f'THE LAST WEBHOOK ON m{i}: {status} {answer[:90]}')
        pair, _ = self.next_input('s')
        self.put('vx.in.s', dict(k=pair, n=1), pair + '-1', True, pair + '/1')
        self.put('vx.in.s', dict(k=pair, n=2), pair + '-2', True, pair + '/2')
        for i in self.instances:
            self.http(i, 'POST', '/api/order', dict(id='api-0'), 10)
        asked_at, mine = time.time(), {name for name, _ in last} | {pair}
        late = []
        while time.time() - asked_at < 25:
            time.sleep(1)
            late = [m for m in self.missing() if m[1] in mine]
            if not late:
                break
        if late:
            wrong_lines.append(f'AT THE END NOT DONE: {late}')

    def state_at_end(self, wrong_lines, info):
        """Every instance is ready, every unit has a holder and is well, and nothing waits."""
        time.sleep(1)
        end = time.time() + 30
        while time.time() < end and any(unit.get('waiting_messages') and 'bad' not in name
                                        for i in self.instances for name, unit in self.units(i).items()):
            time.sleep(2)
        healths, waiting = collections.defaultdict(list), []
        for i in self.instances:
            status, body = self.http(i, 'GET', '/readyz')
            if status != 200:
                wrong_lines.append(f'READYZ m{i}: {status} {body[:80]}')
            for name, unit in self.units(i).items():
                healths[name].append(unit['health'])
                if unit.get('waiting_messages') and 'bad' not in name:
                    waiting.append(f'm{i} {name.split(":", 1)[1]} {unit["waiting_messages"]}')
                if unit['health'] not in ('ok', 'standby') and 'bad' not in name:
                    line = (f'HEALTH m{i} {name}: {unit["health"]} {unit.get("status")} '
                            f'{str(unit.get("last_error"))[:140]}')
                    if unit['health'] == 'failing':      # until its next event
                        info.setdefault('failing at the end', []).append(line)
                    else:
                        wrong_lines.append(line)
        for name, values in healths.items():
            if set(values) == {'standby'}:
                wrong_lines.append(f'NO HOLDER {name}')
            if 'pair' in name and values.count('ok') > 1:
                wrong_lines.append(f'TWO HOLDERS {name}')
        if waiting:
            wrong_lines.append(f'SAID TO WAIT AT THE END: {waiting}')
        for consumer in self.consumers():
            if (consumer['num_pending'] or consumer['num_ack_pending']) and 'bad' not in consumer['name']:
                former = [unit for unit in FLOWS + RULES if self.names[unit] != unit
                          and re.search(rf'[_-]{unit}($|-)', consumer['name'])]
                line = (f'LEFT {consumer["name"]}: waiting {consumer["num_pending"]} '
                        f'in hand {consumer["num_ack_pending"]}')
                if former:
                    info.setdefault('left of a former name', []).append(line)
                else:
                    wrong_lines.append(line)

    def logs_and_figures(self, inputs, outputs, letters, wrong_lines, info):
        """No instance panicked. The rest is what helps to read a life."""
        text = '\n'.join(self.log_of(i) for i in self.instances)
        for word in ('panicked', 'PANIC'):
            if word in text:
                wrong_lines.append(f'{word}: {text[text.index(word):][:200]!r}')
        lines = collections.Counter(re.sub(r'[0-9]+', '#', re.sub(r'^\S+ ', '', line))[:110]
                                    for line in text.splitlines())
        info['often'] = [f'{count} {line}' for line, count in lines.most_common(3) if count > 15]
        info['held'] = dict(collections.Counter(re.findall(r'((?:flow|detect|connector):\w+): held', text)))
        info['said'] = {word: len(re.findall(word, text)) for word in
                        (': held', 'resumed', 'starved|given nothing', 'step', 'let go', 'is full', 'lease lost',
                         'restarting')}
        for record in self.records.values():
            if record.went_back:
                info['the stream went back ' + record.name] = record.went_back
        info.update(
            stored={kind: len(names) for kind, names in inputs.items()},
            out={subject: len(names) for subject, names in outputs.items()},
            letters=sum(map(len, letters.values())), gone=len(self.records['VEJAS'].gone),
            calls=sum(map(len, self.calls.values())), called_again=sum(len(c) > 1 for c in self.calls.values()),
            posted_again=sum(count > 1 for count in self.posted.values()), late=self.late, asked=dict(self.answers))


# ------------------------------------------------------------------------ the command line
def inner(runtime, seed, folder, options):
    """One life, inside its namespaces. Writes <folder>.json."""
    life = Life(runtime, seed, options, folder)
    try:
        verdict = life.play()
    except Exception as error:
        import traceback
        verdict = dict(void=repr(error), trace=traceback.format_exc()[-800:])
    verdict.update(seed=seed, set=life.settings, draws=life.draws, secs=round(time.time() - life.started))
    with open(folder + '.json', 'w') as out:
        json.dump(verdict, out, indent=1, default=str)
    os._exit(0)      # the threads of the life go with it


def one_life(runtime, seed, folder, options):
    """Play one life in user, network, mount and pid namespaces of its own, and return its verdict."""
    shutil.rmtree(folder, ignore_errors=True)
    os.makedirs(folder)
    me = [sys.executable, os.path.abspath(__file__), 'in', runtime, str(seed), folder, json.dumps(options)]
    limits = ('ulimit -v 20000000; ulimit -n 4096; '
              'exec unshare -Urmnpf --mount-proc --kill-child "$@"')
    with open(folder + '/harness.log', 'w') as log:
        process = subprocess.Popen(['bash', '-c', limits, 'x', *me], stdin=subprocess.DEVNULL, stdout=log,
                                   stderr=subprocess.STDOUT)
    try:
        process.wait(int(options.get('limit', 420)))
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
    for i in HOSTS:      # the servers' storage is big, and what it held is in rec.txt
        shutil.rmtree(f'{folder}/m{i}/js', ignore_errors=True)
    try:
        with open(folder + '.json') as verdict:
            return json.load(verdict)
    except (OSError, ValueError):
        with open(folder + '/harness.log', errors='replace') as log:
            return dict(void='no verdict: ' + log.read()[-300:], draws=[], set={}, secs=0)


def show(tag, verdict):
    wrong_lines = verdict.get('bad', [])
    word = 'VOID ' + str(verdict['void'])[:200] if 'void' in verdict else 'RED' if wrong_lines else 'green'
    print(f'{tag} {word} {verdict["secs"]}s late={verdict.get("info", {}).get("late")} {" ".join(verdict["draws"])}',
          flush=True)
    for line in wrong_lines + verdict.get('notes', []):
        print('    ', str(line)[:230], flush=True)


# the line that the judge must give for each wrong
EXPECTED = dict(drop='NOWHERE', double='TWICE', holder='NO HOLDER')


def main(argv):
    if argv[0] == 'draws':
        options = dict(a.split('=', 1) for a in argv[3:])
        for seed in range(int(argv[1]), int(argv[1]) + int(argv[2])):
            settings, troubles = drawn(seed, options.get('need', ''), 'more' in options)
            print(seed, json.dumps(settings), ' '.join(troubles))
        return 0

    runtime, first, many = os.path.abspath(argv[0]), int(argv[1]), int(argv[2])
    options = dict(a.split('=', 1) for a in argv[3:])
    if not NATSD:
        sys.exit('no nats-server: put one in the PATH, or name it in NATSD')
    out = os.path.abspath(options.get('out') or os.environ.get('LIVES_OUT') or 'lives-results')
    os.makedirs(out, exist_ok=True)
    minutes = float(options.get('minutes', 0))
    seeds = [int(options['only'])] * many if 'only' in options else list(range(first, first + many))
    left, lock, started = list(enumerate(seeds)), threading.Lock(), time.time()
    total = dict(runtime=os.path.basename(runtime), lives=0, green=0, red=[], void=[], seconds=[], seen=True)

    def work():
        while True:
            with lock:
                if not left or minutes and time.time() - started > minutes * 60:
                    return
                number, seed = left.pop(0)
            tag = f'{seed}' + (f'.{number}' if 'only' in options else '')
            folder = f'{out}/{tag}'
            verdict = one_life(runtime, seed, folder, options)
            if 'void' in verdict:      # the harness failed: no verdict, and one more try, the first folder kept
                with lock:
                    show(tag, verdict)
                tag += '.again'
                folder = f'{out}/{tag}'
                verdict = one_life(runtime, seed, folder, options)
            wrong_lines = verdict.get('bad', [])
            with lock:
                show(tag, verdict)
                total['lives'] += 1
                if 'void' in verdict:
                    total['void'].append(seed)
                else:
                    total['seconds'].append(verdict['secs'])
                    if wrong_lines:
                        total['red'].append(seed)
                    else:
                        total['green'] += 1
                if options.get('wrong'):
                    word = EXPECTED[options['wrong']]
                    seen = any(line.startswith(word) for line in wrong_lines)
                    total['seen'] = total['seen'] and seen
                    print(f'     wrong={options["wrong"]}: the judge {"saw it" if seen else "DID NOT SEE IT"} ({word})',
                          flush=True)
                with open(out + '/summary.json', 'w') as summary:
                    json.dump(total, summary)
            if not wrong_lines and 'void' not in verdict and 'keep' not in options:
                shutil.rmtree(folder, ignore_errors=True)

    threads = [threading.Thread(target=work) for _ in range(int(options.get('jobs', 1)))]
    for thread in threads:
        thread.start()
        time.sleep(1.5)
    for thread in threads:
        thread.join()
    seconds = sorted(total['seconds'])
    print(f'{total["lives"]} lives: {total["green"]} green, {len(total["red"])} red {total["red"]}, '
          f'{len(total["void"])} without a verdict {total["void"]}'
          + (f'; a life takes {seconds[len(seconds) // 2]} s (median), {seconds[-1]} s at most' if seconds else ''))
    if options.get('wrong'):        # a trial of the judge succeeds when it saw the wrong
        return 0 if total['seen'] and seconds else 1
    # 1: a life is red. 2: no life has a verdict, so nothing was judged
    return 1 if total['red'] else 0 if seconds else 2


if __name__ == '__main__':
    if sys.argv[1] == 'in':
        inner(sys.argv[2], int(sys.argv[3]), sys.argv[4], json.loads(sys.argv[5]))
    else:
        sys.exit(main(sys.argv[1:]))
