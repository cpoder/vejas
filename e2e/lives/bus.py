# What the harness of lives.py needs of NATS, in Python's own library: a client,
# one connection to each server of the cluster, and the record of what a stream
# stored.
import base64, itertools, json, os, socket, struct, threading
from concurrent.futures import Future, TimeoutError as Late

PORT = 32960      # where each server of a life listens for clients


class Nats:
    """One connection to one server. ask() publishes and hands back the answer to come."""

    def __init__(self, host, port=PORT, wait=1.5):
        self.socket = socket.create_connection((host, port), wait)
        self.reader = self.socket.makefile('rb')
        self.reader.readline()                                    # INFO
        self.inbox = b'_INBOX.' + os.urandom(6).hex().encode()
        self.numbers, self.asked = itertools.count(1), {}
        self.lock, self.dead = threading.Lock(), False
        self.socket.sendall(b'CONNECT {"verbose":false,"pedantic":false,"headers":true,"no_responders":true,"protocol":1}\r\nPING\r\n')
        while self.reader.readline().strip() != b'PONG':
            pass
        self.socket.sendall(b'SUB ' + self.inbox + b'.* 1\r\n')
        self.socket.settimeout(None)
        # a server that is frozen reads nothing: a send gives up after three seconds
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, struct.pack('ll', 3, 0))
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        try:
            while True:
                line = self.reader.readline()
                if not line:
                    break
                if line[:4] == b'PING':
                    self._send(b'PONG\r\n')
                elif line[:4] == b'MSG ' or line[:5] == b'HMSG ':
                    words = line.split()
                    body = self.reader.read(int(words[-1]) + 2)[:-2]
                    answer = self.asked.pop(words[1], None)
                    if answer is None:
                        continue
                    # headers and nothing after them: nobody listens on that subject
                    if words[0] == b'HMSG' and int(words[-2]) == len(body):
                        answer.set_result({'error': {'code': 503, 'description': 'no responders'}})
                        continue
                    if words[0] == b'HMSG':
                        body = body[int(words[-2]):]
                    try:
                        answer.set_result(json.loads(body))
                    except ValueError:
                        answer.set_result({'raw': body})
        except (OSError, ValueError):
            pass
        self.dead = True

    def _send(self, data):
        with self.lock:
            self.socket.sendall(data)

    def ask(self, subject, data=b'', message_id=None):
        """Publish, with the id by which the stream knows a copy, and return a Future of the answer."""
        reply = self.inbox + b'.%d' % next(self.numbers)
        answer = self.asked[reply] = Future()
        if message_id:
            headers = b'NATS/1.0\r\nNats-Msg-Id: ' + message_id.encode() + b'\r\n\r\n'
            self._send(b'HPUB %s %s %d %d\r\n' % (subject.encode(), reply, len(headers), len(headers) + len(data))
                       + headers + data + b'\r\n')
        else:
            self._send(b'PUB %s %s %d\r\n' % (subject.encode(), reply, len(data)) + data + b'\r\n')
        return answer

    def close(self):
        self.dead = True
        try:
            self.socket.close()
        except OSError:
            pass


class Bus:
    """The cluster as the harness reaches it: one connection for each server, those in trouble left aside."""

    def __init__(self, hosts):
        self.hosts, self.in_trouble, self.connections, self.lock = hosts, set(), {}, threading.Lock()

    def connection(self, number):
        with self.lock:
            connection = self.connections.get(number)
            if connection is None or connection.dead:
                connection = self.connections[number] = Nats(self.hosts[number])
            return connection

    def up(self):
        return [number for number in self.hosts if number not in self.in_trouble]

    def request(self, subject, data=b'', message_id=None, wait=3):
        """The answer as JSON, or {'error': {'code': 0}} when none came."""
        for number in self.up() or list(self.hosts):
            try:
                return self.connection(number).ask(subject, data, message_id).result(wait)
            except (OSError, Late):
                connection = self.connections.get(number)
                if connection:
                    connection.close()
        return {'error': {'code': 0, 'description': 'no answer'}}

    def api(self, subject, body=None, wait=3):
        """A request to JetStream."""
        return self.request('$JS.API.' + subject, json.dumps(body).encode() if body is not None else b'', wait=wait)


class Record:
    """What one stream stored, read from the stream itself as the life goes."""

    def __init__(self, bus, name):
        self.bus, self.name = bus, name
        self.seen = 0          # the last sequence read
        self.messages = {}     # sequence -> (subject, data, headers, time)
        self.gone = []         # sequences that the stream no longer had when they were read
        self.went_back = 0     # times the stream's last sequence was below one already read
        self.lock = threading.Lock()

    def poll(self):
        """Read what is new. False when the stream did not answer to the end."""
        with self.lock:
            state = self.bus.api('STREAM.INFO.' + self.name, wait=2).get('state')
            if not state:
                return False
            last = state['last_seq']
            if last < self.seen:
                self.went_back += 1
                self.seen = last
            first = max(state['first_seq'], self.seen + 1)
            self.gone += range(self.seen + 1, first)
            try:
                connection = self.bus.connection(self.bus.up()[0])
                for start in range(first, last + 1, 64):
                    asked = [(sequence, connection.ask('$JS.API.STREAM.MSG.GET.' + self.name, b'{"seq":%d}' % sequence))
                             for sequence in range(start, min(start + 64, last + 1))]
                    for sequence, answer in asked:
                        reply = answer.result(3)
                        message = reply.get('message')
                        if message:
                            self.messages[sequence] = (
                                message['subject'], base64.b64decode(message.get('data', '')),
                                base64.b64decode(message.get('hdrs', '')).decode(errors='replace'), message['time'])
                        elif reply.get('error', {}).get('err_code') == 10037:     # no message at this sequence
                            self.gone.append(sequence)
                        else:
                            return False
                        self.seen = sequence
            except (OSError, Late, IndexError):
                return False
            self.seen = max(self.seen, last)
            return True
