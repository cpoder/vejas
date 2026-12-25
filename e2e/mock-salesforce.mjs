// A stand-in for Salesforce, zero deps: the OAuth2 token, Bulk API 2.0 query and
// ingest jobs, and the describe of an object. It plays what an org does with the
// rows (refused ones, upsert, empty cells, #N/A) and, on demand, what a network
// and a busy org do. No real org is involved.
//
// node e2e/mock-salesforce.mjs   (PORT=9099, HOST=127.0.0.1, TOTAL=250 by default)
//
// POST /control   starts again with what the body says:
//   {total, jobSecs, refuse: [names], endsAs: "Failed", doneRows, rows: [...],
//    faults: {token|create|upload|close|state|page|list|describe: [...]}}
//   A fault is taken for one request of its step, in order: null (none), a
//   status (503, 429 with Retry-After, 401, 403, 404...), "lost" (nothing is done
//   and the connection is closed), "lost-after" (done, then closed), "mute".
// GET /control    {records, jobs, seen, logins}

import { createServer } from 'node:http';
import { connect } from 'node:net';

const PORT = Number(process.env.PORT || 9099);
const HOST = process.env.HOST || '127.0.0.1';

let org;
function reset(c = {}) {
  const total = c.total ?? Number(process.env.TOTAL || 250);
  org = {
    jobSecs: 0, refuse: [], faults: {}, ...c,
    // One name has a comma and a quote, to exercise CSV quoting.
    rows: c.rows ?? Array.from({ length: total }, (_, i) => ({
      Id: `003${String(i).padStart(15, '0')}`,
      Name: i === 3 ? 'Doe, "Jack" Jr' : `Contact ${i}`,
      Email: `c${i}@example.com`,
    })),
    jobs: {}, records: {}, seen: [], logins: 0, made: 0,
  };
}
reset();

const describes = {
  Contact: [
    { name: 'Id', type: 'id' }, { name: 'Name', type: 'string' }, { name: 'Email', type: 'email' },
    { name: 'IsActive__c', type: 'boolean' }, { name: 'Score__c', type: 'double' }, { name: 'Note__c', type: 'textarea' },
    { name: 'AccountId', type: 'reference', relationshipName: 'Account', referenceTo: ['Account'] },
  ],
  Account: [{ name: 'Name', type: 'string' }, { name: 'NumberOfEmployees', type: 'int' }],
};

const csvField = (v) => (/[",\r\n]/.test(v) ? `"${v.replace(/"/g, '""')}"` : v);
const toCsv = (head, rows) => [head, ...rows].map((r) => r.map(csvField).join(',')).join('\n') + '\n';
function parseCsv(text) {
  const out = [];
  let row = [], field = '', quoted = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (quoted) {
      if (c !== '"') field += c;
      else if (text[i + 1] === '"') { field += '"'; i++; }
      else quoted = false;
    } else if (c === '"') quoted = true;
    else if (c === ',') { row.push(field); field = ''; }
    else if (c === '\n') { row.push(field); out.push(row); row = []; field = ''; }
    else field += c;
  }
  return out;
}

// Processes an ingest job's rows, once.
function apply(job) {
  if (job.state !== 'UploadComplete' && job.state !== 'InProgress') return;
  const [head, ...rows] = parseCsv(job.csv);
  const upTo = org.endsAs ? org.doneRows ?? 0 : rows.length;
  job.head = head;
  job.processed = upTo;
  job.failed = [];
  job.unprocessed = rows.slice(upTo);
  for (const cells of rows.slice(0, upTo)) {
    const row = Object.fromEntries(head.map((h, i) => [h, cells[i]]));
    if (org.refuse.includes(row.Name)) { job.failed.push(cells); continue; }
    const key = job.operation === 'upsert' ? row[job.externalIdFieldName] : row.Id;
    const id = job.operation === 'insert' || key === undefined ? `001${String(++org.made).padStart(15, '0')}` : String(key);
    if (job.operation === 'delete') { delete org.records[id]; continue; }
    const record = (org.records[id] ??= {});
    for (const [k, v] of Object.entries(row)) {
      if (v === '#N/A') record[k] = null;
      else if (v !== '') record[k] = v; // an empty cell is ignored
    }
  }
  job.state = org.endsAs ?? 'JobComplete';
}

const info = (job) => ({
  id: job.id, state: job.state, operation: job.operation, object: job.object,
  numberRecordsProcessed: job.processed ?? 0, numberRecordsFailed: job.failed?.length ?? 0,
  ...(job.state === 'Failed' ? { errorMessage: 'InvalidBatch : the job failed' } : {}),
});

function send(res, code, body, headers = {}) {
  const text = typeof body === 'string' ? body : JSON.stringify(body);
  res.writeHead(code, { 'content-type': typeof body === 'string' ? 'text/csv' : 'application/json', ...headers });
  res.end(text);
}

// Answers a request of `step` with its next fault, or with what `act` gives.
function answer(req, res, step, act) {
  const fault = org.faults[step]?.shift();
  if (fault === 'mute') return;
  if (fault === 'lost') return req.socket.destroy();
  if (typeof fault === 'number') {
    const code = { 403: 'REQUEST_LIMIT_EXCEEDED', 401: 'INVALID_SESSION_ID' }[fault] ?? 'SERVER_UNAVAILABLE';
    return send(res, fault, [{ errorCode: code, message: `status ${fault}` }], fault === 429 ? { 'Retry-After': '2' } : {});
  }
  const [status, body, headers] = act();
  if (fault === 'lost-after') return req.socket.destroy();
  send(res, status, body, headers);
}

function handle(req, res, sent) {
  // A forward proxy is given the whole URL: only its path counts here.
  const url = new URL(req.url, `http://${HOST}:${PORT}`);
  const p = url.pathname;
  if (p === '/control') {
    if (req.method === 'POST') reset(JSON.parse(sent || '{}'));
    return send(res, 200, { records: org.records, jobs: org.jobs, seen: org.seen, logins: org.logins });
  }
  org.seen.push(`${req.method} ${p}${url.search}`);
  if (p === '/services/oauth2/token') {
    return answer(req, res, 'token', () => {
      if (org.login) return [400, { error: org.login, error_description: 'authentication failure' }];
      org.logins++;
      return [200, { access_token: `token-${org.logins}`, instance_url: `http://${HOST}:${PORT}`, token_type: 'Bearer' }];
    });
  }
  if (!/^Bearer (token-\d+|fixed-token)$/.test(req.headers.authorization || '')) {
    return send(res, 401, [{ errorCode: 'INVALID_SESSION_ID' }]);
  }
  const [root, kind, id, part] = p.split('/').slice(4); // /services/data/vXX.0/…
  if (root === 'sobjects') {
    return answer(req, res, 'describe', () => (describes[kind] ? [200, { name: kind, fields: describes[kind] }] : [404, [{ errorCode: 'NOT_FOUND' }]]));
  }
  if (req.method === 'POST') {
    return answer(req, res, 'create', () => {
      const asked = JSON.parse(sent);
      const job = { ...asked, kind, id: `750${String(Object.keys(org.jobs).length).padStart(15, '0')}`, state: kind === 'query' ? 'UploadComplete' : 'Open', began: Date.now() };
      if (kind === 'query') job.object = /\bfrom\s+(\w+)/i.exec(asked.query)?.[1];
      org.jobs[job.id] = job;
      return [200, info(job)];
    });
  }
  const job = org.jobs[id];
  if (!job) return send(res, 404, [{ errorCode: 'NOT_FOUND' }]);
  if (req.method === 'PUT') {
    return answer(req, res, 'upload', () => {
      if (job.csv !== undefined) return [400, [{ errorCode: 'CLIENTINPUTERROR', message: 'the job has its data' }]];
      job.csv = sent;
      return [201, ''];
    });
  }
  if (req.method === 'PATCH') {
    const to = JSON.parse(sent).state;
    return answer(req, res, to === 'Aborted' ? 'abort' : 'close', () => {
      const may = to === 'Aborted' ? !['JobComplete', 'Failed', 'Aborted'].includes(job.state) : job.state === 'Open';
      if (!may) return [400, [{ errorCode: 'INVALIDJOBSTATE', message: `the job is ${job.state}` }]];
      // Aborted before it was processed: every row that was uploaded is unprocessed.
      if (to === 'Aborted' && job.csv !== undefined) [job.head, ...job.unprocessed] = parseCsv(job.csv);
      job.state = to;
      job.began = Date.now();
      // The job runs on in the org, polled or not.
      if (to === 'UploadComplete') setTimeout(() => apply(job), org.jobSecs * 1000).unref();
      return [200, info(job)];
    });
  }
  if (part === 'results') {
    return answer(req, res, 'page', () => {
      const max = Number(url.searchParams.get('maxRecords') || 10000);
      const at = Number(url.searchParams.get('locator') || 0);
      const slice = org.rows.slice(at, at + max);
      const next = at + slice.length < org.rows.length ? String(at + slice.length) : 'null';
      const head = Object.keys(org.rows[0] ?? { Id: '' });
      return [200, toCsv(head, slice.map((r) => head.map((h) => r[h]))), { 'Sforce-Locator': next }];
    });
  }
  if (part === 'failedResults') {
    // The org's own order of columns is not the upload's.
    return answer(req, res, 'list', () => [200, toCsv(['sf__Id', 'sf__Error', ...[...(job.head ?? [])].reverse()],
      (job.failed ?? []).map((c) => ['', 'REQUIRED_FIELD_MISSING:Required fields are missing: [BillingCountry]:--', ...[...c].reverse()]))]);
  }
  if (part === 'unprocessedrecords') {
    return answer(req, res, 'list', () => [200, toCsv(job.head ?? [], job.unprocessed ?? [])]);
  }
  return answer(req, res, 'state', () => {
    const run = Date.now() - job.began >= org.jobSecs * 1000;
    if (job.kind === 'query' && job.state === 'UploadComplete') job.state = run ? org.endsAs ?? 'JobComplete' : 'InProgress';
    if (job.kind === 'ingest' && run) apply(job);
    return [200, info(job)];
  });
}

const server = createServer((req, res) => {
  const chunks = [];
  req.on('data', (c) => chunks.push(c));
  req.on('end', () => handle(req, res, Buffer.concat(chunks).toString()));
});
// As a proxy asked for a tunnel: whatever the host, the tunnel ends here.
server.on('connect', (req, socket, head) => {
  const through = connect(PORT, HOST, () => {
    socket.write('HTTP/1.1 200 Connection established\r\n\r\n');
    through.write(head);
    socket.pipe(through).pipe(socket);
    org.seen.push(`CONNECT ${req.url}`);
  });
  through.on('error', () => socket.destroy());
  socket.on('error', () => through.destroy());
});
server.listen(PORT, HOST, () => console.log(`mock Salesforce Bulk 2.0 on http://${HOST}:${PORT}`));
