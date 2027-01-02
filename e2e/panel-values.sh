#!/bin/bash
# The panel keeps what a value was: which fields a value's editor offers, and
# what is sent for what is typed in them. A value of the environment takes no
# typing, and says its name and its file. And what it says of a change: the
# fields that move, the files that wait for a reload, the day of a time, what
# differs between two topologies. And when it asks for the token to read. The
# panel's own script runs under node.
#   e2e/panel-values.sh      (needs node)
set -uo pipefail
cd "$(dirname "$0")/.."
command -v node > /dev/null || { echo "node is needed: the panel's own script is run" >&2; exit 1; }
node - core/src/panel.html <<'JS'
const page = require('fs').readFileSync(process.argv[2], 'utf8');
const at = mark => { const i = page.indexOf(mark); if (i < 0) throw new Error('no ' + mark); return i; };
const oneLine0 = re => re.exec(page)[0];
const code = [/^const show = .*$/m, /^const trunc = .*$/m].map(re => re.exec(page)[0]).join('\n')
  + '\n' + page.slice(at('// Values:'), at('// (end of values)'))
  + '\n' + /^function lineDiff[\s\S]*?\n}$/m.exec(page)[0];
const {editorLines, valueLines, fieldText, typedValue, itemLines, lineDiff} =
  new Function(code + '\nreturn {editorLines, valueLines, fieldText, typedValue, itemLines, lineDiff};')();

let failed = 0;
const is = (name, got, want) => {
  const g = JSON.stringify(got), w = JSON.stringify(want);
  if (g === w) return console.log('  ✓ ' + name);
  failed = 1; console.log(`  ✗ ${name}: ${g}, not ${w}`);
};
const refused = f => { try { f(); return false; } catch { return true; } };

// what an `api` flow answers the sample, on the flow's page
const oneLine = re => re.exec(page)[0];
const sampleAnswer = new Function([
  oneLine(/^const esc = .*$/m), oneLine(/^const keyAsRead = .*$/m), oneLine(/^const isSecretKey = .*$/m),
  "const SECRET_KEY_PATTERN = 'password';",
  page.slice(at('// A path to a value'), at('const masked = ')), oneLine(/^const masked = .*$/m),
  page.slice(at('// What an `api` flow answers the sample'), at('// end of the sample answer')),
  'return sampleAnswer;'].join('\n'))();
const responds = {steps: [{kind: 'respond'}]}, sample = {input: {}};
const answered = preview => sampleAnswer(responds, sample, preview).replace(/<[^>]*>/g, '|').split('|').filter(Boolean);
is('an answer: its status and its value', answered({respond: {status: 201, body: {id: 1}}}),
  ['What the sample answers', 'Status ', '201', '.', '{\n  &quot;id&quot;: 1\n}']);
is('a text under a type of its own shows as its lines', answered({respond: {status: 200, body: 'id;n\n1;2', type: 'text/csv; charset=utf-8'}}),
  ['What the sample answers', 'Status ', '200', ', ', 'text/csv; charset=utf-8', '.', 'id;n\n1;2']);
is('bytes are said to be in base64', answered({respond: {status: 200, body: 'AAH/', type: 'application/pdf', base64: true}}).slice(-4),
  [', ', 'application/pdf', ', given in base64.', 'AAH/']);
is('a credential is masked as in a sample emit', answered({respond: {status: 200, body: {password: 'x'}}}).at(-1),
  '{\n  &quot;password&quot;: &quot;hidden&quot;\n}');
is('a sample the flow does not answer', answered({respond: null}), ['With the sample event, it answers nothing.']);
is('a flow that never answers shows nothing', sampleAnswer({steps: [{kind: 'emit'}]}, sample, {respond: null}), '');
is('a flow that answers only under a rule', sampleAnswer({rules: [{then: ['respond 200']}]}, sample, {respond: null}) !== '', true);
is('a run that failed shows no answer', sampleAnswer(responds, sample, {respond: null, error: 'x'}), '');
is('no sample: nothing about an answer', sampleAnswer(responds, {}, {respond: null}), '');

// a value, what is typed after what its field shows, what is sent
for (const [name, value, typed, sent] of [
  ['a list of texts gains a text', ['Paris', 'Lyon'], ', Metz', ['Paris', 'Lyon', 'Metz']],
  ['a list of texts that read as numbers stays texts', ['12', 'b'], ', 7', ['12', 'b', '7']],
  ['a list of numbers gains a number', [1, 2.5], ', 3', [1, 2.5, 3]],
  ['a text keeps a bar', 'a|b', '|c', 'a|b|c'],
  ['a text keeps a comma and its end spaces', ' Lyon, Rhône ', 'x', ' Lyon, Rhône x'],
  ['a number stays a number', 12, '5', 125],
  ['a boolean stays a boolean', true, '', true],
]) is(name, typedValue(value, fieldText(value) + typed), sent);
is('false is the boolean', typedValue(true, 'false'), false);
is('a text that reads as a boolean stays a text', typedValue('yes', 'true'), 'true');
is('a number refuses a word', refused(() => typedValue(12, 'twelve')), true);
is('a list of numbers refuses a word', refused(() => typedValue([1], '1, two')), true);

// what the environment gives takes no typing; the rest of its table does
const prod = (at, name) => ({at, name, file: 'environments/prod.json'});
const typed = (value, from, kind = 'constant') => valueLines({value, kind, from}).map(l => [l.label, l.edit, l.given.map(f => f.name)]);
is('the whole value', typed('https://prod', [prod('', 'erp/url')]), [[null, false, ['erp/url']]]);
is('one row of a table', typed({a: 'x', b: 'y'}, [prod('a', 'erp/a')]), [['a', false, ['erp/a']], ['b', true, []]]);
is('a row named as the start of another', typed({a: 'x', ab: 'y'}, [prod('a', 'erp/a')]).map(l => l[1]), [false, true]);
is('a part inside a row', typed({n: [1, 443], m: 2}, [prod('n.1', 'erp/port')]), [['n', false, ['erp/port']], ['m', true, []]]);
is('one item of a list on one line', typed(['a', 'b'], [prod('1', 'erp/site')]), [[null, false, ['erp/site']]]);
const rules = {out: {map: {id: 'a', url: 'b'}}};
is('one rule of a mapping', typed(rules, [prod('out.map.url', 'erp/url')], 'mapping'), [['out.id', true, []], ['out.url', false, ['erp/url']]]);
is('a table of values alone', typed({a: 'x'}, undefined), [['a', true, []]]);
const originHtml = new Function(oneLine0(/^const esc = .*$/m) + '\n' + /^function originHtml[\s\S]*?\n}$/m.exec(page)[0] + '\nreturn originHtml;')();
const origins = (from, path) => originHtml(from, path).replace(/<\/span><span>/g, '|').replace(/<[^>]*>/g, '');
is('a value says its name and its file', origins([prod('', 'erp/url')], ''), 'erp/url, environments/prod.json');
is('a variable in place of the file', origins([{at: '', name: 'erp/url', variables: ['VEJAS_CONFIG_ERP_URL']}], ''), 'erp/url, VEJAS_CONFIG_ERP_URL');
is('a file and two variables', origins([{at: '', name: 'erp', file: 'environments/prod.json', variables: ['VEJAS_CONFIG_ERP_PAGE', 'VEJAS_CONFIG_ERP_URL']}], ''),
  'erp, environments/prod.json, VEJAS_CONFIG_ERP_PAGE and VEJAS_CONFIG_ERP_URL');
is('a part says its place', origins([prod('n.1', 'erp/port')], 'n'), '1: erp/port, environments/prod.json');
is('a long table says how many more', origins([1, 2, 3, 4, 5].map(i => prod('k' + i, 'v' + i)), '').split('|').at(-1), 'and 2 more');

// which values take typing, on one line
const lines = (value, kind = 'constant') => editorLines({value, kind}).map(l => [l.key, l.edit]);
for (const [name, value, edit] of [
  ['texts', ['a', 'b c'], true],
  ['numbers', [1, 2], true],
  ['one item with a comma', ['Paris', 'Lyon, Rhône'], false],
  ['an empty item', ['a', ''], false],
  ['a space at the start', [' Nice'], false],
  ['a space at the end', ['Nice '], false],
  ['a line break', ['a\nb'], false],
  ['texts and numbers', ['a', 1], false],
  ['booleans', [true], false],
  ['a null', [null], false],
  ['entries', [{a: 1}], false],
  ['lists', [['a']], false],
  ['no item', [], false],
]) is('a list of ' + name, lines(value), [[null, edit]]);
is('a mapping: each rule keeps its type', lines({city: 'a.b|c', rank: 12, on: true, paths: ['a', 'b'],
  odd: ['a, b'], lines: {each: 'x', map: {sku: 'a', qty: 2, alt: ['q', 'r']}}}, 'mapping'),
  [['city', true], ['rank', true], ['on', true], ['paths', true], ['odd', false],
   ['lines/map/sku', true], ['lines/map/qty', true], ['lines/map/alt', true]]);
is('a table: a list or a table in a row is changed in the code',
  lines({p1: 'high', n: 3, l: ['a'], t: {a: 1}}, 'table'), [['p1', true], ['n', true], ['l', false], ['t', false]]);

is('a list read only: one item a line', itemLines(['Lyon, Rhône', '', ' Nice ']), '"Lyon, Rhône"\n""\n" Nice "');
is('no item reads as no item', itemLines([]), '[]');

// what saving over a file changes in it, as a review shows a change
const diff = (before, after) => lineDiff(before, after).map(([op, [text]]) => op + text);
const file = n => Array.from({length: n}, (_, i) => 'L' + (i + 1)).join('\n');
is('a line changed, three around it', diff(file(9), file(9).replace('L5', 'five')),
  ['@ line 2', ' L2', ' L3', ' L4', '-L5', '+five', ' L6', ' L7', ' L8']);
is('two changes far apart: two parts', diff(file(20), 'new\n' + file(20).replace('\nL18', '')),
  ['@ line 1', '+new', ' L1', ' L2', ' L3', '@ line 15', ' L15', ' L16', ' L17', '-L18', ' L19', ' L20']);
is('the same text: no line', diff('a\nb', 'a\nb'), []);

// what is said of a change and of files that wait
const one = re => re.exec(page)[0];
const fn = name => one(new RegExp('^(async )?function ' + name + '\\([\\s\\S]*?\\n}$', 'm'));
const line = name => one(new RegExp('^const ' + name + ' = [\\s\\S]*?;$', 'm'));
const all = page.split('\n'), from = prefix => all.findIndex(l => l.startsWith(prefix));
const said = [
  'const SECRET_KEY_PATTERN = "password|token|secret|authorization";', 'const icon = () => "";',
  ...['esc', 'uniq', 'plural', 'show', 'trunc', 'waitsSays', 'savedSays', 'unitRuns', 'rowTime'].map(line),
  all.slice(from('const keyAsRead = '), from('const masked = ') + 1).join('\n'),
  one(/^const clock = [\s\S]*?\n};$/m), line('when'),
  ...['unitStatus', 'emitSummary', 'diffValues', 'diffLine', 'waitsLine', 'unitMarks', 'changedUnits', 'foundLine', 'cutLine', 'unreadLine', 'rankOf', 'messagesOf', 'flowLevels', 'rowHtml', 'stillHeld', 'reviewDelta'].map(fn),
  ...['shortName', 'unitName', 'messageOf', 'unitHtml', 'keptLine'].map(line),
].join('\n');
const P = new Function('const unitsRun = () => [{file: "/w/packages/p/connectors/a.vjs"}, {file: "/w/connectors/a.vjs"}];\n' + said + '\nreturn {unitStatus, diffLine, waitsLine, changedUnits, clock, rowTime, when, savedSays, unitRuns, foundLine, cutLine, unreadLine, rowHtml, keptLine, reviewDelta};')();

const run = (payload, options) => ({emits: [{subject: 'vx.out', payload, ...(options ? {options} : {})}]});
const text = (before, after, hide) => P.diffLine({before, after}, hide).replace(/<svg.*?<\/svg>|<[^>]+>/g, '').replace(/ +/g, ' ');
const fields = (n, v) => Object.fromEntries(Array.from({length: n}, (_, i) => ['f' + i, v + i]));
const five = text(run(fields(5, 10)), run(fields(5, 20)));
is('five changed fields are all shown', [0, 1, 2, 3, 4].every(i => five.includes(`f${i} 1${i} `)) && !five.includes('more'), true);
const many = text(run(fields(14, 10)), run(fields(14, 20)));
is('of fourteen, twelve and how many more', [many.split(';').length, many.includes('f11'), many.includes('f12'), many.endsWith('and 2 more fields')], [13, true, false, true]);
is('a key by its name, and no hidden value', text(run({a: 1}, {key: 'dhl'}), run({a: 1}, {key: 'ups'})), 'key dhl ups');
is('a header by its name, beside a field', text(run({a: 1}, {headers: {region: 'eu'}}), run({a: 2}, {headers: {region: 'us'}})),
  'a 1 2; header region eu us');
is('a header that names a credential is hidden', text(run({a: 1}, {headers: {Authorization: 'made-1'}}), run({a: 1}, {headers: {Authorization: 'made-2'}})),
  'header Authorization hidden hidden');
is('a masked field stays hidden', text(run({token: 'made-1'}), run({token: 'made-2'})), 'token hidden hidden');
is('what differs is masked: said so', text({emits: [{subject: 's', payload: 'x'}], n: 1}, {emits: [{subject: 's', payload: 'x'}], n: 2}), 'a hidden value changes');

is('one file waits', P.waitsLine(['flow:orders']), '1 file changed on the disk and waits for a reload: orders.');
is('several', P.waitsLine(['flow:fraud', 'connector:shop:crm']), '2 files changed on the disk and wait for a reload: fraud, shop:crm.');
is('none', P.waitsLine([]), '');

const unit = (file, loaded, more) => ({file, loaded, ...more});
const topo = (flows, services, not_reloaded = []) => ({flows, connectors: [], services, not_reloaded});
const before = topo([unit('/r/flows/a.vjs', '1'), unit('/r/flows/b.vjs', '1', {started_at: 5})], [{file: '/r/services/s.vjs', at: '1'}]);
is('a unit restarted on the same file has not changed', P.changedUnits(before,
  topo([unit('/r/flows/a.vjs', '1'), unit('/r/flows/b.vjs', '1', {started_at: 9})], [{file: '/r/services/s.vjs', at: '1'}])), []);
is('a file, a version, a service, a new unit and a wait', P.changedUnits(before,
  topo([unit('/r/flows/a.vjs', '2'), unit('/r/flows/b.vjs', '1', {version: {revision: 3}}), unit('/r/flows/c.vjs', '1')],
    [{file: '/r/services/s.vjs', at: '2'}], ['flow:a'])),
  ['/r/flows/a.vjs', '/r/flows/b.vjs', '/r/services/s.vjs', '/r/flows/c.vjs', 'flow:a']);

const now = new Date(2026, 11, 26, 0, 30), day = (d, h) => new Date(2026, 11, d, h, 27, 35).getTime() / 1000;
is('today by its hour', P.clock(day(26, 0), now), '00:27:35');
is('yesterday', P.clock(day(25, 1), now), 'yesterday at 01:27:35');
is('an older day', P.clock(day(24, 1), now), '24 Dec at 01:27:35');
is('in a list, the day above the hour', [P.rowTime(day(26, 0), now), P.rowTime(day(25, 1), now), P.rowTime(day(24, 1), now)],
  ['00:27:35', '<small>yesterday</small><br>01:27:35', '<small>24 Dec</small><br>01:27:35']);
for (const [name, unit, runs] of [
  ['running and failing', {status: 'running', health: 'failing'}, true],
  ['holding a message', {status: 'held', health: 'held'}, true],
  ['standing by', {status: 'standby (held elsewhere)', health: 'standby'}, true],
  ['serving', {status: 'serving (api)'}, true],
  ['failed', {status: 'failed'}, false],
  ['stopped', {status: 'stopped'}, false],
  ['restarting', {status: 'restarting'}, false],
  ['still starting', {status: 'starting'}, false],
  ['that waits for the run it replaces', {status: 'waiting'}, false],
  ['with no unit', null, false],
]) is('a unit ' + name + (runs ? ' runs' : ' does not run'), P.unitRuns(unit), runs);
is('a unit by its file from the root, the shorter of two, or by its whole path',
  ['connectors/a.vjs', 'packages/p/connectors/a.vjs', '/w/connectors/a.vjs', 'connectors/b.vjs'].map(f => P.unitStatus(f)?.file ?? null),
  ['/w/connectors/a.vjs', '/w/packages/p/connectors/a.vjs', '/w/connectors/a.vjs', null]);
is('live only when it runs', [true, false, 'waits'].map(runs => P.savedSays('X', 'flow', runs)),
  ['X is live. The flow reloaded.', 'X is saved. The flow does not run: see its page.',
   'X is saved. The flow takes it once the run it replaces has ended.']);
const events = n => Array.from({length: n}, (_, i) => ({trace_id: String(i)}));
is('of fifty events found, twenty are listed', P.foundLine({traces: events(20), found: 50}, 'X'), '20 of 50 events that mention “X”, the newest first');
is('all of them listed', P.foundLine({traces: events(3), found: 3}, 'X'), '3 events mention “X”');
is('long messages are said', [P.cutLine({cut: 0}), P.cutLine({cut: 3}).replace(/<[^>]+>/g, '')],
  ['', 'Of the steps searched, 3 carried a long message: the record keeps the first 2 KB of it, and what comes after is not searched.']);
is('one event found', P.foundLine({traces: events(1), found: 1}, 'X'), '1 event mentions “X”');
is('steps not read are said', [P.unreadLine({}), P.unreadLine({unread: 2}).replace(/<[^>]+>/g, '')],
  ['', '2 steps of these events were not read: an event that failed there still shows a tick.']);
const sent = P.rowHtml({id: 'e', ts: 0, ok: true, failed: null, hops: [
  {flow: 'flow:fan', seq: 1, stream_seq: 1, ok: true, subject: 'vx.in', emits: Array(300).fill('vx.fan.out').concat('vx.fan.done')}]});
is('a subject sent to several times says how many', [sent.includes('vx.fan.out × 300<'), sent.includes('vx.fan.done<')], [true, true]);
is('how far the list goes', P.keptLine(''), 'The runtime keeps at hand the last 100 steps at most, since it started. Find an older event above.');
const drawn = {proposals: new Map(), dlq: new Set([3, 4]), upTo: 4};
const fresh = seqs => P.reviewDelta(drawn, {proposals: [], dlq: seqs.map(seq => ({seq})), letters: 9}).fresh;
is('a letter that enters from below is not new, one past the last is', [fresh([4, 3, 2]), fresh([5, 4, 3])], [0, 1]);
// what is said of a unit that waits, after a silence, and of letters handled elsewhere
const later = new Function('S', 'typed', 'on', [
  'let SHOWN = {page: "flow", arg: "a"}, R = SHOWN, PAGE = {file: "flows/a.vjs"}, SEEN = on.seen, REVIEW = on.review;',
  'const DRAWN_ONCE = ["flow"], typing = () => typed, sayNothing = () => {}, markMap = () => {}, markUnit = () => {};',
  'const loadCore = async () => { SEEN = S.topo; }, render = async () => on.drawn++, sayChanged = () => on.said++;',
  'const pollReview = () => {}, pollEvents = () => {}, pollEvictions = () => {}, getJSON = async () => S.topo;',
  'const $ = q => on.page[q];',
  ...['unitRuns', 'waitsSays', 'unitOfRoute', 'unitsRun', 'counted', 'drawnFrom'].map(line),
  ...['unitStatus', 'changedUnits', 'unitMarks', 'runsNow', 'approvedSays', 'codeSays', 'lettersLeft', 'answers'].map(fn),
  'return {runsNow, approvedSays, codeSays, lettersLeft, answers};',
].join('\n'));
// a runtime whose reads take a token (ADR-0048): `answers` are what the person
// gives to each question, `taken` the tokens the runtime takes
const reading = new Function('fetch', 'askToken', 'on', [
  'let readToken = "", readAsked = null, SHUT = false, writeToken = "";',
  'const shutReads = () => { SHUT = true; on.shut++; };',
  line('readsRefused'), ...['askReadToken', 'read'].map(fn),
  'return {read, holds: (r, w) => { readToken = r; writeToken = w; }};',
].join('\n'));
function runtime(answers, taken, challenge = 'Bearer realm="vejas-reads"') {
  const on = {asked: [], shut: 0, sent: 0};
  const fetch = async (url, {headers}) => {
    on.sent++;
    const open = taken.includes((headers.Authorization || '').replace('Bearer ', ''));
    return {status: open ? 200 : 401, headers: {get: () => open ? null : challenge}};
  };
  const askToken = async (label, refused) => { on.asked.push([label, refused]); return answers.shift() ?? ''; };
  return {on, taken, ...reading(fetch, askToken, on)};
}
const QUESTION = 'Token to read (VEJAS_READ_TOKEN)';
const three = t => Promise.all(['/topology', '/surface', '/graph'].map(u => t.read(u))).then(all => all.map(r => r.status));

(async () => {
  const open = runtime(['r', 'new'], ['r']);
  is('three reads at once, one question', [await three(open), open.on.asked], [[200, 200, 200], [[QUESTION, false]]]);
  is('the token is kept for the next read', [(await open.read('/dlq')).status, open.on.asked.length], [200, 1]);
  open.taken.splice(0, 1, 'new');
  is('a token changed on the runtime is asked again, said refused',
    [(await open.read('/dlq')).status, open.on.asked.slice(1)], [200, [[QUESTION, true]]]);
  const closed = runtime([], ['r']);
  is('a closed question: the reads that wait get their refusal', [await three(closed), closed.on.asked.length, closed.on.shut], [[401, 401, 401], 1, 1]);
  is('and no read asks again', [(await closed.read('/dlq')).status, closed.on.asked.length], [401, 1]);
  const wrong = runtime(['no', 'r'], ['r']);
  is('a refused token is forgotten and asked again', [await three(wrong), wrong.on.asked], [[200, 200, 200], [[QUESTION, false], [QUESTION, true]]]);
  const queue = runtime(['r'], [], 'Bearer');
  const none = runtime(['r'], [], null);
  is("the queue's 401 does not ask for the read token",
    [(await queue.read('/proposals')).status, (await none.read('/proposals')).status, queue.on.asked, none.on.asked], [401, 401, [], []]);
  const stale = runtime([], ['r']);
  stale.holds('r', 'old');
  is('a write token no longer taken, sent by the caller: the token to read is used',
    [(await stale.read('/proposals', {headers: {Authorization: 'Bearer old'}})).status, stale.on.asked], [200, []]);
  const writer = runtime([], ['w']);
  writer.holds('', 'w');
  is('the write token reads', [(await writer.read('/topology')).status, writer.on.asked], [200, []]);

  const flow = (status, loaded) => ({flows: [unit('/r/flows/a.vjs', loaded, {name: 'flow:a', status})], connectors: []});
  const waits = later({topo: flow('waiting', '1')}, false, {});
  is('a unit that still waits is said to', [await waits.runsNow('flows/a.vjs'), await waits.codeSays('flows/a.vjs'),
    await waits.approvedSays({outcome: 'applied', proposal: {payload: {file: 'flows/a.vjs'}}})],
    ['waits', 'The code is saved. The flow takes it once the run it replaces has ended.',
     'Approved. The flow takes it once the run it replaces has ended.']);
  for (const [name, typed, loaded, want] of [
    ['something typed and the file changed: said', true, '2', [0, 1]],
    ['something typed and the file as drawn: nothing', true, '1', [0, 0]],
    ['nothing typed: drawn again', false, '2', [1, 0]],
  ]) {
    const on = {seen: flow('running', '1'), drawn: 0, said: 0};
    await later({topo: flow('running', loaded)}, typed, on).answers();
    is('after a silence, ' + name, [on.drawn, on.said], want);
  }
  const button = () => ({lastChild: {textContent: ''}, disabled: false});
  const on = {review: {letters: 1}, page: {'#dl-count': {}, '[data-path="/dlq/replay"]:not([data-seq])': button(),
    '[data-path="/dlq/purge"]:not([data-seq])': button()}};
  const shown = () => Object.values(on.page).map(e => [e.textContent ?? e.lastChild.textContent, e.disabled]);
  later({}, false, on).lettersLeft();
  is('one letter left', shown(), [['1', undefined], ['Replay all', false], ['Discard all', false]]);
  on.review.letters = 0;
  later({}, false, on).lettersLeft();
  is('none left: the buttons for all are off', shown().slice(1), [['Replay all', true], ['Discard all', true]]);

  // what the page of a service says of the answers it keeps
  const {keptSentence, keptStep} = new Function([oneLine(/^const plural = .*$/m),
    page.slice(at('// (kept answers)'), at('// (end of kept answers)')), 'return {keptSentence, keptStep};'].join('\n'))();
  is('a service that keeps nothing says nothing', keptSentence({reads: true}), '');
  is('before a call', keptSentence({keeps_secs: 600, from_system: 0, from_kept: 0}), 'Its answers are kept for 10 min.');
  is('since the start', keptSentence({keeps_secs: 600, from_system: 106, from_kept: 1204}),
    'Its answers are kept for 10 min: 1,204 of 1,310 calls since the start were answered so.');
  is('one of them', keptSentence({keeps_secs: 604800, from_system: 1, from_kept: 1}),
    'Its answers are kept for 7 days: 1 of 2 calls since the start was answered so.');
  is('a number that the file does not write', keptSentence({from_system: 1, from_kept: 0}),
    'Its answers are kept: 0 of 1 call since the start was answered so.');
  is('a step that took a kept answer', [keptStep(3200), keptStep(5400000)],
    ['no call: a kept answer, 3 s old', 'no call: a kept answer, 90 min old']);
  process.exit(failed);
})();
JS
