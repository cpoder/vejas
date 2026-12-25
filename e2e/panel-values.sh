#!/bin/bash
# The panel keeps what a value was: which fields a value's editor offers, and
# what is sent for what is typed in them. The panel's own script runs under node.
#   e2e/panel-values.sh      (needs node)
set -uo pipefail
cd "$(dirname "$0")/.."
command -v node > /dev/null || { echo "node is needed: the panel's own script is run" >&2; exit 1; }
node - core/src/panel.html <<'JS'
const page = require('fs').readFileSync(process.argv[2], 'utf8');
const at = mark => { const i = page.indexOf(mark); if (i < 0) throw new Error('no ' + mark); return i; };
const code = [/^const show = .*$/m, /^const trunc = .*$/m].map(re => re.exec(page)[0]).join('\n')
  + '\n' + page.slice(at('// Values:'), at('// (end of values)'))
  + '\n' + /^function lineDiff[\s\S]*?\n}$/m.exec(page)[0];
const {editorLines, fieldText, typedValue, itemLines, lineDiff} =
  new Function(code + '\nreturn {editorLines, fieldText, typedValue, itemLines, lineDiff};')();

let failed = 0;
const is = (name, got, want) => {
  const g = JSON.stringify(got), w = JSON.stringify(want);
  if (g === w) return console.log('  ✓ ' + name);
  failed = 1; console.log(`  ✗ ${name}: ${g}, not ${w}`);
};
const refused = f => { try { f(); return false; } catch { return true; } };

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
process.exit(failed);
JS
