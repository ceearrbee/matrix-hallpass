// SPDX-License-Identifier: AGPL-3.0-or-later
// Browser test of the report script (src/engine/report.js): runs a sample report in headless
// Chrome over the DevTools protocol and checks filters, drill-down, sorting, charts and CSV.
// Needs Node 22+ and Chrome. CHROME is the browser command (default: google-chrome).
import { spawn, execFileSync } from 'node:child_process';
import { mkdirSync, readdirSync, readFileSync, rmSync, realpathSync } from 'node:fs';
import { join } from 'node:path';

if (typeof WebSocket === 'undefined') throw new Error('Node 22 or newer is needed: this Node has no global WebSocket');

const dir = realpathSync('.') + '/target/report-js';
rmSync(dir, { recursive: true, force: true });
mkdirSync(join(dir, 'dl'), { recursive: true });
const sample = join(dir, 'report.html');
execFileSync('cargo', ['test', '--quiet', '--bin', 'matrix-hallpass', 'write_report_sample', '--', '--ignored'],
  { env: { ...process.env, REPORT_SAMPLE: sample }, stdio: 'inherit' });

// In a toolbox the host browser sees /run/host/X as /X.
const hostPath = (p) => p.replace(/^\/run\/host/, '');
const [cmd, ...args] = (process.env.CHROME || 'google-chrome').split(' ');
// Port 0: Chrome picks a free port and writes it to DevToolsActivePort in the profile.
const chrome = spawn(cmd, [...args, '--headless=new', '--disable-gpu', '--no-first-run', '--remote-debugging-port=0',
  `--user-data-dir=${hostPath(join(dir, 'profile'))}`, '--window-size=1000,1400', 'about:blank'], { stdio: 'ignore' });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
// Poll `fn` until it returns something truthy, or give up after `ms` and return the last value.
const until = async (fn, ms = 10000) => {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v || Date.now() > end) return v;
    await sleep(50);
  }
};
let target;
for (let i = 0; i < 60 && !target; i++) {
  await sleep(500);
  const port = (() => { try { return readFileSync(join(dir, 'profile', 'DevToolsActivePort'), 'utf8').split('\n')[0]; } catch { return null; } })();
  if (!port) continue;
  target = await fetch(`http://localhost:${port}/json/list`).then((r) => r.json()).then((l) => l.find((t) => t.type === 'page')).catch(() => null);
}
if (!target) { chrome.kill(); throw new Error('Chrome did not start; set CHROME'); }

const ws = new WebSocket(target.webSocketDebuggerUrl);
await new Promise((r) => ws.addEventListener('open', r));
let id = 0;
const waiting = new Map();
const errors = [];
ws.addEventListener('message', (m) => {
  const msg = JSON.parse(m.data);
  if (msg.id && waiting.has(msg.id)) { waiting.get(msg.id)(msg); waiting.delete(msg.id); }
  if (msg.method === 'Runtime.exceptionThrown') errors.push(msg.params.exceptionDetails.exception?.description);
  if (msg.method === 'Log.entryAdded' && msg.params.entry.level === 'error') errors.push(msg.params.entry.text);
});
const send = (method, params = {}) => new Promise((r) => { const i = ++id; waiting.set(i, r); ws.send(JSON.stringify({ id: i, method, params })); });
const ev = async (expr) => (await send('Runtime.evaluate', { expression: expr, returnByValue: true })).result.result?.value;

let failed = 0;
const check = (name, ok, detail = '') => {
  console.log(`${ok ? 'PASS' : 'FAIL'} ${name}${ok ? '' : ': ' + detail}`);
  if (!ok) failed++;
};
const where = () => ev(`document.getElementById('x-where').textContent`);
const click = (sel, i = 0) => ev(`document.querySelectorAll(${JSON.stringify(sel)})[${i}].dispatchEvent(new MouseEvent('click', {bubbles: true}))`);
const choose = (sel, v) => ev(`(() => { const e = document.querySelector(${JSON.stringify(sel)}); e.value = ${JSON.stringify(v)}; e.dispatchEvent(new Event('change')); })()`);
const count = (sel) => ev(`document.querySelectorAll(${JSON.stringify(sel)}).length`);

try {
await send('Runtime.enable');
await send('Log.enable');
await send('Browser.setDownloadBehavior', { behavior: 'allow', downloadPath: hostPath(join(dir, 'dl')) });
await send('Page.navigate', { url: 'file://' + hostPath(sample) });
await until(() => ev(`document.getElementById('x-where')?.textContent`));

check('script runs under the CSP', await ev(`document.getElementById('static').hidden && !document.getElementById('explore').hidden`));
check('starts on the whole window by week', (await where()).includes('by week'), await where());
check('legend names the setting changes', (await ev(`document.querySelector('#x-chart .legend').textContent`)).includes('Room settings changed'));
check('busy days are listed', /2026-12-10: \d+ joins, 12 over the pending limit/.test(await ev(`document.getElementById('x-busy').textContent`)),
  await ev(`document.getElementById('x-busy').textContent`));
check('time to pass has 8 rows', (await count('#x-times tbody tr')) === 8);
check('hour grid has 7 rows', (await count('#x-hours tbody tr')) === 7);
check('summary names repeat removals', (await ev(`document.getElementById('x-summary').textContent`)).includes('removed by the bot twice'));

await choose('#x-group', 'day');
check('daily view draws the 7-day pass rate', (await count('#x-chart svg.chart path.trend')) === 1);
check('daily view marks busy days', (await count('#x-chart .bar-g .mark')) === 1);
check('daily view marks the setting change', (await count('#x-chart svg.chart line.setting')) === 1);

await choose('#x-group', 'month');
const months = await count('#x-chart .bar-g[role=button]');
await click('#x-chart .bar-g[role=button]', months - 1);
check('a month bar opens by week', (await where()).includes('by week'), await where());
await click('#x-chart .bar-g[role=button]', 0);
check('a week bar opens by day', (await where()).includes('by day'), await where());
await click('#x-back');
check('back returns to weeks', (await where()).includes('by week'), await where());
await click('#x-reset');

const sortState = () => ev(`[...document.querySelectorAll('#x-rooms th[aria-sort]')].map((t) => t.textContent + ' ' + t.getAttribute('aria-sort')).join()`);
check('rooms sort by joins first', (await sortState()).startsWith('Joins'), await sortState());
await click('#x-rooms thead th:nth-child(6) button');
check('a header click sorts by that column', (await sortState()).startsWith('Pass rate'), await sortState());
check('the clicked header keeps the focus', (await ev(`document.activeElement.textContent`)).startsWith('Pass rate'),
  await ev(`document.activeElement.outerHTML`));
// The sample's rooms pass 68% (the formula label) and 66% (Offtopic) of finished checks.
const first = () => ev(`document.querySelector('#x-rooms tbody th').textContent`);
check('the higher pass rate comes first', (await first()).startsWith('=cmd'), await first());
await click('#x-rooms thead th:nth-child(6) button');
check('a second click reverses the order', (await first()).startsWith('Offtopic'), await first());

// A sort on a column that a narrower range drops must fall back to the default sort.
await choose('#x-group', 'day');
const wide = await count('#x-periods thead th');
await click('#x-periods thead th:last-child button');
check('the last period column sorts', (await ev(`document.querySelector('#x-periods th[aria-sort]').textContent`)).startsWith('Setting changes'),
  await ev(`document.querySelector('#x-periods thead').textContent`));
await choose('#x-to', '2026-12-02');
check('a narrower range drops the sorted column without an error', (await count('#x-periods thead th')) < wide
  && (await count('#x-periods th[aria-sort]')) === 1 && (await count('#x-periods tbody tr')) > 0 && errors.length === 0,
  JSON.stringify(errors));
await click('#x-reset');

// A busy day opens as a single day and stays busy: the limit comes from the whole report.
await click('#x-busy li button', 0);
check('a busy day opens that day', (await where()).includes('2026-12-10 to 2026-12-10, by day'), await where());
const busyText = await ev(`document.getElementById('x-busy').textContent`);
check('the day is still busy on its own', /2026-12-10: \d+ joins/.test(busyText), busyText);
// The sample's median day has 13 joins; had the median come from the one day shown, it would be 143.
check('the limit still comes from the whole report', Number(/median day of (\d+)/.exec(busyText)?.[1]) === 13, busyText);
await click('#x-reset');

await click('#x-rooms .csv button');
const files = await until(() => { const f = readdirSync(join(dir, 'dl')).filter((n) => n.endsWith('.csv')); return f.length ? f : null; });
const text = files ? readFileSync(join(dir, 'dl', files[0]), 'utf8') : '';
check('CSV downloads', files?.length === 1, JSON.stringify(files));
check('CSV starts with a byte order mark', text.startsWith('\uFEFF'));
check('CSV quotes formula-like cells', text.includes(`"'=cmd|' /C calc'!A0 (!a:example.org)"`), text);

await click('#x-rooms tbody th button', 0);
check('a room name opens that room', (await where()).includes('Room ID'), await where());
check('one room hides the rooms table', await ev(`document.getElementById('x-rooms').hidden`));

// Offtopic starts 30 days into the window: the days before are missing, not quiet (they would lower the median of 8).
await choose('#x-room', '1');
const late = await ev(`document.getElementById('x-summary').textContent + document.getElementById('x-busy').textContent`);
check('a newer room counts from its own first day', late.includes('Counts start 2026-10-15.') && late.includes('median day of 8,'), late);

// With all rooms, Offtopic's missing days also rule out a comparison that the other room alone would allow.
await click('#x-reset');
await choose('#x-from', '2026-11-01');
const summaryText = () => ev(`document.getElementById('x-summary').textContent`);
check('no comparison while one room lacks the earlier days', !(await summaryText()).includes('days before had'), await summaryText());
await choose('#x-from', '2026-12-01');
check('a comparison once every room has them', (await summaryText()).includes('The 13 days before had'), await summaryText());

// Typed key by key, month 12 passes through 01, which is outside the report. 12/12 reads the
// same in day-first and month-first locales.
await click('#x-reset');
const from = () => ev(`document.getElementById('x-from').value`);
const start = await from();
await ev(`document.getElementById('x-from').focus()`);
for (const c of '12122026') {
  await send('Input.dispatchKeyEvent', { type: 'keyDown', key: c, text: c, code: 'Digit' + c, windowsVirtualKeyCode: c.charCodeAt(0) });
  await send('Input.dispatchKeyEvent', { type: 'keyUp', key: c, code: 'Digit' + c, windowsVirtualKeyCode: c.charCodeAt(0) });
}
check('a typed From date is kept', start !== '2026-12-12' && (await from()) === '2026-12-12' && (await where()).includes('2026-12-12 to'), `${await from()}; ${await where()}`);
// A date left outside the report goes back to the one in use.
await ev(`(() => { const e = document.getElementById('x-from'); e.value = '2020-01-01'; e.dispatchEvent(new Event('change')); e.blur(); })()`);
check('a From date outside the report is put back', (await from()) === '2026-12-12', await from());

// Day 25 typed before month 10 passes To on the way; To must not move.
await click('#x-reset');
await choose('#x-to', '2026-11-20');
await choose('#x-from', '2026-11-15');
await choose('#x-from', '2026-11-25');
await choose('#x-from', '2026-10-25');
check('a typed date that passes To on the way keeps To', (await where()).includes('2026-10-25 to 2026-11-20'), await where());
await choose('#x-from', '2026-12-01');
await ev(`document.getElementById('x-from').dispatchEvent(new Event('blur'))`);
check('a From date after To swaps them when the field is left', (await where()).includes('2026-11-20 to 2026-12-01'), await where());

check('no console errors', errors.length === 0, JSON.stringify(errors));
} catch (e) {
  check('test ran to the end', false, e.stack);
} finally {
  // Browser.close ends Chrome even when CHROME is a wrapper such as host-spawn.
  await Promise.race([send('Browser.close'), sleep(2000)]);
  ws.close();
  chrome.kill();
}
console.log(failed ? `${failed} FAILED` : 'all passed');
process.exit(failed ? 1 : 0);
