// SPDX-License-Identifier: AGPL-3.0-or-later
// Report explorer: filter by room and dates, group by day/week/month, drill into a bar or row,
// sort tables, mark busy days and setting changes, show a 7-day pass rate, save tables as CSV. Reads the JSON in #report-data; builds every node with textContent (no innerHTML).
(() => {
  'use strict';
  const D = JSON.parse(document.getElementById('report-data').textContent);
  const $ = (id) => document.getElementById(id);
  const DAY = 864e5;
  const SVG = 'http://www.w3.org/2000/svg';
  const ix = Object.fromEntries(D.kinds.map((k, i) => [k, i]));
  const zero = () => new Array(D.kinds.length).fill(0);
  const add = (a, b) => { for (let i = 0; i < a.length; i++) a[i] += b[i] || 0; return a; };
  const g = (c, k) => c[ix[k]] || 0;
  const removed = (c) => g(c, 'kicked') + g(c, 'banned') + g(c, 'removed_by_other');
  const would = (c) => g(c, 'would_kick') + g(c, 'would_ban');
  const outcomes = (c) => g(c, 'passed') + g(c, 'left') + removed(c) + would(c);
  // Same kinds as Rust `total_activity`; `any` also counts setting changes and pass times.
  const active = (c) => g(c, 'challenged') + outcomes(c) + g(c, 'timed_out') + g(c, 'wrong_answers') + g(c, 'overflow') > 0;
  const any = (c) => c.some((v) => v > 0);
  const rate = (c) => (outcomes(c) ? (100 * g(c, 'passed')) / outcomes(c) : null);
  const num = (n) => n.toLocaleString('en-US');
  // Half up; 100% only when exact, above 100 as is (Rust `pct` follows the same rule).
  const pct = (r) => (r === null ? 'n/a' : (r < 100 ? Math.min(99, Math.floor(r + 0.5)) : Math.round(r)) + '%');
  const people = (n) => (n === 1 ? '1 person' : num(n) + ' people');
  const fmtDay = (d) => new Date(d * DAY).toISOString().slice(0, 10);
  const parseDay = (s) => Math.floor(Date.parse(s + 'T00:00:00Z') / DAY);
  const weekStart = (d) => d - ((((d + 3) % 7) + 7) % 7);
  const monthStart = (d) => { const t = new Date(d * DAY); return Date.UTC(t.getUTCFullYear(), t.getUTCMonth(), 1) / DAY; };
  const SERIES = [
    ['Passed', 'pass', (c) => g(c, 'passed')],
    ['Left before the deadline', 'left', (c) => g(c, 'left')],
    ['Removed', 'removed', removed],
    ['Would be removed (dry run)', 'dry', would],
  ];
  // Counts the bars do not draw, appended to each tooltip.
  const EXTRAS = [['joined', 'challenged'], ['timed out', 'timed_out'], ['too many wrong answers', 'wrong_answers'], ['over the pending limit', 'overflow']];
  const NEXT = { month: 'week', week: 'day', day: null };

  const rooms = D.rooms.map((r) => {
    const m = new Map();
    for (const row of r.d) m.set(D.base + row[0], row.slice(1));
    return Object.assign({}, r, { m });
  });

  function el(tag, attrs, ...kids) {
    const n = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) n.setAttribute(k, v);
    for (const k of kids) n.append(k);
    return n;
  }
  function svg(tag, attrs, ...kids) {
    const n = document.createElementNS(SVG, tag);
    for (const [k, v] of Object.entries(attrs || {})) n.setAttribute(k, v);
    for (const k of kids) n.append(k);
    return n;
  }

  // First day with any recorded count; earlier days are missing data, not quiet days.
  const FIRST = D.first === null ? D.start : D.first;
  const initial = { room: 'all', group: D.end - D.start + 1 > 60 ? 'week' : 'day', from: D.start, to: D.end };
  let st = Object.assign({}, initial);
  const history = [];

  // The same for the selected room, which may be watched for less time than the others.
  const firstDay = () => (st.room === 'all' ? FIRST : rooms[st.room].first ?? D.start);
  const selected = () => (st.room === 'all' ? rooms : [rooms[st.room]]);
  function sum(rs, from, to) {
    const t = zero();
    for (const r of rs) for (const [d, c] of r.m) if (d >= from && d <= to) add(t, c);
    return t;
  }
  function buckets(rs) {
    const out = [];
    for (let d = st.from; d <= st.to; d++) {
      const key = st.group === 'day' ? d : Math.max(st.from, st.group === 'week' ? weekStart(d) : monthStart(d));
      if (!out.length || out[out.length - 1].start !== key) out.push({ start: key, end: key, c: zero() });
      const b = out[out.length - 1];
      b.end = d;
      for (const r of rs) { const c = r.m.get(d); if (c) add(b.c, c); }
    }
    return out;
  }
  function label(b) {
    if (st.group === 'month') return fmtDay(b.start).slice(0, 7);
    if (st.group === 'week') return 'Week of ' + fmtDay(b.start);
    return fmtDay(b.start);
  }
  // A bar or period row opens that period one grouping finer; a single day cannot open further.
  const canOpen = (b) => b.start !== st.from || b.end !== st.to || NEXT[st.group] !== null;
  function go(change) {
    history.push(st);
    st = Object.assign({}, st, change);
    render();
  }
  function open(b) {
    if (canOpen(b)) go({ from: b.start, to: b.end, group: NEXT[st.group] || 'day' });
  }

  function summary(rs) {
    const t = sum(rs, st.from, st.to);
    const s = [people(g(t, 'challenged')) + ' joined.'];
    if (outcomes(t) > 0) {
      const r = removed(t);
      s.push(`${num(g(t, 'passed'))} passed, ${num(r)} ${r === 1 ? 'was' : 'were'} removed and ${num(g(t, 'left'))} left before the deadline.`);
    }
    if (would(t) > 0) s.push(`In dry run, ${people(would(t))} would have been removed.`);
    if (rate(t) !== null) s.push(`The pass rate is ${pct(rate(t))}.`);
    if (g(t, 'overflow') > 0) s.push(`${people(g(t, 'overflow'))} joined while the room was at its pending limit.`);
    if (st.to === D.end) {
      const w = rs.reduce((a, r) => a + r.pending, 0);
      if (w > 0) s.push(`${num(w)} ${w === 1 ? 'is' : 'are'} waiting now.`);
    }
    // `D.rep` counts a person removed in two rooms once; a sum over rooms would count them twice.
    const [twice, more] = st.room === 'all' ? D.rep : rooms[st.room].rep;
    if (twice + more > 0) {
      s.push(`Over the whole report period, ${people(twice)} ${twice === 1 ? 'was' : 'were'} removed by the bot twice and ${people(more)} three or more times.`);
    }
    const len = st.to - st.from + 1;
    // Only when every room active in either period has counts for the whole earlier one.
    if (st.from - len >= D.base && rs.every((r) => !active(sum([r], st.from - len, st.to)) || (r.first ?? D.base) <= st.from - len)) {
      const p = sum(rs, st.from - len, st.from - 1);
      if (active(p)) {
        const j = g(p, 'challenged');
        s.push(`The ${len} ${len === 1 ? 'day' : 'days'} before had ${num(j)} ${j === 1 ? 'join' : 'joins'}` +
          (rate(p) === null ? '.' : ` and a pass rate of ${pct(rate(p))}.`));
      }
    }
    // Nothing else was said.
    if (s.length === 1 && !active(t)) s[0] = 'Nothing was recorded in this period.';
    if (firstDay() > st.from) s.push(`Counts start ${fmtDay(firstDay())}.`);
    return s.join(' ');
  }

  // Busy day: joins at least 3 times the median day (and at least 10), or anyone over the pending limit.
  // The median covers the whole report from the first day with counts, so drilling down keeps the same limit.
  function busyDays(rs) {
    const day = (d) => { const c = zero(); for (const r of rs) { const x = r.m.get(d); if (x) add(c, x); } return c; };
    const all = [];
    for (let d = Math.max(D.start, firstDay()); d <= D.end; d++) all.push(g(day(d), 'challenged'));
    all.sort((a, b) => a - b);
    const median = all[Math.floor((all.length - 1) / 2)] || 0;
    const limit = Math.max(10, 3 * median);
    const list = [];
    for (let d = st.from; d <= st.to; d++) {
      const c = day(d);
      if (g(c, 'challenged') >= limit || g(c, 'overflow') > 0) list.push([d, c]);
    }
    return { median, limit, list, set: new Set(list.map(([d]) => d)) };
  }

  function busy(info) {
    const box = $('x-busy');
    const rule = `${num(info.limit)} or more joins (3 times the median day of ${num(info.median)}, at least 10), or anyone over the pending limit`;
    if (!info.list.length) {
      box.replaceChildren(el('p', {}, `No busy days. A busy day has ${rule}.`));
      return;
    }
    const top = info.list.slice().sort((a, b) => g(b[1], 'challenged') - g(a[1], 'challenged') || a[0] - b[0]);
    const ul = el('ul');
    for (const [d, c] of top.slice(0, 20)) {
      const over = g(c, 'overflow');
      const text = `${num(g(c, 'challenged'))} joins` + (over ? `, ${num(over)} over the pending limit` : '');
      const li = el('li', {}, st.from === d && st.to === d ? fmtDay(d) : link(fmtDay(d), () => go({ from: d, to: d, group: 'day' })), ': ' + text);
      ul.append(li);
    }
    const more = top.length > 20 ? ` The 20 with the most joins are listed; ${top.length - 20} more are not.` : '';
    box.replaceChildren(el('p', {}, `${info.list.length} busy ${info.list.length === 1 ? 'day' : 'days'}, each with ${rule}.${more}`), ul);
  }

  function niceStep(max) {
    const target = Math.max(1, Math.ceil(max / 4));
    let mag = 1;
    while (mag * 10 <= target) mag *= 10;
    return [1, 2, 5, 10].map((m) => m * mag).find((x) => x >= target);
  }

  function chart(rs, bs, subject, busySet) {
    const box = $('x-chart');
    box.replaceChildren();
    const max = Math.max(0, ...bs.map((b) => outcomes(b.c)));
    if (!max) {
      box.append(el('p', {}, bs.some((b) => active(b.c)) ? 'No finished checks in this period.' : 'No activity in this period.'));
      return;
    }
    const tot = bs.reduce((a, b) => add(a, b.c), zero());
    const ser = SERIES.filter((s) => s[1] !== 'dry' || would(tot) > 0);
    const legend = el('ul', { class: 'legend' });
    for (const [name, cls] of ser) {
      legend.append(el('li', {}, svg('svg', { width: 14, height: 14, 'aria-hidden': 'true' },
        svg('rect', { class: 'b-' + cls, x: 0.5, y: 0.5, width: 13, height: 13 })), name));
    }
    const W = 720, H = 260, step = niceStep(max), top = Math.ceil(max / step) * step;
    const padL = 14 + String(top).length * 7, padR = 40, padT = 24, padB = 44;
    const plotW = W - padL - padR, plotH = H - padT - padB, base = padT + plotH;
    const totals = ser.map(([name, , f]) => `${num(f(tot))} ${name.toLowerCase()}`).join(', ');
    const root = svg('svg', { class: 'chart', viewBox: `0 0 ${W} ${H}`, role: 'group',
      'aria-label': `Bar chart of outcomes per ${st.group} for ${subject}, ${fmtDay(st.from)} to ${fmtDay(st.to)}. Totals: ${totals}.` });
    root.append(svg('text', { x: 0, y: 12 }, 'People'));
    for (let t = 0; t <= top; t += step) {
      const y = base - (t / top) * plotH;
      root.append(svg('line', { class: 'grid', x1: padL, y1: y, x2: padL + plotW, y2: y }));
      root.append(svg('text', { x: padL - 6, y: y + 4, 'text-anchor': 'end' }, String(t)));
    }
    const slot = plotW / bs.length, barW = Math.min(40, Math.max(1, slot * 0.7));
    const every = Math.ceil(bs.length / 8);
    const withYear = fmtDay(st.from).slice(0, 4) !== fmtDay(st.to).slice(0, 4);
    let marked = false;
    bs.forEach((b, i) => {
      const x = padL + i * slot + (slot - barW) / 2;
      if (outcomes(b.c) > 0) {
        const parts = ser.filter(([, , f]) => f(b.c) > 0).map(([n, , f]) => `${num(f(b.c))} ${n.toLowerCase()}`)
          .concat(EXTRAS.filter(([, k]) => g(b.c, k) > 0).map(([n, k]) => `${num(g(b.c, k))} ${n}`)).join(', ');
        const text = `${label(b)}: ${parts}`;
        const grp = svg('g', { class: 'bar-g' }, svg('title', {}, text));
        if (canOpen(b)) {
          grp.setAttribute('tabindex', '0');
          grp.setAttribute('role', 'button');
          grp.setAttribute('aria-label', text + '. Open this period.');
          grp.addEventListener('click', () => open(b));
          grp.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); open(b); } });
        }
        // A clear hit area the full plot height, so short bars are easy to select.
        grp.append(svg('rect', { class: 'hit', x: padL + i * slot, y: padT, width: slot, height: plotH }));
        let y = base;
        for (const [, cls, f] of ser) {
          const v = f(b.c);
          if (!v) continue;
          const h = (v / top) * plotH;
          y -= h;
          grp.append(svg('rect', { class: 'bar b-' + cls, x, y, width: barW, height: h }));
        }
        if (st.group === 'day' && busySet.has(b.start)) {
          const cx = x + barW / 2, w = Math.min(5, Math.max(3, barW / 2));
          grp.append(svg('path', { class: 'mark', d: `M${cx - w} ${y - 9} H${cx + w} L${cx} ${y - 2} Z` }));
          grp.firstChild.textContent += ' (busy day)';
          if (grp.hasAttribute('aria-label')) grp.setAttribute('aria-label', grp.firstChild.textContent + '. Open this period.');
          marked = true;
        }
        root.append(grp);
      }
      if (i % every === 0) {
        const s = st.group === 'month' ? fmtDay(b.start).slice(0, 7) : withYear ? fmtDay(b.start) : fmtDay(b.start).slice(5);
        root.append(svg('text', { x: x + barW / 2, y: H - 24, 'text-anchor': 'middle' }, s));
      }
    });
    // Setting changes: a dashed line through the bucket.
    let changed = false;
    bs.forEach((b, i) => {
      const n = g(b.c, 'settings_changed');
      if (!n) return;
      const cx = padL + (i + 0.5) * slot;
      root.append(svg('line', { class: 'setting', x1: cx, y1: padT, x2: cx, y2: base },
        svg('title', {}, `${label(b)}: room settings changed ${n === 1 ? 'once' : n + ' times'}`)));
      changed = true;
    });
    // 7-day pass rate on the right axis, daily view only; days with no finished checks leave a gap.
    let trend = false;
    if (st.group === 'day') {
      // Prefix sums of passed and finished per day, from 6 days before the first bar.
      const lo = st.from - 6, pass = [0], done = [0];
      for (let d = lo; d <= st.to; d++) {
        const c = zero();
        for (const r of rs) { const x = r.m.get(d); if (x) add(c, x); }
        pass.push(pass[pass.length - 1] + g(c, 'passed'));
        done.push(done[done.length - 1] + outcomes(c));
      }
      let d = '', pen = 'M', pts = 0;
      bs.forEach((b, i) => {
        const k = b.start - lo + 1, n = done[k] - done[k - 7];
        if (!n) { pen = 'M'; return; }
        const r = (100 * (pass[k] - pass[k - 7])) / n;
        d += `${pen}${(padL + (i + 0.5) * slot).toFixed(1)} ${(base - (r / 100) * plotH).toFixed(1)} `;
        pen = 'L';
        pts++;
      });
      if (pts >= 2) {
        trend = true;
        root.append(svg('path', { class: 'trend', d }));
        for (const p of [0, 50, 100]) {
          root.append(svg('text', { x: padL + plotW + 4, y: base - (p / 100) * plotH + 4 }, p + '%'));
        }
      }
    }
    const xTitle = { day: 'Date (UTC)', week: 'Week starting (UTC)', month: 'Month (UTC)' }[st.group];
    root.append(svg('text', { x: padL + plotW / 2, y: H - 4, 'text-anchor': 'middle' }, xTitle));
    if (marked) {
      legend.append(el('li', {}, svg('svg', { width: 14, height: 14, 'aria-hidden': 'true' },
        svg('path', { class: 'mark', d: 'M2 3 H12 L7 11 Z' })), 'Busy day'));
    }
    if (changed) {
      legend.append(el('li', {}, svg('svg', { width: 14, height: 14, 'aria-hidden': 'true' },
        svg('line', { class: 'setting', x1: 7, y1: 0, x2: 7, y2: 14 })), 'Room settings changed'));
    }
    if (trend) {
      legend.append(el('li', {}, svg('svg', { width: 18, height: 14, 'aria-hidden': 'true' },
        svg('path', { class: 'trend', d: 'M1 10 L9 4 L17 7' })), '7-day pass rate (right axis)'));
    }
    box.append(legend, root);
  }

  // Tables: cols [{label, num}], rows [[{v, t | n}]]; sort state survives re-renders.
  const sorts = {};
  // CSV text: raw numbers, quoted fields, and a leading quote on cells a spreadsheet would run as formulas.
  function csv(cols, rows) {
    const field = (c, i) => {
      let v = c.csv !== undefined ? String(c.csv) : cols[i].num ? (c.v < 0 ? '' : String(c.v)) : String(c.t ?? '');
      if (/^[=+\-@\t\r]/.test(v)) v = "'" + v;
      return '"' + v.replace(/"/g, '""') + '"';
    };
    // The byte order mark makes Excel read the file as UTF-8.
    return '\uFEFF' + [cols.map((c, i) => field({ csv: c.label }, i)).join(',')].concat(rows.map((r) => r.map(field).join(','))).join('\r\n') + '\r\n';
  }
  function download(name, text) {
    const url = URL.createObjectURL(new Blob([text], { type: 'text/csv;charset=utf-8' }));
    const a = el('a', { href: url, download: name });
    document.body.append(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  const fileName = (what) => ['hallpass', st.room === 'all' ? D.scope : rooms[st.room].title, what, fmtDay(st.from), fmtDay(st.to)]
    .join('-').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '') + '.csv';

  function table(id, caption, cols, rows, foot, defSort, what) {
    // Saved by label: columns come and go with the range, and a missing one falls back to the default.
    const s = sorts[id] || (sorts[id] = { key: cols[defSort.col].label, dir: defSort.dir });
    let col = cols.findIndex((c) => c.label === s.key);
    if (col < 0) { col = defSort.col; s.key = cols[col].label; s.dir = defSort.dir; }
    const order = rows.map((r, i) => [r, i]).sort((a, b) => {
      const x = a[0][col].v, y = b[0][col].v;
      const c = x < y ? -1 : x > y ? 1 : 0;
      return c * s.dir || a[1] - b[1];
    });
    const head = el('tr');
    cols.forEach((c, i) => {
      const th = el('th', { scope: 'col', class: c.num ? 'num' : '' });
      if (i === col) th.setAttribute('aria-sort', s.dir > 0 ? 'ascending' : 'descending');
      const mark = i === col ? (s.dir > 0 ? ' \u2191' : ' \u2193') : '';
      const btn = el('button', { type: 'button', class: 'sort' }, c.label, el('span', { 'aria-hidden': 'true' }, mark));
      btn.addEventListener('click', () => {
        if (col === i) s.dir = -s.dir; else { s.key = c.label; s.dir = c.num ? -1 : 1; }
        render();
        $(id).querySelectorAll('button.sort')[i]?.focus();
      });
      th.append(btn);
      head.append(th);
    });
    const cell = (c, i) => {
      const tag = i === 0 ? 'th' : 'td';
      const n = el(tag, i === 0 ? { scope: 'row' } : { class: cols[i].num ? 'num' : '' });
      n.append(c.n || c.t);
      return n;
    };
    const body = el('tbody');
    for (const [r] of order) body.append(el('tr', {}, ...r.map(cell)));
    const t = el('table', {}, el('caption', {}, caption), el('thead', {}, head), body);
    if (foot) t.append(el('tfoot', {}, el('tr', {}, ...foot.map(cell))));
    const save = el('button', { type: 'button' }, 'Download CSV');
    save.addEventListener('click', () => download(fileName(what), csv(cols, order.map(([r]) => r).concat(foot ? [foot] : []))));
    $(id).replaceChildren(el('div', { class: 'scroll' }, t), el('p', { class: 'csv' }, save));
  }
  const numCell = (n) => ({ v: n, t: num(n) });
  const rateCell = (c) => ({ v: rate(c) === null ? -1 : rate(c), t: pct(rate(c)), csv: rate(c) === null ? '' : rate(c).toFixed(1) });
  const share = (n, of) => (of ? { v: n / of, t: pct((100 * n) / of), csv: ((100 * n) / of).toFixed(1) } : { v: -1, t: 'n/a', csv: '' });
  function link(text, fn) {
    const b = el('button', { type: 'button', class: 'link' }, text);
    b.addEventListener('click', fn);
    return b;
  }

  function periods(bs) {
    const tot = bs.reduce((a, b) => add(a, b.c), zero());
    const extra = [];
    if (would(tot) > 0) extra.push(['Would kick', 'would_kick'], ['Would ban', 'would_ban']);
    if (g(tot, 'overflow') > 0) extra.push(['Over limit', 'overflow']);
    if (g(tot, 'settings_changed') > 0) extra.push(['Setting changes', 'settings_changed']);
    const kinds = [['Joins', 'challenged'], ['Passed', 'passed']];
    const after = [['Left', 'left'], ['Kicked', 'kicked'], ['Banned', 'banned'], ['Removed by others', 'removed_by_other'],
      ['Timed out', 'timed_out'], ['Too many wrong answers', 'wrong_answers']].concat(extra);
    const cols = [{ label: 'Period' }].concat(kinds.map(([l]) => ({ label: l, num: true })), [{ label: 'Pass rate', num: true }],
      after.map(([l]) => ({ label: l, num: true })));
    const row = (first, c) => [first].concat(kinds.map(([, k]) => numCell(g(c, k))), [rateCell(c)], after.map(([, k]) => numCell(g(c, k))));
    const rows = bs.filter((b) => any(b.c)).map((b) =>
      row({ v: b.start, csv: label(b), n: canOpen(b) ? link(label(b), () => open(b)) : label(b) }, b.c));
    const unit = { day: 'day', week: 'week', month: 'month' }[st.group];
    table('x-periods', `Figures per ${unit}, ${rows.length} with activity. Select a column to sort, a period to open it.`,
      cols, rows, rows.length > 1 ? row({ v: 0, t: 'Total' }, tot) : null, { col: 0, dir: -1 }, 'by-' + st.group);
  }

  function roomTable() {
    const sums = rooms.map((r) => sum([r], st.from, st.to));
    // Dry-run removals count in the pass rate, so show them when any room has some.
    const dry = sums.some((c) => would(c) > 0);
    const cols = [{ label: 'Room' }, { label: 'Status' }, { label: 'Check' }].concat(
      ['Joins', 'Passed', 'Pass rate', 'Timed out', 'Too many wrong answers', 'Left', 'Removed']
        .concat(dry ? ['Would be removed (dry run)'] : [], ['Removed twice or more', 'Waiting'])
        .map((l) => ({ label: l, num: true })));
    const rows = rooms.map((r, i) => {
      const c = sums[i];
      const name = el('span', {}, link(r.title, () => go({ room: i })), el('br'), el('span', { class: 'meta' }, r.id));
      return [{ v: r.title.toLowerCase(), csv: `${r.title} (${r.id})`, n: name }, { v: r.status, t: r.status }, { v: r.check, t: r.check },
        numCell(g(c, 'challenged')), numCell(g(c, 'passed')), rateCell(c), share(g(c, 'timed_out'), g(c, 'challenged')),
        share(g(c, 'wrong_answers'), g(c, 'challenged')), numCell(g(c, 'left')), numCell(removed(c)),
        ...(dry ? [numCell(would(c))] : []), numCell(r.rep[0] + r.rep[1]), numCell(r.pending)];
    });
    table('x-rooms', 'Rooms in the selected period. Timed out and too many wrong answers are shares of joins. Removed twice or more counts people the bot removed two or more times in the whole report period, whatever dates are selected; removals over the pending limit are not included. Select a room to show only that room.',
      cols, rows, null, { col: 3, dir: -1 }, 'rooms');
  }

  const LIMITS = ['30 seconds', '1 minute', '2 minutes', '5 minutes', '10 minutes', '30 minutes', '1 hour'];
  const PASS_KINDS = ['pass_30s', 'pass_1m', 'pass_2m', 'pass_5m', 'pass_10m', 'pass_30m', 'pass_1h', 'pass_more'];
  function passTimes(rs) {
    const t = sum(rs, st.from, st.to);
    const counts = PASS_KINDS.map((k) => g(t, k));
    const total = counts.reduce((a, b) => a + b, 0);
    if (!total) {
      $('x-times').replaceChildren(el('p', {}, 'No answered passes with a recorded time in this period.'));
      return;
    }
    const within = (q) => {
      let cum = 0;
      const i = counts.findIndex((c) => (cum += c) >= q * total);
      return i < LIMITS.length ? 'within ' + LIMITS[i] : 'after more than 1 hour';
    };
    const rows = counts.map((c, i) => [
      { v: i, t: i === 0 ? 'Within 30 seconds' : i < LIMITS.length ? `${LIMITS[i - 1]} to ${LIMITS[i]}` : 'More than 1 hour' },
      numCell(c), share(c, total)]);
    const intro = el('p', {}, `${people(total)} answered the check. Half passed ${within(0.5)} of joining, and 9 in 10 ${within(0.9)}.`);
    table('x-times', 'Time from join to pass for people who answered (moderator passes and exemptions are not timed).',
      [{ label: 'Time to pass' }, { label: 'People', num: true }, { label: 'Share', num: true }], rows, null, { col: 0, dir: 1 }, 'time-to-pass');
    $('x-times').prepend(intro);
  }

  const WEEKDAYS = ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday'];
  function hours(rs) {
    const h = new Array(168).fill(0);
    for (const r of rs) (r.h || []).forEach((v, i) => { h[i] += v; });
    const max = Math.max(...h);
    if (!max) {
      $('x-hours').replaceChildren(el('p', {}, 'No joins in the last 30 days.'));
      return;
    }
    const peak = h.indexOf(max), day = Math.floor(peak / 24), hr = peak % 24;
    const pad = (n) => String(n).padStart(2, '0');
    const head = el('tr', {}, el('th', { scope: 'col' }, 'Day'));
    for (let i = 0; i < 24; i++) head.append(el('th', { scope: 'col' }, pad(i)));
    const body = el('tbody');
    WEEKDAYS.forEach((name, d) => {
      const tr = el('tr', {}, el('th', { scope: 'row' }, name.slice(0, 3)));
      for (let i = 0; i < 24; i++) {
        const v = h[d * 24 + i];
        tr.append(el('td', { class: v ? 'h' + Math.ceil((4 * v) / max) : '' }, v ? num(v) : ''));
      }
      body.append(tr);
    });
    const t = el('table', { class: 'hours' },
      el('caption', {}, 'Joins per UTC weekday and hour over the last 30 days, whatever dates are selected. Columns are hours starting 00 to 23. Darker cells have more joins; blank cells have none.'),
      el('thead', {}, head), body);
    $('x-hours').replaceChildren(
      el('p', {}, `Most joins: ${WEEKDAYS[day]}s ${pad(hr)}:00 to ${pad((hr + 1) % 24)}:00 UTC, ${num(max)} in the last 30 days.`),
      el('div', { class: 'scroll' }, t));
  }

  function render() {
    const rs = selected();
    const subject = st.room === 'all' ? D.scope : rooms[st.room].title;
    $('x-room').value = String(st.room);
    $('x-group').value = st.group;
    $('x-from').value = fmtDay(st.from);
    $('x-to').value = fmtDay(st.to);
    $('x-back').disabled = history.length === 0;
    const r = st.room === 'all' ? null : rooms[st.room];
    $('x-where').textContent = `Showing ${subject}, ${fmtDay(st.from)} to ${fmtDay(st.to)}, by ${st.group}.` +
      (r ? ` Room ID ${r.id}. Check: ${r.check}. Status: ${r.status}. Waiting now: ${r.pending}.` : '');
    $('x-summary').textContent = summary(rs);
    $('x-chart-h').textContent = 'Outcomes per ' + st.group;
    const bs = buckets(rs);
    const info = busyDays(rs);
    chart(rs, bs, subject, info.set);
    passTimes(rs);
    busy(info);
    hours(rs);
    periods(bs);
    const many = rooms.length > 1 && st.room === 'all';
    $('x-rooms-h').hidden = !many;
    $('x-rooms').hidden = !many;
    if (many) roomTable();
  }

  const roomSel = $('x-room');
  roomSel.append(el('option', { value: 'all' }, 'All rooms'));
  rooms.forEach((r, i) => roomSel.append(el('option', { value: String(i) }, r.title)));
  if (rooms.length < 2) roomSel.parentElement.hidden = true;
  for (const id of ['x-from', 'x-to']) {
    $(id).min = fmtDay(D.start);
    $(id).max = fmtDay(D.end);
  }
  roomSel.addEventListener('change', () => go({ room: roomSel.value === 'all' ? 'all' : Number(roomSel.value) }));
  $('x-group').addEventListener('change', (e) => go({ group: e.target.value }));
  // Chrome sends `change` for each typed part, so a date may be outside the report until the
  // last key, or past the other end: skip it then. When the field loses focus, a date past the
  // other end swaps the two, and one outside the report goes back to the date in use.
  for (const [id, other] of [['x-from', 'to'], ['x-to', 'from']]) {
    const own = other === 'to' ? 'from' : 'to';
    const take = (e, leaving) => {
      const raw = e.target.value && e.target.validity.valid ? parseDay(e.target.value) : st[own];
      const d = Math.max(D.start, Math.min(D.end, raw));
      const crosses = own === 'from' ? d > st.to : d < st.from;
      if (d !== st[own] && (leaving || !crosses)) go({ from: Math.min(d, st[other]), to: Math.max(d, st[other]) });
      else if (leaving) e.target.value = fmtDay(st[own]);
    };
    $(id).addEventListener('change', (e) => take(e, false));
    $(id).addEventListener('blur', (e) => take(e, true));
  }
  $('x-back').addEventListener('click', () => { if (history.length) { st = history.pop(); render(); } });
  $('x-reset').addEventListener('click', () => {
    if (st.room !== initial.room || st.group !== initial.group || st.from !== initial.from || st.to !== initial.to) {
      go(initial);
    }
  });

  render();
  $('static').hidden = true;
  $('explore').hidden = false;
})();
