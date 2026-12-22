// Node timing tests for dashboard.js polling discipline (APP-15 review).
// Runs the real dashboard.js inside a vm sandbox with a programmable
// fetch/DOM stub: no browser, no server, deterministic interleavings.
//
//   node testdata/dashboard-poll.test.mjs
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {setTimeout as delay} from 'node:timers/promises';
import vm from 'node:vm';

const src = readFileSync(new URL('../internal/app/web/dashboard.js', import.meta.url), 'utf8');

class DomNode { constructor(t) { this.text = t; this.textContent = t; } }

function makeEl(id) {
  const calls = {replaceChildren: 0, lastArgs: []};
  const target = {
    id, tag: id, calls, children: [], dataset: {},
    classList: {toggle() {}, add() {}, remove() {}, contains() { return false; }},
    style: {}, hidden: false, disabled: false, value: '', checked: false,
    textContent: '',
  };
  return new Proxy(target, {
    get(t, p) {
      if (p === 'calls') return t.calls;
      if (p in t) return t[p];
      if (p === 'querySelectorAll' || p === 'getElementsByTagName') return () => [];
      if (p === 'querySelector' || p === 'closest') return () => (p === 'querySelector' ? makeEl(id + ':' + p) : null);
      if (p === 'append' || p === 'appendChild' || p === 'insertBefore') {
        return (...a) => { t.children.push(...a); };
      }
      if (p === 'replaceChildren') {
        return (...a) => { t.calls.replaceChildren++; t.calls.lastArgs = a; t.children = a; };
      }
      if (p === 'createTHead') {
        return () => { if (!t.tHead) { t.tHead = makeEl('thead'); t.children.push(t.tHead); } return t.tHead; };
      }
      if (p === 'createTBody') {
        return () => { if (!t.tBodies) t.tBodies = []; const body = makeEl('tbody'); t.tBodies.push(body); t.children.push(body); return body; };
      }
      if (p === 'insertRow') {
        return () => { if (!t.rows) t.rows = []; const row = makeEl('tr'); t.rows.push(row); t.children.push(row); return row; };
      }
      if (p === 'insertCell') {
        return () => { if (!t.cells) t.cells = []; const cell = makeEl('td'); t.cells.push(cell); t.children.push(cell); return cell; };
      }
      if (p === 'showModal') return () => { t.open = true; };
      if (p === 'close') return () => { t.open = false; };
      if (p === 'focus' || p === 'setAttribute' || p === 'removeAttribute' || p === 'addEventListener') return () => {};
      if (p === 'getAttribute') return () => null;
      if (p === Symbol.toPrimitive) return () => String(id);
      return () => makeEl(id + ':' + String(p));
    },
    set(t, p, v) { t[p] = v; return true; },
  });
}

function makeServer() {
  const srv = {
    calls: [],
    historyCalls: 0,
    statusCalls: 0,
    cancels: [],
    logQueries: [],
    logEvents: [],
    logQueue: [],
    logHoldTask: null,
    logFailTask: null,
    historyHold: false,
    historyFail: false,
    historyQueue: [],       // resolvers for deferred history responses
    status: {busy: false, progress: '', schedules: [], task: null, destination: 'D:\\A', historyVersion: 0},
    history: {backups: [], restores: [], destination: 'D:\\A'},
  };
  srv.config = {destination: 'D:\\A', profiles: [], active: '', schedules: [], clickhouse: {url: '', database: 'd', username: 'u'}};
  return srv;
}

async function boot(srv) {
  const elements = new Map();
  const byId = id => { if (!elements.has(id)) elements.set(id, makeEl(id)); return elements.get(id); };
  const documentStub = {
    getElementById: byId,
    createElement: tag => makeEl(tag),
    createTextNode: t => new DomNode(t),
    querySelectorAll: () => [],
    querySelector: sel => makeEl(sel),
    documentElement: {dataset: {}},
  };
  const fetchStub = async (url, opts) => {
    const name = url.replace('/api/', '');
    srv.calls.push(name);
    const respond = (ok, body, status = 200) => ({ok, status, json: async () => body});
    if (name === 'status') { srv.statusCalls++; return respond(true, srv.status); }
    if (name === 'history') {
      srv.historyCalls++;
      if (srv.historyHold) return new Promise(resolve => srv.historyQueue.push(() => resolve(respond(true, srv.history))));
      if (srv.historyFail) return respond(false, {error: 'share unavailable'}, 500);
      return respond(true, srv.history);
    }
    if (name === 'config') {
      if (opts?.method === 'POST') {
        const body = JSON.parse(opts.body);
        srv.config.destination = body.destination;
        srv.status.destination = body.destination;
        srv.history = {backups: srv.nextHistory?.backups || [], restores: srv.nextHistory?.restores || [], destination: body.destination};
        return respond(true, srv.config);
      }
      return respond(true, srv.config);
    }
    if (name === 'tasks/cancel') { srv.cancels.push(JSON.parse(opts.body)); return respond(true, true); }
    if (name.startsWith('logs')) {
      const query = Object.fromEntries(new URLSearchParams(name.split('?')[1] || ''));
      srv.logQueries.push(query);
      const ranks = {debug: 0, info: 1, warn: 2, error: 3};
      const min = ranks[query.level] ?? 1;
      const rows = srv.logEvents.filter(e => {
        if ((ranks[String(e.Level || 'info').toLowerCase()] ?? 1) < min) return false;
        if (query.task && String(e.Task || '').toLowerCase() !== String(query.task).replace(/^#/, '').toLowerCase()) return false;
        return true;
      }).map((e, i) => ({Time: '2026-01-01T00:00:00Z', Level: 'info', Module: '备份', Task: '', Message: '', byteOff: i + 1, ...e})).reverse();
      const body = {events: rows, cursor: 0, more: false};
      if (srv.logFailTask && query.task === srv.logFailTask) {
        const fail = () => respond(false, {error: '日志服务暂不可用'}, 503);
        if (srv.logHoldTask && query.task === srv.logHoldTask) {
          return new Promise(resolve => srv.logQueue.push(() => resolve(fail())));
        }
        return fail();
      }
      if (srv.logHoldTask && query.task === srv.logHoldTask) {
        return new Promise(resolve => srv.logQueue.push(() => resolve(respond(true, body))));
      }
      return respond(true, body);
    }
    if (name === 'schedules') { if (opts?.method === 'POST') { srv.status.schedules = JSON.parse(opts.body); } return respond(true, true); }
    return respond(true, true);
  };
  class OptionStub { constructor(text, value) { this.textContent = text; this.text = text; this.value = value; } }
  const sandbox = {
    document: documentStub,
    Option: OptionStub,
    window: {addEventListener() {}},
    Node: DomNode,
    fetch: fetchStub,
    crypto: {randomUUID: () => 'uuid-' + Math.random().toString(36).slice(2)},
    console,
    setTimeout: (fn, ms) => setTimeout(fn, Math.min(ms || 0, 15)),
    clearTimeout,
    unhandledrejection: null,
  };
  sandbox.globalThis = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(src, sandbox, {filename: 'dashboard.js'});
  // init() fires asynchronously; wait for it to complete its first refresh.
  await delay(80);
  // const/let declarations don't attach to the vm global object — pull state out.
  const state = vm.runInContext('state', sandbox);
  const logState = vm.runInContext('logState', sandbox);
  return {sandbox, byId, state, logState, ctx: sandbox};
}

// vm arrays fail strict deepEqual cross-realm — spread into a host array first.
const ids = arr => Array.from(arr, m => m.id);

const bkp = (id, dest, status = 'completed') => ({
  id, database: 'db', createdAt: '2026-01-01T00:00:00Z', status,
  error: status === 'completed' ? '' : 'interrupted',
  tables: [{name: 'events', status: status === 'completed' ? 'completed' : 'failed', createSql: 'CREATE TABLE events', dataFile: 'tables/events.jsonl', rows: 1}],
});

const results = [];
async function test(name, fn) {
  try { await fn(); results.push(['PASS', name]); }
  catch (e) { results.push(['FAIL', name + ' :: ' + (e?.stack || e)]); }
}

// ── P1-a: stale A response must never render after switching A→B ──────────
await test('P1a: destination switch clears records; delayed A response is dropped', async () => {
  const srv = makeServer();
  const {ctx, state} = await boot(srv);
  // Load A records first (v1).
  srv.status.historyVersion = 1;
  srv.history = {backups: [bkp('b-A', 'D:\\A')], restores: [], destination: 'D:\\A'};
  await ctx.refresh(); await delay(60);
  assert.deepEqual(ids(state.backups), ['b-A'], 'A records loaded');
  // Version bumps for a scheduled write; the refetch hangs mid-scan.
  srv.status.historyVersion = 2;
  srv.historyHold = true;
  await ctx.refresh();
  assert.ok(srv.historyCalls >= 2, 'second history fetch in flight');
  // User switches destination A → B while the scan is still pending.
  srv.config.destination = 'D:\\B'; srv.status.destination = 'D:\\B'; srv.status.historyVersion = 3;
  srv.history = {backups: [bkp('b-B', 'D:\\B')], restores: [], destination: 'D:\\B'};
  await ctx.refresh();
  assert.deepEqual(ids(state.backups), [], 'records cleared immediately after switch');
  assert.equal(state.selected, null, 'restore selection cleared');
  // The hung scan finally returns — it belongs to pre-switch A and must be dropped.
  srv.historyHold = false;
  while (srv.historyQueue.length) srv.historyQueue.shift()();
  await delay(80);
  assert.deepEqual(ids(state.backups), ['b-B'], 'stale A response dropped, B rendered');
});

// ── P1-b: A→B→A crossover keeps only the freshest render ──────────────────
await test('P1b: A→B→A crossover — older in-flight response cannot overwrite newer', async () => {
  const srv = makeServer();
  const {ctx, state} = await boot(srv);
  srv.historyHold = false;
  srv.status.historyVersion = 1;
  srv.history = {backups: [bkp('b-A', 'D:\\A')], restores: [], destination: 'D:\\A'};
  await ctx.refresh(); await delay(50);
  assert.deepEqual(ids(state.backups), ['b-A']);
  // A→B, then quickly B→A again while B's fetch is in flight.
  srv.historyHold = true;
  srv.config.destination = 'D:\\B'; srv.status.destination = 'D:\\B'; srv.status.historyVersion = 2;
  srv.history = {backups: [bkp('b-B', 'D:\\B')], restores: [], destination: 'D:\\B'};
  await ctx.refresh();                       // triggers B fetch (in flight), clears records
  srv.config.destination = 'D:\\A'; srv.status.destination = 'D:\\A'; srv.status.historyVersion = 3;
  srv.history = {backups: [bkp('b-A2', 'D:\\A')], restores: [], destination: 'D:\\A'};
  await ctx.refresh();                       // queues A refresh
  // B's in-flight response resolves: belongs to older round, must be dropped.
  while (srv.historyQueue.length) srv.historyQueue.shift()();
  await delay(80);
  assert.deepEqual(ids(state.backups), ['b-A2'], 'newest A render wins');
});

// ── P2a: hung history never blocks status polling ─────────────────────────
await test('P2a: hung history for 2+ poll cycles — progress & stop stay live, history calls do not stack', async () => {
  const srv = makeServer();
  srv.historyHold = true;
  const {ctx, byId, state} = await boot(srv);
  const baseStatusCalls = srv.statusCalls;
  srv.status.busy = true;
  srv.status.task = {kind: 'backup', source: '手动备份'};
  srv.status.progress = '3/10 · events';
  // Let several poll ticks pass while history is hung.
  await delay(300);
  assert.ok(srv.statusCalls >= baseStatusCalls + 3, `status keeps polling (got ${srv.statusCalls - baseStatusCalls} calls)`);
  assert.equal(srv.historyCalls, 1, 'single-flight: exactly one hung history request, none queued on top');
  assert.equal(byId('stopTask').hidden, false, 'stop button visible');
  assert.equal(byId('stopTask').textContent, '停止备份');
  assert.match(byId('activeTask').textContent, /3\/10/);
  assert.equal(state.busy, true);
  // Release the hold; a queued refresh must settle without error.
  srv.historyHold = false;
  srv.status.busy = false; srv.status.task = null; srv.status.progress = '';
  while (srv.historyQueue.length) srv.historyQueue.shift()();
  await delay(80);
});

// ── P2b: idle ticks never hit /api/history when version is unchanged ──────
await test('P2b: idle polling only calls /api/status when historyVersion unchanged', async () => {
  const srv = makeServer();
  const {ctx} = await boot(srv);
  await ctx.refresh(); await delay(50);
  const h0 = srv.historyCalls;
  await delay(200);
  assert.equal(srv.historyCalls, h0, 'no extra history scans while idle');
  assert.ok(srv.statusCalls > 2, 'status still polling');
});

// ── P3a: same-version forced refresh failure retries on next tick ─────────
await test('P3a: failed history fetch under same version retries automatically', async () => {
  const srv = makeServer();
  const {ctx, state} = await boot(srv);
  await ctx.refresh(); await delay(30);
  const h0 = srv.historyCalls;
  srv.historyFail = true;
  await ctx.refresh(true);                   // e.g. user opens history view → force refresh fails
  await delay(40);
  const h1 = srv.historyCalls;
  assert.ok(h1 > h0, 'failed fetch attempted');
  srv.historyFail = false;
  srv.history = {backups: [bkp('b-X', 'D:\\A')], restores: [], destination: 'D:\\A'};
  await delay(200);                          // next ticks must retry without user navigation
  assert.deepEqual(ids(state.backups), ['b-X'], 'retry fetched and rendered automatically');
});

// ── P3b: busy→idle flip re-renders resume affordances ─────────────────────
await test('P3b: final flush arriving while busy — idle tick restores resume buttons', async () => {
  const srv = makeServer();
  srv.history = {backups: [bkp('b-resume', 'D:\\A', 'failed')], restores: [], destination: 'D:\\A'};
  const {ctx, byId, state} = await boot(srv);
  await ctx.refresh(); await delay(60);
  const hasResumeBtn = () => (byId('resumeList').calls.lastArgs || []).some(line =>
    (line.children || []).some(c => c && c.textContent === '从已校验进度续接'));
  assert.equal(hasResumeBtn(), true, 'resume offered while idle');
  // Task starts — resume affordance must disappear mid-run…
  srv.status.busy = true; srv.status.task = {kind: 'backup', source: '定时规则'}; srv.status.progress = '1/2';
  await ctx.refresh(); await delay(60);
  assert.equal(hasResumeBtn(), false, 'resume hidden while busy');
  // …and the manifest's final write may land before busy clears. Same version
  // seen while busy → next idle tick must still re-render with the button.
  srv.status.historyVersion = 1;
  srv.history = {backups: [bkp('b-resume', 'D:\\A', 'failed')], restores: [], destination: 'D:\\A'};
  await ctx.refresh(); await delay(60);      // busy tick consumes version bump
  srv.status.busy = false; srv.status.task = null; srv.status.progress = '';
  await ctx.refresh(); await delay(60);      // idle tick: same version+data, only busy flipped
  assert.equal(hasResumeBtn(), true, 'resume button restored once idle without navigation');
});

const textOf = n => (n?.textContent || '') + (n?.children || []).map(textOf).join(' ');
const allText = arr => (arr || []).map(textOf).join(' ');
const findButton = (root, label) => {
  if (!root) return null;
  if ((root.tag === 'button' || root.textContent === label) && root.textContent === label) return root;
  for (const c of (root.children || [])) { const hit = findButton(c, label); if (hit) return hit; }
  return null;
};
const findAll = (root, pred) => {
  const out = [];
  const walk = n => { if (!n) return; if (pred(n)) out.push(n); for (const c of (n.children || [])) walk(c); };
  walk(root);
  return out;
};
// Read the rendered table rows under #logRows, not the in-memory logState array.
const visibleLogRows = byId => findAll(byId('logRows'), n => n.tag === 'tr')
  .filter(tr => (tr.children || []).some(c => c.tag === 'td'))
  .map(tr => (tr.children || []).filter(c => c.tag === 'td').map(c => textOf(c).trim()));
const visibleLogMessages = byId => visibleLogRows(byId).map(cols => cols[cols.length - 1]);
const visibleLogText = byId => textOf(byId('logRows'));

await test('M1: two tasks run in parallel; stopping one binds id+version, not row position', async () => {
  const srv = makeServer();
  const {ctx, byId, state} = await boot(srv);
  srv.status.busy = true;
  srv.status.tasks = [
    {id: 'BK-1', version: 'v-bk', kind: 'backup', source: '手动备份', scope: 'events', progress: '1/4'},
    {id: 'RS-2', version: 'v-rs', kind: 'restore', source: '手动恢复', scope: 'db2', progress: '2/4'},
  ];
  await ctx.refresh(); await delay(20);
  assert.equal(byId('stopTask').hidden, false, 'legacy primary stop visible');
  assert.match(byId('activeTask').textContent, /2 个任务并行中/);
  const cards = byId('taskList').children;
  assert.equal(cards.length, 2, 'two task cards rendered');
  assert.match(allText(cards), /BK-1/); assert.match(allText(cards), /RS-2/);
  const stop1 = findButton(cards[0], '仅停止 #BK-1');
  assert.ok(stop1, 'per-task stop button names task id');
  stop1.onclick();
  assert.deepEqual({...state.stopLock}, {id: 'BK-1', version: 'v-bk', kind: 'backup'});
  assert.equal(byId('dialog').open, true);
  assert.equal(byId('confirm').textContent, '仅停止 #BK-1');
  assert.equal(byId('confirm').disabled, false);
  // Poll returns in a different order: dialog must stay locked to BK-1 / v-bk.
  srv.status.tasks = [srv.status.tasks[1], srv.status.tasks[0]];
  await ctx.refresh(); await delay(20);
  assert.equal(byId('confirm').textContent, '仅停止 #BK-1', 'stop target does not follow row position');
  assert.match(byId('dialogMessage').textContent, /BK-1/);
  await byId('confirm').onclick(); await delay(20);
  assert.deepEqual(srv.cancels, [{id: 'BK-1', version: 'v-bk'}], 'cancel request carries id+version only');
});

await test('M2: task ending while stop dialog is open disables stop and never cancels the survivor', async () => {
  const srv = makeServer();
  const {ctx, byId, state} = await boot(srv);
  srv.status.busy = true;
  srv.status.tasks = [
    {id: 'BK-1', version: 'v-bk', kind: 'backup', source: '手动备份', progress: '3/4'},
    {id: 'RS-2', version: 'v-rs', kind: 'restore', source: '手动恢复', progress: '1/4'},
  ];
  await ctx.refresh(); await delay(20);
  findButton(byId('taskList').children[0], '仅停止 #BK-1').onclick();
  srv.status.tasks = [srv.status.tasks[1]]; // BK-1 finishes, RS-2 keeps running
  await ctx.refresh(); await delay(20);
  assert.equal(state.stopLock.id, 'BK-1', 'lock stays on the original task');
  assert.equal(byId('confirm').disabled, true, 'confirm disabled after original task ended');
  assert.equal(byId('confirm').textContent, '原任务已结束');
  assert.match(byId('dialogMessage').textContent, /不会停止其他任务/);
  // Even if a stale click fires, the captured lock is checked against live id+version.
  await byId('confirm').onclick(); await delay(20);
  assert.deepEqual(srv.cancels, [], 'no cancel sent for the surviving task');
  assert.match(byId('reason').textContent, /已结束/);
});

await test('M3: retry wait state is distinct from gaps and gap summary only arrives at task end', async () => {
  const srv = makeServer();
  const {ctx, byId} = await boot(srv);
  srv.status.busy = true;
  srv.status.tasks = [{
    id: 'BK-3', version: 'v-3', kind: 'backup', source: '手动备份', progress: '2/5',
    retries: [{table: 'events', day: '2026-01-02', reason: 'unexpected EOF', attempts: 1, next: new Date(Date.now() + 15000).toISOString()}],
    gaps: [],
  }];
  await ctx.refresh(); await delay(20);
  let txt = allText(byId('taskList').children);
  assert.match(txt, /重试等待中/);
  assert.match(txt, /events · 日期 2026-01-02 · unexpected EOF · 已尝试 1 次 · 下次重试/);
  assert.match(txt, /第 1\/3 次重试/);
  assert.doesNotMatch(txt, /已有缺口|已结束 · 有缺口/);
  // Retry budget exhausted on that day: gap is reported while task continues on other days.
  srv.status.tasks = [{
    id: 'BK-3', version: 'v-3', kind: 'backup', source: '手动备份', progress: '3/5',
    retries: [],
    gaps: [{table: 'events', day: '2026-01-02', reason: 'unexpected EOF', attempts: 3}],
  }];
  await ctx.refresh(); await delay(20);
  txt = allText(byId('taskList').children);
  assert.match(txt, /已有缺口 · 继续导出/);
  assert.match(txt, /events · 日期 2026-01-02 · unexpected EOF · 已尝试 3 次/);
  assert.doesNotMatch(txt, /重试等待中/);
  // Whole task ended: task card gone, history row carries final gap summary via backupStatus + resume list.
  srv.status.busy = false; srv.status.tasks = []; srv.status.task = null;
  srv.status.historyVersion = 1;
  srv.history = {backups: [{...bkp('BK-3', 'D:\\A', 'failed'), error: '任务 BK-3 已结束 · 有缺口 1 处，完成 4/5，可手动续接',
    gaps: [{table: 'events', day: '2026-01-02', reason: 'unexpected EOF', attempts: 3}],
    tables: [{name: 'events', status: 'failed', rows: 0}]}], restores: [], destination: 'D:\\A'};
  await ctx.refresh(); await delay(60);
  assert.match(ctx.backupStatus(srv.history.backups[0]), /已结束 · 有缺口（1 处）/);
  assert.match(ctx.backupStatus(srv.history.backups[0]), /events · 日期 2026-01-02 · unexpected EOF · 已尝试 3 次/);
  assert.equal(byId('taskList').children.length, 0, 'finished task card removed');
  assert.match(allText(byId('resumeList').children), /缺口：events · 日期 2026-01-02/);
  assert.match(allText(byId('resumeList').children), /从已校验进度续接/);
});

await test('M4: unrelated running task does not hide resume for another version; same version is blocked', async () => {
  const srv = makeServer();
  srv.history = {backups: [bkp('b-resume', 'D:\\A', 'failed')], restores: [], destination: 'D:\\A'};
  const {ctx, byId} = await boot(srv);
  await ctx.refresh(); await delay(60);
  const hasResume = () => allText(byId('resumeList').children).includes('从已校验进度续接');
  srv.status.busy = true;
  srv.status.tasks = [{id: 'RS-9', version: 'v-restore', kind: 'restore', source: '手动恢复', progress: '1/2'}];
  await ctx.refresh(); await delay(20);
  assert.equal(hasResume(), true, 'unrelated task allows resuming failed backup');
  srv.status.tasks = [{id: 'BK-9', version: 'b-resume', kind: 'backup', source: '手动续接', progress: '1/2'}];
  await ctx.refresh(); await delay(20);
  assert.equal(hasResume(), false, 'same version already running is not offered again');
});

await test('M5: task card opens task-scoped logs; clear restores the global logs page', async () => {
  const srv = makeServer();
  srv.logEvents = [
    {Task: 'BK-1', Module: '备份', Message: 'begin BK-1'},
    {Task: 'RS-2', Module: '恢复', Message: 'begin RS-2'},
    {Task: 'BK-1', Module: '备份', Message: 'retry wait BK-1'},
    {Task: '', Module: '系统', Message: 'global app log'},
  ];
  const {ctx, byId, logState} = await boot(srv);
  srv.status.busy = true;
  srv.status.tasks = [
    {id: 'BK-1', version: 'v-bk', kind: 'backup', source: '手动备份', progress: '1/4'},
    {id: 'RS-2', version: 'v-rs', kind: 'restore', source: '手动恢复', progress: '2/4'},
  ];
  await ctx.refresh(); await delay(20);
  const logBtn = findButton(byId('taskList').children[0], '日志');
  assert.ok(logBtn, 'task card offers per-task log entry');
  assert.equal(logBtn.disabled, false);
  logBtn.onclick(); await delay(40);
  assert.equal(srv.logQueries.at(-1).task, 'BK-1', 'task log view queries /api/logs?task=BK-1');
  assert.deepEqual(visibleLogMessages(byId), ['retry wait BK-1', 'begin BK-1'], 'only that task\'s rendered rows appear');
  assert.equal(byId('logTaskFilter').hidden, false);
  assert.match(byId('logTaskLabel').textContent, /#BK-1/);
  // Another task's card button switches the filter to that task.
  findButton(byId('taskList').children[1], '日志').onclick(); await delay(40);
  assert.equal(srv.logQueries.at(-1).task, 'RS-2');
  assert.deepEqual(visibleLogMessages(byId), ['begin RS-2']);
  // Leaving the logs page and returning via nav clears the filter: global view intact.
  byId('logTaskClear').onclick(); await delay(40);
  assert.equal(srv.logQueries.at(-1).task, undefined, 'global log query carries no task filter');
  assert.equal(byId('logTaskFilter').hidden, true);
  assert.deepEqual(visibleLogMessages(byId).sort(), ['begin BK-1', 'begin RS-2', 'global app log', 'retry wait BK-1']);
});

await test('M6: unsplit date-range retry/gap displays table + range while Day stays empty', async () => {
  const srv = makeServer();
  const {ctx, byId} = await boot(srv);
  srv.status.busy = true;
  srv.status.tasks = [{
    id: 'BK-4', version: 'v-4', kind: 'backup', source: '手动备份', progress: '1/2',
    retries: [{table: 'events', day: '', rangeFrom: '2026-01-01', rangeTo: '2026-01-04', reason: 'unexpected EOF', attempts: 1, next: new Date(Date.now() + 5000).toISOString()}],
    gaps: [],
  }];
  await ctx.refresh(); await delay(20);
  let txt = allText(byId('taskList').children);
  assert.match(txt, /重试等待中/);
  assert.match(txt, /events · 整表 · 2026-01-01 至 2026-01-04（不含） · unexpected EOF · 已尝试 1 次 · 下次重试/);
  assert.match(txt, /第 1\/3 次重试/);
  assert.doesNotMatch(txt, /日期 2026-01-01|已有缺口/);
  srv.status.tasks = [{
    id: 'BK-4', version: 'v-4', kind: 'backup', source: '手动备份', progress: '2/2', retries: [],
    gaps: [{table: 'events', day: '', rangeFrom: '2026-01-01', rangeTo: '2026-01-04', reason: 'unexpected EOF', attempts: 3}],
  }];
  await ctx.refresh(); await delay(20);
  txt = allText(byId('taskList').children);
  assert.match(txt, /已有缺口 · 继续导出/);
  assert.match(txt, /events · 整表 · 2026-01-01 至 2026-01-04（不含） · unexpected EOF · 已尝试 3 次/);
  srv.status.busy = false; srv.status.tasks = []; srv.status.task = null;
  srv.status.historyVersion = 1;
  srv.history = {backups: [{...bkp('BK-4', 'D:\\A', 'failed'), error: '任务 BK-4 已结束 · 有缺口 1 处，完成 0/1，可手动续接',
    gaps: [{table: 'events', day: '', rangeFrom: '2026-01-01', rangeTo: '2026-01-04', reason: 'unexpected EOF', attempts: 3}],
    tables: [{name: 'events', status: 'failed', rows: 0}]}], restores: [], destination: 'D:\\A'};
  await ctx.refresh(); await delay(60);
  assert.match(ctx.backupStatus(srv.history.backups[0]), /已结束 · 有缺口（1 处）/);
  assert.match(ctx.backupStatus(srv.history.backups[0]), /events · 整表 · 2026-01-01 至 2026-01-04（不含）/);
  assert.match(allText(byId('resumeList').children), /缺口：events · 整表 · 2026-01-01 至 2026-01-04（不含）/);
});

await test('M7: stale in-flight task log response is dropped after switching task and clearing filter', async () => {
  const srv = makeServer();
  srv.logEvents = [
    {Task: 'BK-1', Module: '备份', Message: 'bk1-private'},
    {Task: 'RS-2', Module: '恢复', Message: 'rs2-private'},
    {Task: '', Module: '系统', Message: 'global-line'},
    {Task: 'BK-1', Module: '备份', Message: 'bk1-second'},
  ];
  const {ctx, byId, logState} = await boot(srv);
  srv.status.busy = true;
  srv.status.tasks = [
    {id: 'BK-1', version: 'v-bk', kind: 'backup', source: '手动备份', progress: '1/4'},
    {id: 'RS-2', version: 'v-rs', kind: 'restore', source: '手动恢复', progress: '2/4'},
  ];
  await ctx.refresh(); await delay(20);
  const messages = () => visibleLogMessages(byId);
  // Hold BK-1's first log request in flight.
  srv.logHoldTask = 'BK-1';
  findButton(byId('taskList').children[0], '日志').onclick();
  await delay(20);
  assert.equal(srv.logQueue.length, 1, 'BK-1 log request is in flight');
  assert.equal(srv.logQueries.at(-1).task, 'BK-1');
  // Switch to RS-2 while the old request is still pending: new request must issue immediately.
  findButton(byId('taskList').children[1], '日志').onclick();
  await delay(30);
  assert.equal(srv.logQueries.at(-1).task, 'RS-2', 'switch must not be blocked by the in-flight request');
  assert.deepEqual(messages(), ['rs2-private'], 'RS-2 rows render before the stale response returns');
  // Release the late BK-1 response: it must not overwrite the RS-2 view.
  while (srv.logQueue.length) srv.logQueue.shift()();
  await delay(30);
  assert.match(byId('logTaskLabel').textContent, /#RS-2/);
  assert.deepEqual(messages(), ['rs2-private'], 'stale BK-1 response dropped after task switch');
  // Hold BK-1 again, then clear the filter while it is pending.
  findButton(byId('taskList').children[0], '日志').onclick();
  await delay(20);
  assert.equal(srv.logQueue.length, 1, 'second BK-1 log request is in flight');
  byId('logTaskClear').onclick();
  await delay(30);
  assert.equal(srv.logQueries.at(-1).task, undefined, 'clear filter issues the global query immediately');
  assert.equal(byId('logTaskFilter').hidden, true);
  assert.deepEqual(messages().sort(), ['bk1-private', 'bk1-second', 'global-line', 'rs2-private']);
  // Release the late task-scoped response: global rows must stay intact.
  while (srv.logQueue.length) srv.logQueue.shift()();
  await delay(30);
  assert.deepEqual(messages().sort(), ['bk1-private', 'bk1-second', 'global-line', 'rs2-private'], 'stale task response dropped after clearing filter');
});

await test('M8: visible log table clears immediately and never shows old rows while loading/failing', async () => {
  const srv = makeServer();
  srv.logEvents = [
    {Task: 'BK-1', Module: '备份', Message: 'bk1-private'},
    {Task: 'RS-2', Module: '恢复', Message: 'rs2-private'},
    {Task: '', Module: '系统', Message: 'global-line'},
  ];
  const {ctx, byId, logState} = await boot(srv);
  srv.status.busy = true;
  srv.status.tasks = [
    {id: 'BK-1', version: 'v-bk', kind: 'backup', source: '手动备份', progress: '1/4'},
    {id: 'RS-2', version: 'v-rs', kind: 'restore', source: '手动恢复', progress: '2/4'},
  ];
  await ctx.refresh(); await delay(20);

  // 1. Render BK-1 table with actual visible rows.
  srv.logHoldTask = 'BK-1';
  findButton(byId('taskList').children[0], '日志').onclick();
  await delay(20);
  assert.equal(srv.logQueue.length, 1, 'initial BK-1 log request is held');
  srv.logQueue.shift()();
  await delay(30);
  assert.deepEqual(visibleLogMessages(byId), ['bk1-private'], 'old task table has visible data');

  // 2. Refresh BK-1 while held: visible table clears immediately and shows loading.
  byId('logRefresh').onclick();
  await delay(20);
  assert.equal(srv.logQueue.length, 1, 'BK-1 refresh is held in flight');
  assert.match(visibleLogText(byId), /正在加载日志/);
  assert.equal(visibleLogRows(byId).length, 0, 'old visible rows removed during refresh');
  assert.doesNotMatch(visibleLogText(byId), /bk1-private/);

  // 3. Switch to RS-2 while both BK-1 refresh and RS-2 request are pending.
  srv.logHoldTask = 'RS-2';
  findButton(byId('taskList').children[1], '日志').onclick();
  await delay(20);
  assert.match(byId('logTaskLabel').textContent, /#RS-2/);
  assert.equal(srv.logQueue.length, 2, 'both old refresh and new task request are in flight');
  assert.match(visibleLogText(byId), /正在加载日志/);
  assert.equal(visibleLogRows(byId).length, 0, 'no old row visible while RS-2 loads');
  assert.doesNotMatch(visibleLogText(byId), /bk1-private|rs2-private/);

  // 4. Release the old BK-1 response while RS-2 is still pending: still loading, no old rows.
  srv.logQueue.shift()();
  await delay(30);
  assert.match(visibleLogText(byId), /正在加载日志/);
  assert.equal(visibleLogRows(byId).length, 0, 'late BK-1 response cannot repaint old rows');
  assert.doesNotMatch(visibleLogText(byId), /bk1-private/);

  // 5. Release the new RS-2 response: only RS-2 rows become visible.
  srv.logQueue.shift()();
  await delay(30);
  assert.deepEqual(visibleLogMessages(byId), ['rs2-private']);
  assert.doesNotMatch(visibleLogText(byId), /bk1-private/);

  // 6. New task request fails (HTTP 503): only the current query error is visible.
  srv.logHoldTask = null;
  srv.logFailTask = 'BK-1';
  findButton(byId('taskList').children[0], '日志').onclick();
  await delay(30);
  assert.match(byId('logTaskLabel').textContent, /#BK-1/);
  assert.equal(visibleLogRows(byId).length, 0, 'failed new request leaves no old rows');
  assert.match(visibleLogText(byId), /日志加载失败：日志服务暂不可用/);
  assert.doesNotMatch(visibleLogText(byId), /rs2-private|bk1-private/);
  assert.equal(logState.loading, false);

  // 7. Clear filter: global rows render and error/loading markers disappear.
  srv.logFailTask = null;
  byId('logTaskClear').onclick();
  await delay(30);
  assert.equal(byId('logTaskFilter').hidden, true);
  assert.deepEqual(visibleLogMessages(byId).sort(), ['bk1-private', 'global-line', 'rs2-private']);
  assert.doesNotMatch(visibleLogText(byId), /正在加载日志|日志加载失败/);

  // 8. Switching log level clears the visible table immediately while the new query is pending.
  srv.logHoldTask = 'BK-1';
  findButton(byId('taskList').children[0], '日志').onclick();
  await delay(20);
  srv.logQueue.shift()();
  await delay(30);
  assert.deepEqual(visibleLogMessages(byId), ['bk1-private']);
  byId('logLevel').value = 'debug';
  byId('logLevel').onchange();
  await delay(20);
  assert.equal(srv.logQueue.length, 1, 'level query is held in flight');
  assert.match(visibleLogText(byId), /正在加载日志/);
  assert.equal(visibleLogRows(byId).length, 0, 'old level rows cleared immediately');
  assert.doesNotMatch(visibleLogText(byId), /bk1-private/);
  srv.logQueue.shift()();
  await delay(30);
  assert.deepEqual(visibleLogMessages(byId), ['bk1-private']);
});

await test('M9: task card metrics show readMs, parallel duration note, unit rows/bytes/retries, and failure reason', async () => {
  const srv = makeServer();
  const {ctx, byId} = await boot(srv);
  srv.status.busy = true;
  srv.status.tasks = [{
    id: 'BK-9',
    version: 'v-bk-9',
    kind: 'backup',
    source: '手动备份',
    scope: 'events',
    stage: '复制到 NAS',
    stagingDir: 'D:\\BoltDumpStaging',
    progress: '1/2',
    metrics: {
      units: 2,
      totalMs: 1200,
      queryMs: 250,
      readMs: 310,
      localWriteMs: 40,
      flushSyncMs: 20,
      copyMs: 500,
      commitMs: 30,
      manifestMs: 15,
      queueWaitMs: 60,
      retryWaitMs: 90,
      rows: 456,
      bytes: 2048,
      retries: 2,
      recent: [{
        table: 'events',
        day: '2026-01-02',
        queryMs: 120,
        readMs: 180,
        localWriteMs: 20,
        flushSyncMs: 10,
        copyMs: 300,
        commitMs: 15,
        manifestMs: 8,
        queueWaitMs: 30,
        retryWaitMs: 50,
        totalMs: 650,
        stageSumMs: 733,
        rows: 123,
        bytes: 1024,
        bytesPerSec: 1575,
        retries: 2,
        result: 'failed',
        error: '[已隐藏] connection reset',
      }],
    },
  }];
  await ctx.refresh(); await delay(20);
  const text = textOf(byId('taskList').children[0]);
  assert.match(text, /多单元可并行重叠，阶段累计与单元总耗时均非任务墙钟/);
  assert.match(text, /读取传输 310 ms/);
  assert.match(text, /456 行/);
  assert.match(text, /最近单元 events 2026-01-02：/);
  assert.match(text, /读取传输 180 ms/);
  assert.match(text, /123 行/);
  assert.match(text, /重试 2 次/);
  assert.match(text, /失败原因 \[已隐藏\] connection reset/);
});

// Manifest tests use the real UI and control completion order at the HTTP boundary.
async function manifestHarness(opts = {}) {
  const {ctx, byId, state} = await boot(makeServer());
  ctx.show('history');
  const pending = [], resumes = [];
  const fetch = ctx.fetch;
  ctx.fetch = (url, reqOpts) => {
    if (url === '/api/manifest/preview') {
      const {path} = JSON.parse(reqOpts.body);
      return new Promise(resolve => pending.push({path, finish: data => resolve({
        ok: !data.error, json: async () => ({path, resumable: true, ...data}),
      })}));
    }
    if (url === '/api/resume') {
      const body = JSON.parse(reqOpts.body);
      resumes.push(body);
      if (opts.resumeNeedsConfirm && !body.nativeConfirmed) {
        return Promise.resolve({
          ok: false, status: 400,
          json: async () => ({error: '未压缩 Native 可能占用大量磁盘空间，请确认后继续', nativeConfirmationRequired: true}),
        });
      }
    }
    return fetch(url, reqOpts);
  };
  return {ctx, state, byId, pending, resumes, input: byId('manifestPath'), confirm: byId('resumeManifest')};
}

await test('清单切换立即撤销旧确认，过期成功或错误响应不覆盖新预览', async () => {
  const {ctx, state, byId, pending, resumes, input, confirm} = await manifestHarness();
  const a = ctx.loadManifest('A');
  pending[0].finish({id: 'id-A'});
  await a;
  assert.equal(confirm.disabled, false);
  const b = ctx.loadManifest('B');
  assert.equal(confirm.disabled, true);
  assert.equal(state.manifestPreview, null);
  confirm.onclick();
  assert.equal(resumes.length, 0);
  const c = ctx.loadManifest('C');
  const d = ctx.loadManifest('D');
  pending[2].finish({error: '过期错误'});
  await c;
  assert.equal(byId('loadManifest').disabled, true);
  assert.equal(byId('error').hidden, true);
  pending[3].finish({id: 'id-D'});
  await d;
  pending[1].finish({id: 'id-B'});
  await b;
  assert.equal(input.value, 'D');
  assert.equal(state.manifestPreview.id, 'id-D');
  confirm.onclick();
  confirm.onclick();
  assert.deepEqual(resumes, [{kind: 'backup', id: 'id-D', path: 'D'}]);
});

await test('编辑清单路径立即禁用确认，加载中的旧路径也失效', async () => {
  const {ctx, byId, pending, resumes, input, confirm} = await manifestHarness();
  const a = ctx.loadManifest('A');
  pending[0].finish({id: 'id-A'});
  await a;
  input.value = 'B';
  input.oninput();
  assert.ok(confirm.disabled && byId('manifestPreview').hidden);
  confirm.onclick();
  const b = ctx.loadManifest('B');
  input.value = 'C';
  input.oninput();
  assert.equal(byId('loadManifest').disabled, false);
  pending[1].finish({id: 'id-B'});
  await b;
  assert.equal(input.value, 'C');
  assert.equal(confirm.disabled, true);
  assert.equal(resumes.length, 0);
});

await test('原生拖放仅命中历史页可见区域，缩放后区内只预览一次', async () => {
  const {ctx, byId, pending, resumes, input} = await manifestHarness();
  const zone = byId('manifestDropZone');
  const bounds = [];
  Object.assign(ctx.window, {innerWidth: 500, innerHeight: 250, boltManifestDropZone: rect => bounds.push({...rect})});
  zone.getBoundingClientRect = () => ({left: 100, top: 50, right: 400, bottom: 100});
  zone.contains = () => false;
  ctx.document.elementFromPoint = (x, y) => x >= 100 && x < 400 && y >= 50 && y < 100 ? zone : null;
  const drop = ctx.window.__boltdumpManifestDrop;
  ctx.show('overview');
  assert.deepEqual(bounds.at(-1), {});
  drop('wrong-page', 0.5, 0.3);
  ctx.show('history');
  assert.deepEqual(bounds.at(-1), {left: 0.2, top: 0.2, right: 0.8, bottom: 0.4});
  drop('no-point');
  drop('outside', 0.1, 0.3);
  drop('edge', 0.5, 0.4);
  assert.equal(input.value, '');
  const path = String.raw`C:\备份 数据\backups\backup-test\manifest.json`;
  const request = drop(path, 0.5, 0.3);
  assert.deepEqual(pending.map(p => p.path), [path]);
  pending[0].finish({id: 'backup-test'});
  await request;
  assert.equal(input.value, path);
  assert.equal(resumes.length, 0);
});

await test('逐日展示已完成、待处理、处理中和失败日期，保留缺口说明', async () => {
  const {ctx, byId, pending} = await manifestHarness();
  const request = ctx.loadManifest('A');
  const dates = ['completed', 'pending', 'in_progress', 'failed'].map((status, i) => ({date: `2026-01-0${i+1}`, status, rows: 3}));
  pending[0].finish({id: 'A', tables: [{name: 'events', status: 'failed', dates}], gaps: [{table: 'events', day: '2026-01-04', reason: '导出超时'}]});
  await request;
  const text = el => el.textContent + el.children.map(text).join(' ');
  const preview = text(byId('manifestPreview'));
  for (const expected of ['2026-01-01：已完成 · 3 行', '2026-01-02：待处理', '2026-01-03：处理中', '2026-01-04：失败', '缺口：events', '导出超时']) {
    assert.ok(preview.includes(expected), preview);
  }
});

await test('清单路径续接未压缩 Native 弹出二次确认，取消不重试、确认携带 path 与 nativeConfirmed', async () => {
  const {ctx, state, byId, pending, resumes, confirm} = await manifestHarness({resumeNeedsConfirm: true});
  const path = String.raw`E:\nas\backups\backup-native\manifest.json`;

  const loadCancel = ctx.loadManifest(path);
  pending[0].finish({id: 'backup-native', exportFormat: 'native', compression: 'none'});
  await loadCancel;
  const text = el => el.textContent + el.children.map(text).join(' ');
  assert.ok(text(byId('manifestPreview')).includes('Native + 无压缩'));
  const canceled = confirm.onclick().catch(e => e);
  await delay(10);
  assert.equal(byId('dialog').open, true);
  assert.match(byId('dialogTitle').textContent, /未压缩 Native/);
  await byId('cancel').onclick();
  const cancelErr = await canceled;
  assert.match(cancelErr.message, /已取消/);
  assert.equal(cancelErr.kind, 'warning');
  assert.deepEqual(resumes, [{kind: 'backup', id: 'backup-native', path}]);

  ctx.show('history');
  const loadConfirm = ctx.loadManifest(path);
  pending[1].finish({id: 'backup-native', exportFormat: 'native', compression: 'none'});
  await loadConfirm;
  const confirmed = confirm.onclick();
  await delay(10);
  assert.equal(byId('dialog').open, true);
  await byId('confirm').onclick();
  await confirmed;
  assert.deepEqual(resumes, [
    {kind: 'backup', id: 'backup-native', path},
    {kind: 'backup', id: 'backup-native', path},
    {kind: 'backup', id: 'backup-native', path, nativeConfirmed: true},
  ]);
  assert.equal(state.view, 'history');
});

let failed = 0;
for (const [st, name] of results) {
  console.log(`${st === 'PASS' ? '✓' : '✗'} ${name}`);
  if (st === 'FAIL') failed++;
}
console.log(`${results.length - failed}/${results.length} passed`);
process.exit(failed ? 1 : 0);
