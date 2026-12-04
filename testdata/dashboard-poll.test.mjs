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

class DomNode { constructor(t) { this.text = t; } }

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
      if (p === 'insertRow' || p === 'insertCell' || p === 'createTHead' || p === 'createTBody') {
        return () => makeEl(id + ':' + p);
      }
      if (p === 'showModal' || p === 'close' || p === 'focus' || p === 'setAttribute' || p === 'removeAttribute' || p === 'addEventListener') return () => {};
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
    if (name === 'logs') return respond(true, []);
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
  return {sandbox, byId, state, ctx: sandbox};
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

let failed = 0;
for (const [st, name] of results) {
  console.log(`${st === 'PASS' ? '✓' : '✗'} ${name}`);
  if (st === 'FAIL') failed++;
}
console.log(`${results.length - failed}/${results.length} passed`);
process.exit(failed ? 1 : 0);
