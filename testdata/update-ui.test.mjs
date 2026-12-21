// Node checks for the settings-page update flow (APP-25): version display,
// explicit confirmation before install, and busy progress rendering.
//   node testdata/update-ui.test.mjs
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {setTimeout as delay} from 'node:timers/promises';
import vm from 'node:vm';

const src = readFileSync(new URL('../internal/app/web/dashboard.js', import.meta.url), 'utf8');
const html = readFileSync(new URL('../internal/app/web/index.html', import.meta.url), 'utf8');

class DomNode { constructor(t) { this.text = t; this.textContent = t; } }
function makeEl(id) {
  const target = {
    id, tag: id, children: [], dataset: {}, style: {}, hidden: false, disabled: false, value: '', checked: false,
    textContent: '', className: '', open: false,
    classList: {toggle() {}, add() {}, remove() {}, contains() { return false; }},
  };
  return new Proxy(target, {
    get(t, p) {
      if (p in t) return t[p];
      if (p === 'querySelectorAll' || p === 'getElementsByTagName') return () => [];
      if (p === 'querySelector' || p === 'closest') return () => (p === 'querySelector' ? makeEl(id + ':q') : null);
      if (p === 'append' || p === 'appendChild' || p === 'insertBefore') return (...a) => { t.children.push(...a); };
      if (p === 'replaceChildren') return (...a) => { t.children = a; };
      if (p === 'insertRow') return () => { const r = makeEl('tr'); t.children.push(r); return r; };
      if (p === 'insertCell') return () => { const c = makeEl('td'); t.children.push(c); return c; };
      if (p === 'createTHead' || p === 'createTBody') return () => { const x = makeEl(p); t.children.push(x); return x; };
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

async function boot(server) {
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
  let updateStatus = server.status;
  const calls = [];
  const fetchStub = async (url, opts) => {
    const name = url.replace('/api/', '');
    calls.push([name, opts?.method || 'GET']);
    const respond = (ok, body, status = 200) => ({ok, status, json: async () => body});
    if (name === 'status') return respond(true, {busy: false, progress: '', schedules: [], task: null, destination: 'D:\\A', historyVersion: 0, update: updateStatus});
    if (name === 'config') return respond(true, {destination: 'D:\\A', profiles: [], active: '', schedules: [], clickhouse: {url: '', database: 'd', username: 'u'}});
    if (name === 'history') return respond(true, {backups: [], restores: [], destination: 'D:\\A'});
    if (name === 'update/status') return respond(true, updateStatus);
    if (name === 'update/check') {
      if (server.checkError) return respond(false, {error: server.checkError}, 500);
      updateStatus = server.checked || updateStatus;
      return respond(true, updateStatus);
    }
    if (name === 'update/download') { updateStatus = server.downloaded || updateStatus; return respond(true, updateStatus); }
    if (name === 'update/install') {
      if (server.installError) return respond(false, {error: server.installError}, 400);
      updateStatus = server.installed || updateStatus;
      return respond(true, updateStatus);
    }
    if (name.startsWith('logs')) return respond(true, {events: [], cursor: 0, more: false});
    return respond(true, true);
  };
  const sandbox = {
    document: documentStub, Option: class {}, window: {addEventListener() {}}, Node: DomNode, fetch: fetchStub,
    crypto: {randomUUID: () => 'uuid'}, console,
    setTimeout: (fn, ms) => setTimeout(fn, Math.min(ms || 0, 10)), clearTimeout,
  };
  sandbox.globalThis = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(src, sandbox, {filename: 'dashboard.js'});
  await delay(50);
  return {byId, calls, sandbox};
}

const baseUpdate = {
  phase: 'available', currentVersion: 'v0.1.0', dev: false, latestVersion: 'v0.1.1', latestNotes: '修复与改进',
  latestUrl: 'https://example.invalid/release', hasUpdate: true, prepared: false,
  message: '发现新版本 v0.1.1', error: '', progress: null, lastChecked: '2026-12-21T09:00:00Z',
};

// HTML has the required controls.
for (const id of ['updateCard', 'updateVersion', 'updateLatest', 'checkUpdate', 'downloadUpdate', 'installUpdate', 'updateProgress', 'updateError']) {
  assert.ok(html.includes(`id="${id}"`), `index.html missing #${id}`);
}

const server = {
  status: baseUpdate,
  checked: {...baseUpdate, phase: 'available'},
  downloaded: {...baseUpdate, phase: 'ready', prepared: true, message: '校验通过，准备重启'},
  installed: {...baseUpdate, phase: 'installing', prepared: true, message: '正在重启以完成更新'},
};
const {byId, calls, sandbox} = await boot(server);
assert.equal(byId('updateVersion').textContent, 'v0.1.0');
assert.equal(byId('updateLatest').textContent, 'v0.1.1');
assert.equal(byId('installUpdate').hidden, true, 'install button hidden before download verification');
assert.equal(byId('downloadUpdate').hidden, false, 'download button visible once update found');
await byId('checkUpdate').onclick();
assert.equal(calls.filter(c => c[0] === 'update/check').length, 1);

await byId('downloadUpdate').onclick();
assert.equal(calls.filter(c => c[0] === 'update/download').length, 1);
assert.equal(byId('installUpdate').hidden, false, 'install button shown only after verified download');
// Clicking install must ask for confirmation via the modal, not install immediately.
const installCallsBefore = calls.filter(c => c[0] === 'update/install').length;
await byId('installUpdate').onclick();
assert.equal(byId('dialog').open, true, 'confirmation dialog should open');
assert.equal(calls.filter(c => c[0] === 'update/install').length, installCallsBefore, 'no install before confirmation');
// Cancel leaves install untouched.
await byId('cancel').onclick();
assert.equal(byId('dialog').open, false);
assert.equal(calls.filter(c => c[0] === 'update/install').length, installCallsBefore);
// Confirm performs the install request.
await byId('installUpdate').onclick();
await byId('confirm').onclick();
await delay(20);
assert.equal(calls.filter(c => c[0] === 'update/install').length, 1);
assert.equal(byId('installUpdate').textContent, '正在重启并安装…');

// Dev builds display clearly and progress state renders.
const srv2 = {status: {...baseUpdate, currentVersion: 'dev', dev: true, phase: 'downloading', latestVersion: 'v0.1.1', hasUpdate: true, progress: {downloaded: 512, total: 1024, percent: 50}}};
const second = await boot(srv2);
assert.match(second.byId('updateVersion').textContent, /dev/);
assert.equal(second.byId('updateProgressWrap').hidden, false);
assert.equal(second.byId('updateProgress').value, 50);
assert.match(second.byId('updateProgressText').textContent, /50%/);
// Check failure surfaces the error and refreshes state.
second.sandbox.fetch = async () => ({ok: false, status: 500, json: async () => ({error: '检查更新失败：HTTP 500'})});
await second.sandbox.checkForUpdates();
assert.match(second.byId('errorText')?.textContent || second.byId('reason').textContent, /HTTP 500/);

console.log('update-ui checks passed');
process.exit(0);
