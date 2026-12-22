// APP-28 frontend checks for global export settings, Native confirmation gates,
// and the three settings groups. Run with `node testdata/export-settings.test.mjs`.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {setTimeout as delay} from 'node:timers/promises';
import vm from 'node:vm';

const src = readFileSync(new URL('../internal/app/web/dashboard.js', import.meta.url), 'utf8');
const html = readFileSync(new URL('../internal/app/web/index.html', import.meta.url), 'utf8');

class DomNode { constructor(text) { this.textContent = text; } }
function makeEl(id) {
  const target = {
    id, children: [], dataset: {}, style: {}, hidden: false, disabled: false,
    value: '', checked: false, textContent: '', className: '', open: false,
    classList: {toggle() {}, add() {}, remove() {}, contains() { return false; }},
  };
  return new Proxy(target, {
    get(t, p) {
      if (p in t) return t[p];
      if (p === 'querySelectorAll' || p === 'getElementsByTagName') return () => [];
      if (p === 'querySelector' || p === 'closest') return () => (p === 'querySelector' ? makeEl(`${id}:q`) : null);
      if (p === 'append' || p === 'appendChild' || p === 'insertBefore') return (...nodes) => t.children.push(...nodes);
      if (p === 'replaceChildren') return (...nodes) => { t.children = nodes; };
      if (p === 'insertRow') return () => { const row = makeEl('tr'); t.children.push(row); return row; };
      if (p === 'insertCell') return () => { const cell = makeEl('td'); t.children.push(cell); return cell; };
      if (p === 'createTHead' || p === 'createTBody') return () => { const node = makeEl(p); t.children.push(node); return node; };
      if (p === 'showModal') return () => { t.open = true; };
      if (p === 'close') return () => { t.open = false; };
      if (p === 'focus' || p === 'setAttribute' || p === 'removeAttribute' || p === 'addEventListener') return () => {};
      if (p === 'getAttribute') return () => null;
      return () => makeEl(`${id}:${String(p)}`);
    },
    set(t, p, value) { t[p] = value; return true; },
  });
}

function configFor(server) {
  return {
    exportFormat: server.exportFormat,
    compression: server.compression,
    destination: 'D:\\BoltDump',
    profiles: [{id: 'p', name: '默认', connection: {url: 'clickhouse://127.0.0.1:9000', database: 'default', username: 'default'}}],
    active: 'p', clickhouse: {url: 'clickhouse://127.0.0.1:9000', database: 'default', username: 'default'},
    schedules: [],
  };
}

async function boot(initial = {}) {
  const server = {exportFormat: 'native', compression: 'zstd', ...initial};
  const elements = new Map();
  const byId = id => { if (!elements.has(id)) elements.set(id, makeEl(id)); return elements.get(id); };
  const calls = [];
  const documentStub = {
    getElementById: byId,
    createElement: tag => makeEl(tag),
    createTextNode: text => new DomNode(text),
    querySelectorAll: () => [],
    querySelector: selector => makeEl(selector),
    documentElement: {dataset: {}},
  };
  const fetchStub = async (url, opts) => {
    const name = url.replace('/api/', '');
    const body = opts?.body ? JSON.parse(opts.body) : undefined;
    calls.push({name, method: opts?.method || 'GET', body});
    const respond = (ok, value, status = 200) => ({ok, status, json: async () => value});
    if (name === 'config') {
      if (body?.exportOnly) {
        server.exportFormat = body.exportFormat;
        server.compression = body.compression;
      }
      return respond(true, configFor(server));
    }
    if (name === 'status') return respond(true, {
      busy: false, progress: '', schedules: [], task: null, destination: 'D:\\BoltDump',
      historyVersion: 0, exportFormat: server.exportFormat, compression: server.compression,
    });
    if (name === 'history') return respond(true, {backups: [], restores: [], destination: 'D:\\BoltDump'});
    if (name === 'tables') return respond(true, ['events']);
    if (name === 'backups') return respond(true, {started: true});
    if (name === 'manifest/preview') return respond(true, {
      path: body.path, id: 'manifest-path-1', resumable: true,
      exportFormat: 'native', compression: 'none',
    });
    if (name === 'resume') {
      if (server.resumeNeedsConfirm && !body?.nativeConfirmed) return respond(false, {error: '需要确认 Native', nativeConfirmationRequired: true}, 400);
      return respond(true, {resumed: true});
    }
    if (name === 'schedules') return respond(true, true);
    if (name.startsWith('logs')) return respond(true, {events: [], more: false});
    return respond(true, true);
  };
  const sandbox = {
    document: documentStub, Option: class {}, Node: DomNode,
    window: {addEventListener() {}}, fetch: fetchStub, crypto: {randomUUID: () => 'rule-1'}, console,
    setTimeout: (fn, ms) => setTimeout(fn, Math.min(ms || 0, 10)), clearTimeout,
  };
  sandbox.globalThis = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(src, sandbox, {filename: 'dashboard.js'});
  await delay(30);
  return {server, byId, calls, sandbox};
}

// The settings page has exactly the three required groups, and local overrides
// are absent from both the backup wizard and the schedules page.
for (const id of ['settingsGroupBackup', 'settingsGroupConnection', 'settingsGroupAppearance', 'exportFormat', 'exportCompression', 'backupExportNotice', 'scheduleExportNotice']) {
  assert.ok(html.includes(`id="${id}"`), `index.html missing #${id}`);
}
const settingsStart = html.indexOf('<section id="settings"');
const schedulesStart = html.indexOf('<section id="schedules"');
const settingsHtml = html.slice(settingsStart, schedulesStart);
assert.equal((settingsHtml.match(/class="settings-group"/g) || []).length, 3);
const backupHtml = html.slice(html.indexOf('<section id="backup"'), settingsStart);
assert.equal((backupHtml.match(/id="exportFormat"|id="exportCompression"/g) || []).length, 0, 'wizard must not offer local export overrides');
const schedulesHtml = html.slice(schedulesStart);
assert.equal((schedulesHtml.match(/id="exportFormat"|id="exportCompression"/g) || []).length, 0, 'schedules must not offer local export overrides');

// A fresh configuration defaults to Native + zstd. A legacy response missing
// either field is normalized to JSONL + no compression in the frontend.
const fresh = await boot();
assert.equal(fresh.byId('exportFormat').value, 'native');
assert.equal(fresh.byId('exportCompression').value, 'zstd');
const legacy = await boot({exportFormat: '', compression: ''});
assert.equal(legacy.byId('exportFormat').value, 'jsonl');
assert.equal(legacy.byId('exportCompression').value, 'none');

// The four combinations render independently and save through exportOnly.
const combos = [['jsonl', 'none'], ['jsonl', 'zstd'], ['native', 'zstd'], ['native', 'none']];
for (const [format, compression] of combos) {
  const el = await boot({exportFormat: 'jsonl', compression: 'none'});
  el.byId('exportFormat').value = format;
  el.byId('exportCompression').value = compression;
  el.byId('exportFormat').onchange();
  el.byId('exportCompression').onchange();
  assert.match(el.byId('exportComboSummary').textContent, format === 'native' ? /Native/ : /JSONL/);
  if (format === 'native' && compression === 'none') {
    await el.byId('saveExport').onclick();
    assert.equal(el.byId('dialog').open, true, 'Native without compression requires confirmation');
    const before = el.calls.filter(c => c.name === 'config' && c.method === 'POST').length;
    await el.byId('cancel').onclick();
    assert.equal(el.calls.filter(c => c.name === 'config' && c.method === 'POST').length, before, 'cancel must not save risky settings');
    await el.byId('saveExport').onclick();
    await el.byId('confirm').onclick();
  } else {
    await el.byId('saveExport').onclick();
  }
  await delay(10);
  const saveCall = el.calls.find(c => c.name === 'config' && c.method === 'POST' && c.body?.exportOnly);
  assert.ok(saveCall, `missing exportOnly save for ${format}/${compression}`);
  assert.equal(saveCall.body.exportFormat, format);
  assert.equal(saveCall.body.compression, compression);
  assert.equal(saveCall.body.nativeConfirmed, format === 'native' && compression === 'none' ? true : undefined);
}

// Manual backup and schedule creation use the global Native + no-compression
// setting. Both actions cancel without a request, and confirm with the required
// nativeConfirmed field only on /api/backups. Schedules retain their old array body.
const risky = await boot({exportFormat: 'native', compression: 'none'});
risky.byId('tableChoices').querySelectorAll = () => [{checked: true, value: 'events'}];
risky.byId('dest').value = 'D:\\BoltDump';
risky.byId('range').value = 'full';
const backupBefore = risky.calls.filter(c => c.name === 'backups').length;
await risky.byId('startBackup').onclick();
assert.equal(risky.byId('dialog').open, true);
await risky.byId('cancel').onclick();
assert.equal(risky.calls.filter(c => c.name === 'backups').length, backupBefore);
await risky.byId('startBackup').onclick();
await risky.byId('confirm').onclick();
await delay(15);
const backupCall = risky.calls.find(c => c.name === 'backups');
assert.equal(backupCall.body.nativeConfirmed, true);

const scheduleBefore = risky.calls.filter(c => c.name === 'schedules').length;
await risky.byId('planBackup').onclick();
assert.equal(risky.byId('dialog').open, true);
await risky.byId('cancel').onclick();
assert.equal(risky.calls.filter(c => c.name === 'schedules').length, scheduleBefore);
await risky.byId('planBackup').onclick();
await risky.byId('confirm').onclick();
risky.byId('ruleName').value = '每日导出';
risky.byId('clock').value = '02:00';
await risky.byId('confirm').onclick();
await delay(15);
const scheduleCall = risky.calls.find(c => c.name === 'schedules');
assert.ok(scheduleCall, 'confirmed schedule should POST the original array');
assert.ok(Array.isArray(scheduleCall.body));
assert.equal(scheduleCall.body[0].backup.exportFormat, undefined, 'schedule body has no local export override');

// Resume confirmation is driven by the backend manifest response and retries
// only after explicit confirmation. Canceling makes no second resume request.
const resumeCancel = await boot({resumeNeedsConfirm: true});
resumeCancel.byId('historyRows').value = '';
const cancelResumePromise = resumeCancel.sandbox.resume('backup', {id: 'manifest-1', backupPath: 'D:\\BoltDump\\manifest-1'}).catch(error => error);
await delay(5);
assert.equal(resumeCancel.byId('dialog').open, true);
await resumeCancel.byId('cancel').onclick();
const cancelResumeError = await cancelResumePromise;
assert.match(cancelResumeError.message, /已取消/);
assert.equal(resumeCancel.calls.filter(c => c.name === 'resume').length, 1);
const resumeConfirm = await boot({resumeNeedsConfirm: true});
const confirmResumePromise = resumeConfirm.sandbox.resume('backup', {id: 'manifest-2', backupPath: 'D:\\BoltDump\\manifest-2'});
await delay(5);
await resumeConfirm.byId('confirm').onclick();
await confirmResumePromise;
const resumeCalls = resumeConfirm.calls.filter(c => c.name === 'resume');
assert.equal(resumeCalls.length, 2);
assert.equal(resumeCalls[1].body.nativeConfirmed, true);

// Explicit manifest.json path resume also triggers the Native confirmation
// dialog, cancels without retrying, and preserves path on confirmation.
const manifestPath = 'E:\\BoltDump\\backups\\manifest-path-1\\manifest.json';
const manifestCancel = await boot({resumeNeedsConfirm: true});
manifestCancel.byId('manifestPath').value = manifestPath;
await manifestCancel.byId('loadManifest').onclick();
await delay(10);
const manifestCancelPromise = manifestCancel.byId('resumeManifest').onclick().catch(error => error);
await delay(5);
assert.equal(manifestCancel.byId('dialog').open, true);
await manifestCancel.byId('cancel').onclick();
const manifestCancelError = await manifestCancelPromise;
assert.match(manifestCancelError.message, /已取消/);
assert.equal(manifestCancel.calls.filter(c => c.name === 'resume').length, 1);

const manifestConfirm = await boot({resumeNeedsConfirm: true});
manifestConfirm.byId('manifestPath').value = manifestPath;
await manifestConfirm.byId('loadManifest').onclick();
await delay(10);
const manifestConfirmPromise = manifestConfirm.byId('resumeManifest').onclick();
await delay(5);
assert.equal(manifestConfirm.byId('dialog').open, true);
await manifestConfirm.byId('confirm').onclick();
await manifestConfirmPromise;
const manifestResumeCalls = manifestConfirm.calls.filter(c => c.name === 'resume');
assert.equal(manifestResumeCalls.length, 2);
assert.equal(manifestResumeCalls[0].body.path, manifestPath);
assert.equal(manifestResumeCalls[1].body.path, manifestPath);
assert.equal(manifestResumeCalls[1].body.nativeConfirmed, true);

console.log('export-settings checks passed');
process.exit(0);
