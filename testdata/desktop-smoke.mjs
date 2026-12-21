// Windows + Node 22+: node testdata/desktop-smoke.mjs path/to/boltdump.exe
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {createServer} from 'node:http';
import {mkdtemp,readFile,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join,resolve} from 'node:path';
import {createInterface} from 'node:readline';
const tmp=await mkdtemp(join(tmpdir(),'boltdump-ui-'));
const detail='x'.repeat(20480);
const jsonError=value=>`{"access_token":\n  "${value}",\n "error": "read timeout", "tail": "QA_JSON_END"}`;
const authCases=[];
for(const field of ['Authorization','Proxy-Authorization']){
 for(const sep of [' ', '\n  ']){
  const marker=`QA_AUTH_FIELD_${authCases.length}`;
  const tail=`read timeout; retry later; QA_AUTH_END_${authCases.length}`;
  const json=value=>`{"headers":{"${field}":${sep}"${value}"},"error":"${tail}"}`;
  authCases.push([json(`Bearer ${marker}`),json('[已隐藏]')]);
  authCases.push([`${field}:${sep}Bearer ${marker}; ${tail}`,`[已隐藏]; ${tail}`]);
 }
}
const count=3+authCases.length;
let sequence=0;
// After the error-injection phase the same server emulates a tiny ClickHouse:
// two tables, where 'users' streams one row and then never finishes, so the
// backup is guaranteed to be in flight when the UI stop button is pressed.
let mode='error';
const source=createServer((_,res)=>{
 if(mode==='ch'){
  const query=new URL(_.url,'http://x').searchParams.get('query')||'';
  res.writeHead(200,{'content-type':'application/json'});
  if(/SELECT name FROM system\.tables/.test(query)){
   res.end('{"name":"events"}\n{"name":"users"}\n');
   return;
  }
  if(/SHOW CREATE TABLE/.test(query)){
   const table=(query.match(/`default`\.`(\w+)`/)||[])[1]||'users';
   res.end(`{"statement":"CREATE TABLE default.${table} (id UInt32) ENGINE = Memory"}\n`);
   return;
  }
  if(/SELECT \* FROM/.test(query)){
   if(/`users`/.test(query)){
    // Never-ending export: one row, then silence. Client cancellation closes
    // the socket; closeAllConnections cleans up during teardown.
    res.write('{"id":1}\n');
    return;
   }
   res.end('{"id":1}\n');
   return;
  }
  res.end('');
  return;
 }
 const n=++sequence;
 res.writeHead(503);
 if(n>3){res.end(authCases[n-4][0]);return;}
 if(n===3){res.end(jsonError('QA_SYNTHETIC_ONLY'));return;}
 res.end(`Token: Bearer QA_ONLY_MARKER\nread timeout; token=test-token-${n} ${detail} clickhouse://reader:private@localhost/qa QA_END_${n}`);
});
const children=[];
function launch(cmd,args,options){const p=spawn(cmd,args,{stdio:['ignore','ignore','pipe'],...options});children.push(p);return p;}
async function match(stream,regex){for await(const line of createInterface({input:stream})){const m=line.match(regex);if(m)return m[1];}throw Error('service exited');}
let ws;
try {
 source.listen(0,'127.0.0.1');await once(source,'listening');
 const app=launch(resolve(process.argv[2]),['--no-browser'],{env:{...process.env,APPDATA:tmp}});
 const url=await match(app.stderr,/dashboard: (http:\/\/\S+)/);
 const edge=launch(join(process.env['ProgramFiles(x86)'],'Microsoft/Edge/Application/msedge.exe'),['--headless=new','--disable-gpu','--remote-debugging-port=0','--no-first-run','--user-data-dir='+join(tmp,'edge'),url]);
 const debug=new URL(await match(edge.stderr,/DevTools listening on (ws:\/\/\S+)/));
 const pages=await (await fetch('http://'+debug.host+'/json/list')).json();ws=new WebSocket(pages.find(p=>p.url.startsWith(url)).webSocketDebuggerUrl);await once(ws,'open');
 let seq=0;const pending=new Map();ws.onmessage=e=>{const v=JSON.parse(e.data);pending.get(v.id)?.(v);pending.delete(v.id)};
 const call=(method,params)=>new Promise((res,rej)=>{const id=++seq;pending.set(id,v=>v.error?rej(Error(v.error.message)):res(v.result));ws.send(JSON.stringify({id,method,params}))});
 await call('Emulation.setDeviceMetricsOverride',{width:1010,height:693,mobile:false,deviceScaleFactor:1});
 const run=async expression=>{const r=await call('Runtime.evaluate',{expression,awaitPromise:true,returnByValue:true});if(r.exceptionDetails)throw Error(r.exceptionDetails.exception?.description||r.exceptionDetails.text);return r.result.value};
 const wait=async expr=>{for(let i=0;i<200;i++){if(await run(expr))return;await new Promise(r=>setTimeout(r,100));}throw Error('UI timeout: '+expr)};
 await wait(`document.getElementById('profiles')?.options.length`);
 await run(`document.querySelector('[data-nav=backup]').click();$('chUrl').value='http://127.0.0.1:${source.address().port}'`);
 const size=`[$('backup').clientWidth,document.documentElement.scrollWidth,$('backup').scrollWidth,$('backup').clientWidth]`;
 const before=await run(size);
 for(let i=0;i<count;i++){
  await run(`$('next').click()`);
  await wait(`!$('next').disabled && !$('error').hidden`);
  const reason=await run(`$('reason').textContent`);
  assert.doesNotMatch(reason,/QA_ONLY_MARKER|QA_SYNTHETIC_ONLY|QA_AUTH_FIELD/);
  assert.match(reason,/\[已隐藏\]/);if(i<2)assert.match(reason,/read timeout/);
  assert.match(reason,/503/);if(i<2)assert.ok(reason.endsWith('QA_END_'+(i+1)));if(i===2)assert.ok(reason.includes('QA_JSON_END'));
  assert.ok(await run(`getComputedStyle($('error')).position==='fixed' && $('error').getBoundingClientRect().left>innerWidth/2 && $('error').getBoundingClientRect().top>innerHeight/2`));
  assert.deepEqual(await run(size),before);assert.equal(before[1],1010);assert.equal(before[2],before[3]);
 }
 await run(`document.querySelector('#error [data-go=logs]').click()`);await wait(`$('logRows').querySelectorAll('tbody tr').length===${count}`);
 const expected=[1,2].map(n=>`ClickHouse HTTP 503 Service Unavailable: [已隐藏]\nread timeout; [已隐藏] ${detail} [已隐藏] QA_END_${n}`);
 expected.push(...[jsonError('[已隐藏]'),...authCases.map(([,safe])=>safe)].map(body=>'ClickHouse HTTP 503 Service Unavailable: '+body));
 assert.deepEqual(await run(`[...$('logRows').querySelectorAll('tbody tr')].map(tr=>tr.cells[2].textContent)`),expected.toReversed());
 assert.deepEqual(JSON.parse(await readFile(join(tmp,'BoltDump','events.json'),'utf8')).map(row=>row.Message),expected);
 assert.equal(await run(`document.documentElement.scrollWidth`),1010);
 await run(`document.querySelector('[data-nav=settings]').click();$('theme').click()`);assert.equal(await run(`document.documentElement.dataset.theme`),'dark');await run(`$('theme').click()`);assert.equal(await run(`document.documentElement.dataset.theme`),'light');
 // Stop-a-running-task flow: fake ClickHouse serves two tables, the export of
 // 'users' never completes, and the stop button cancels it mid-stream.
 mode='ch';
 const destArg=JSON.stringify(join(tmp,'out'));
 await run(`document.querySelector('[data-nav=backup]').click();$('chUrl').value='http://127.0.0.1:${source.address().port}';$('db').value='default'`);
 await run(`$('next').click()`);
 await wait(`state.backupStep===2`);
 await wait(`$('tableChoices').querySelectorAll('input').length===2`);
 await run(`[...$('tableChoices').querySelectorAll('input')].forEach(b=>{b.checked=true});$('next').click()`);
 await wait(`state.backupStep===3`);
 await run(`$('dest').value=${destArg};$('next').click()`);
 await wait(`state.backupStep===4`);
 await run(`$('next').click()`);
 await wait(`state.backupStep===5`);
 await run(`$('startBackup').click()`);
 await wait(`!$('stopTask').hidden && $('activeTask').textContent.indexOf('1/2')===0`);
 await run(`$('stopTask').click()`);
 assert.equal(await run(`$('dialog').open`),true);
 assert.match(await run(`$('dialogTitle').textContent`),/^停止备份任务 #[^ ]+？$/);
 assert.match(await run(`$('confirm').textContent`),/^仅停止 #[^ ]+$/);
 assert.equal(await run(`$('cancel').textContent`),'继续执行');
 const dialogMessage=await run(`$('dialogMessage').textContent`);
 assert.match(dialogMessage,/本次仅停止任务 #[^ ]+（手动备份/);
 assert.match(dialogMessage,/已完成的单元会保留/);
 assert.match(dialogMessage,/可在历史页续接/);
 assert.match(dialogMessage,/其他任务与定时计划不受影响/);
 await run(`$('confirm').click()`);
 await wait(`!state.busy`);
 assert.equal(await run(`api('tasks/cancel',{}).then(JSON.stringify)`),'{"stopped":false}');
 const backupsAfterStop=await run(`api('history').then(h=>h.backups)`);
 assert.equal(backupsAfterStop.length,1);
 assert.equal(backupsAfterStop[0].status,'interrupted');
 assert.match(backupsAfterStop[0].error,/任务已手动停止/);
 assert.doesNotMatch(backupsAfterStop[0].error,/任务中断/);
 const stopLogs=(await run(`api('logs')`)).filter(l=>l.Category.includes('停止')||l.Message.includes('手动停止'));
 // Two entries in either order: the manual-stop marker and the errored
 // backup operation whose message carries the manual-stop wording.
 assert.equal(stopLogs.length,2);
 const marker=stopLogs.find(l=>l.Category==='备份 · 用户手动停止');
 assert.ok(marker,'manual-stop log entry missing');
 assert.equal(marker.Message,'成功');
 const backupEntry=stopLogs.find(l=>l.Category==='备份');
 assert.ok(backupEntry,'backup operation log entry missing');
 assert.match(backupEntry.Message,/手动停止/);
 const backupDir=join(tmp,'out','backups');
 const fs=await import('node:fs/promises');
 const ids=await fs.readdir(backupDir);
 assert.equal(ids.length,1);
 const files=await fs.readdir(join(backupDir,ids[0],'tables'));
 assert.ok(!files.some(f=>f.endsWith('.part')),'no .part files after stop: '+files.join(','));
 assert.ok(files.includes('events.jsonl'),'completed events table kept: '+files.join(','));
 console.log('PASS: Bearer and multiline JSON redacted in toasts, log page and disk; diagnostics and tails intact, stable width, theme round trip; stop button cancels a running backup mid-stream with manual-stop wording, resumable manifest and clean .part removal');
} finally {ws?.close();source.close();source.closeAllConnections?.();for(const p of children.reverse()){if(p.exitCode===null){const done=once(p,'exit');p.kill();await done;}}await rm(tmp,{recursive:true,force:true,maxRetries:8,retryDelay:250});}
