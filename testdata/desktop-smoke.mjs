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
const source=createServer((_,res)=>{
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
 const wait=async expr=>{for(let i=0;i<100;i++){if(await run(expr))return;await new Promise(r=>setTimeout(r,50));}throw Error('UI timeout: '+expr)};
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
 await run(`document.querySelector('[data-nav=settings]').click();$('theme').click()`);assert.equal(await run(`document.documentElement.dataset.theme`),'dark');await run(`$('theme').click()`);assert.equal(await run(`document.documentElement.dataset.theme`),'light');console.log('PASS: Bearer and multiline JSON redacted in toasts, log page and disk; diagnostics and tails intact, stable width, theme round trip');
} finally {ws?.close();source.close();for(const p of children.reverse()){if(p.exitCode===null){const done=once(p,'exit');p.kill();await done;}}await rm(tmp,{recursive:true,force:true,maxRetries:8,retryDelay:250});}
