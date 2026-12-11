'use strict';
const $ = id => document.getElementById(id);
const views = ['overview','backup','history','restore','schedules','logs','settings'];
const state = {view:'overview', backupStep:1, restoreStep:1, backups:[], restores:[], schedules:[], destination:'', busy:false, selected:null, rule:false};
const labels = {pending:'待处理',in_progress:'处理中',completed:'已完成',failed:'失败',paused:'已暂停',running:'执行中',preflight:'同名表预检停止',interrupted:'中断待续接'};
function node(tag,text,cls){const n=document.createElement(tag);if(text!=null)n.textContent=text;if(cls)n.className=cls;return n;}
function action(label,run){const b=node('button',label,'btn btn-sm');b.onclick=run;return b;}
function table(headers,rows){if(!rows.length)return node('p','暂无记录','field-hint');const wrap=node('div',null,'table-wrap'),t=node('table'),head=t.createTHead().insertRow();for(const h of headers)head.append(node('th',h));const body=t.createTBody();for(const values of rows){const row=body.insertRow();for(const value of values){row.insertCell().append(value instanceof Node?value:document.createTextNode(value??'—'));}}wrap.append(t);return wrap;}
async function api(name,data){const resp=await fetch('/api/'+name,data===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)});const v=await resp.json();if(!resp.ok)throw Error(v.error||resp.statusText);return v;}
function error(msg,kind='error'){const card=$('error');card.hidden=!msg;card.dataset.kind=kind;$('toastTitle').textContent={success:'已完成',warning:'请检查输入',error:'操作失败'}[kind];$('reason').textContent=msg||'';}
$('dismiss').onclick=()=>error('');
// 日志视图按「页」读取服务端分级日志：分页用 before 游标向后翻，增量用
// 最新事件的 byteOff 向前补新行——任何一次刷新都不会整读日志文件。
const logState={rows:[],more:false,busy:false,level:'info'};
function renderLogs(){$('logMore').hidden=!logState.more;$('logRows').replaceChildren(table(['时间','级别','模块','消息'],logState.rows.map(r=>[new Date(r.Time).toLocaleString(),r.Level,r.Module,r.Message])));}
async function loadLogs(){if(logState.busy)return;logState.busy=true;try{const page=await api('logs?level='+logState.level+'&limit=200');logState.rows=page?.events||[];logState.more=!!page?.more;renderLogs();}finally{logState.busy=false;}}
async function loadOlderLogs(){if(logState.busy||!logState.more)return;logState.busy=true;try{const cursor=logState.rows.length?logState.rows[logState.rows.length-1].byteOff:0;const page=await api(`logs?level=${logState.level}&limit=200&before=${cursor}`);if(page?.events?.length)logState.rows=logState.rows.concat(page.events);logState.more=!!page?.more;renderLogs();}finally{logState.busy=false;}}
// 增量尾部拉取：取最新一页，只保留比当前最新行更新的条目；若一页装不下
// 新条目则回退到整页重载（下一次轮询再向前补齐）。
async function tailLogs(){if(logState.busy)return;if(!logState.rows.length)return loadLogs();logState.busy=true;try{const newest=logState.rows[0].byteOff;const page=await api('logs?level='+logState.level+'&limit=200');const events=page?.events||[];const fresh=events.filter(e=>e.byteOff>newest);const oldest=events.length?events[events.length-1]:null;if(oldest&&oldest.byteOff>newest){// >200 行突发：一页全是新行，已有列表与最新页之间出现缺口；
// 直接替换为最新页（比整页重载少一次请求），之后再增量补齐。
logState.rows=events;logState.more=!!page?.more;renderLogs();return;}if(fresh.length){logState.rows=fresh.concat(logState.rows);renderLogs();}logState.more=logState.more||!!page?.more;}finally{logState.busy=false;}}
function pollLogs(sig){const key=JSON.stringify(sig||{});if(pollLogs.last===key)return;pollLogs.last=key;if(state.view==='logs')void tailLogs();}
$('logLevel').onchange=()=>{logState.level=$('logLevel').value;void loadLogs();};
$('logRefresh').onclick=()=>loadLogs();
$('logMore').onclick=()=>loadOlderLogs();
window.addEventListener('unhandledrejection',e=>{error(e.reason?.message||String(e.reason),e.reason?.kind);});
function show(view){error('');if(view==='logs')void loadLogs();views.forEach(id=>$(id).hidden=id!==view);document.querySelectorAll('[data-nav]').forEach(n=>n.classList.toggle('active',n.dataset.nav===view));if((view==='history'||view==='restore')&&state.view!==view)void refresh(true);state.view=view;}
document.querySelectorAll('[data-nav],[data-go]').forEach(n=>n.onclick=()=>show(n.dataset.nav||n.dataset.go));
function steps(which,n){const prefix=which==='backup'?'b':'r';state[which+'Step']=n;Array.from($(which+'Steps').children).forEach((el,i)=>{el.classList.toggle('current',i+1===n);el.classList.toggle('done',i+1<n);$(prefix+(i+1)).hidden=i+1!==n;});if(which==='backup'){$('back').hidden=n===1;$('next').hidden=n===5;$('next').textContent=n===1?'测试连接并选择库表':'下一步';}error('');}
function connection(){return {...security("ch"),profileId:$("preset").value,url:$('chUrl').value.trim(),database:$('db').value.trim(),username:$('user').value.trim(),password:$('password').value};}
function validation(id,message){void api('validation',id).catch(()=>{});return Object.assign(Error(message),{kind:"warning"});}
function request(){const req={database:connection().database,destination:$('dest').value.trim(),tables:[...$('tableChoices').querySelectorAll(':checked')].map(n=>n.value)};if(!req.tables.length)throw validation('v0','请选择至少一张表');if($('range').value==='date'){const column=$('column').value.trim(),fromDay=$('from').value,toDay=$('to').value;if(!column||!fromDay||!toDay)throw validation('v1','请填写共用日期字段与起止日期。');const from=new Date(fromDay+'T00:00:00Z'),to=new Date(toDay+'T00:00:00Z');if(!(from<to))throw validation('v1','结束日期须晚于开始日期。');req.dateRange={column,from:from.toISOString(),to:to.toISOString()};req.split={enabled:$('splitEnabled').checked,concurrency:Number($('sliceConcurrency').value)};}return req;}
async function save(){const c=connection();const nd=$('dest').value.trim();const config=await api('config',{profileId:c.profileId,clickhouse:c,destination:nd,dataTimezone:$('dataTz')?$('dataTz').value.trim():''});if(nd!==curDest){curDest=nd;state.destination=nd;invalidateHistory();}updatePresets(config);fields(config.profiles.find(p=>p.id===config.active));$('profiles').replaceChildren(...config.profiles.map(p=>new Option(p.name,p.id)));$('profiles').value=config.active;$('password').value='';state.destination=$('dest').value.trim();}
$('range').onchange=()=>$('rangeFields').hidden=$('range').value!=='date';
function syncSplitFields(){const off=!$('splitEnabled').checked;$('sliceConcurrency').disabled=off;$('splitHint').textContent=off?'已关闭拆分：整个日期范围将用一条查询导出。':'拆分后按自然天（数据时区）逐日查询导出、可并发，中断续接以「表 × 天」为粒度复核；关闭后回到一次性范围查询。';}
$('splitEnabled').onchange=syncSplitFields;
$('next').onclick=async()=>{const step=state.backupStep;$('next').disabled=true;try{if(step===1){const list=await api('tables',connection());if(!list?.length)throw validation('v2','连接成功，但未读取到表；请检查源库名称和读取权限。');const old=new Set([...$('tableChoices').querySelectorAll(':checked')].map(n=>n.value));$('tableChoices').replaceChildren(...list.map(name=>{const label=node('label',null,'choice-card'),box=node('input');box.type='checkbox';box.value=name;box.checked=old.has(name);label.append(box,name);return label;}));}if(step>=2){const req=request();if(step===3){if(!/^(?:[A-Za-z]:[\\/]|\\\\[^\\]+\\[^\\]+)/.test(req.destination))throw validation('v3','请输入 Windows 绝对目录或 UNC 共享路径');$('review').replaceChildren(table(['参数','当前选择'],[['源连接',connection().url],['数据库',req.database],['库表',req.tables.join('、')],['范围',req.dateRange?rangeLabel(req.dateRange)+(req.split?.enabled?` · 按天拆分（并发 ${req.split.concurrency}）`:' · 一次性查询'):'全量'],['目标存储',req.destination]]));}}steps('backup',step+1);}finally{$('next').disabled=false;}};
$('back').onclick=()=>steps('backup',state.backupStep-1);
function modal(title,message,run,rule=false,labels={}){$('dialogTitle').textContent=title;$('dialogMessage').textContent=message;$('ruleFields').hidden=!rule;$('confirm').textContent=labels.confirm||'确认';$('cancel').textContent=labels.cancel||'取消';$('dialog').showModal();$('confirm').onclick=async()=>{if(rule&&(!$('ruleName').value.trim()||!$('clock').value)){$('dialogMessage').textContent='请填写规则名称及每日执行时间。';return;}$('dialog').close();await run();};}
$('stopTask').onclick=()=>{const task=state.task;if(!task)return;const kind=task.kind==='backup'?'备份':'恢复';const match=/^(\d+)\/(\d+)/.exec($('activeTask').textContent);const done=match?Number(match[1]):0;const consequences=task.kind==='backup'?`正在导出或拼装的当前表数据将被丢弃（下次续接时该表从其已完成的时间片之后继续）；进度计数 ${done} 为完成单元数——未拆分时是整表、拆分时是时间片，已完成的单元会保留，之后可在历史页续接。程序与定时调度不受影响。`:'正在写入的当前表将从其临时表断点续接；目标库可能留下 _boltdump_ 临时表，不会自动删除，需要时可手动清理。';modal(`停止${kind}任务？`,`当前任务：${task.source}。${consequences}`,async()=>{await api('tasks/cancel',{});await refresh(true);},false,{confirm:'停止任务',cancel:'继续执行'});};
$('cancel').onclick=()=>$('dialog').close();
function theme(dark){document.documentElement.dataset.theme=dark?'dark':'light';$('theme').textContent=dark?'切换浅色':'切换深色';}
// WebView origin uses a new loopback port per launch; persist non-secret preferences via config only if needed.
$('theme').onclick=()=>theme(document.documentElement.dataset.theme!=='dark');
function fmtDay(v){const d=new Date(v);return isNaN(d)?String(v):d.toISOString().slice(0,10);}
function rangeLabel(dr){return `${dr.column}：[${fmtDay(dr.from)}, ${fmtDay(dr.to)})`;}
function status(t){return labels[t.status]||t.status;}
function pathOf(m){return state.destination.replace(/[\\/]$/,'')+'\\backups\\'+m.id;}
function ready(m){return m.status==='completed'&&m.tables?.length&&m.tables.every(t=>t.status==='completed'&&t.createSql&&t.dataFile);}
function pick(m){state.selected=m;$('selectedVersion').textContent=`版本：${m.id} · 源库：${m.database}`;const days=[...new Set((m.tables||[]).flatMap(t=>t.dateFiles||[]).map(f=>f.date).sort())];const from=$('restoreFrom'),to=$('restoreTo');from.value='';to.value='';$('restoreDays').hidden=!days.length;if(days.length){from.min=days[0];from.max=days[days.length-1];to.min=days[0];to.max=days[days.length-1];$('restoreDayHint').textContent=`按天存储：可恢复日期 ${days[0]} ~ ${days[days.length-1]}（共 ${days.length} 天）。留空表示全部日期；只读取所选日期的文件，缺失日期会在恢复结果中列出。`;}else{for(const el of [from,to]){el.removeAttribute('min');el.removeAttribute('max');}}steps('restore',2);show('restore');}
// selectedDates maps the wizard's inclusive day pickers to the API's
// half-open [from, to) range, which is how the server filters day files.
function selectedDates(){if($('restoreDays').hidden)return null;const from=$('restoreFrom').value,to=$('restoreTo').value;if(!from&&!to)return null;if(!from||!to)throw validation('v6','请同时选择恢复的起始与结束日期');if(to<from)throw validation('v6','恢复结束日期不能早于起始日期');const end=new Date(to+'T00:00:00Z');end.setUTCDate(end.getUTCDate()+1);return{from:new Date(from+'T00:00:00Z').toISOString(),to:end.toISOString()};}
function report(t){
  state.report=t;
  const manifest=state.backups.find(m=>pathOf(m)===t.backupPath);
  const conflicts=t.conflicts||[];
  const rows=t.tables.map(row=>{
    const expected=row.backupRows??manifest?.tables.find(m=>m.name===row.name)?.rows;
    const actual=row.targetRows;
    const conflict=conflicts.includes(row.name);
    const restored=t.restored?.includes(row.name);
    const dayNote=row.skippedDates?.length?`，跳过 ${row.skippedDates.join('、')}`:'';
    const result=(row.skipped?'已跳过，未写入':restored?'已恢复':conflict?'目标已有同名表':status(row))+(row.restoredDates?.length?`（已恢复 ${row.restoredDates.join('、')}${dayNote}）`:dayNote?`（${dayNote.slice(1)}）`:'');
    let verdict='未核验';
    if(row.skipped) verdict='未写入，不作恢复核验';
    else if(row.countError) verdict='未核验：目标行数读取失败';
    else if(actual!=null && expected!=null && (restored||conflict)){
      const same=String(actual)===String(expected);
      verdict=restored?(same?'行数核验通过':'行数核验不一致'):(same?'预检：行数相同，未写入':'预检：行数不同，未写入');
    }
    return [row.name,expected??'未知',actual??'未知',result,verdict];
  });
  $('report').replaceChildren(node('p','目标：'+t.targetDatabase+' · '+status(t)+(t.error?' · '+t.error:''),conflicts.length?'callout warn':'callout info'),table(['表','备份清单行数','目标实测行数','恢复结果','核验结论'],rows));
  $('skip').hidden=t.status!=='preflight'||!conflicts.length;steps('restore',3);show('restore');
}
async function runJob(label,work,after){if(state.pending||state.busy)throw validation('v4','另一任务正在运行');state.pending=label;show('overview');$('activeTask').textContent=label;try{const result=await work();await refresh(true);after(result);}catch(e){if(!/手动停止/.test(e?.message||''))throw e;}finally{state.pending='';await refresh(true);}}
$('startBackup').onclick=()=>runJob('正在启动备份…',async()=>{const req=request();await save();return api('backups',req);},()=>show('history'));
function restore(policy){const target=$('target').value.trim();if(!target)throw validation('v5','请输入已存在的 Atomic 目标库');const dates=selectedDates();return runJob('正在预检并恢复…',()=>api('restores',{backupPath:pathOf(state.selected),targetDatabase:target,policy,...(dates?{dates}:{})}),report);}
$('choose').onclick=()=>steps('restore',1);$('startRestore').onclick=()=>restore('stop');$('retarget').onclick=()=>steps('restore',state.selected?2:1);$('skip').onclick=()=>modal('确认跳过同名表？',`以下表保持原样，不覆盖、不追加：${state.report.tables.filter(r=>state.report.conflicts.includes(r.name)).map(r=>r.name+'（目标 '+(r.targetRows??'未知')+' 行 / 备份 '+(r.backupRows??'未知')+' 行）').join('、')}。其余表继续恢复。`,()=>restore('skip'));
function resume(kind,item){return runJob('正在核验断点…',()=>api('resume',{kind,id:item.id,path:item.backupPath||pathOf(item)}),kind==='restore'?report:()=>show('history'));}
function backupRows(filter=''){return state.backups.filter(m=>`${m.id} ${m.database}`.toLowerCase().includes(filter.toLowerCase())).map(m=>[`${m.database} · ${m.id}`,new Date(m.createdAt).toLocaleString(),m.dateRange?'日期范围':'全量',`${m.tables?.length||0} 表 · ${(m.tables||[]).reduce((n,t)=>n+t.rows,0)} 行`,ready(m)?'已完成 · 可恢复':`不可恢复 · ${m.error||status(m)}`,ready(m)?action('选择此版本',()=>pick(m)):action('续接备份',()=>resume('backup',m))]);}
const columns=['源库 / 版本','创建时间','模式','数据量','状态','操作'];
function history(){ $('historyRows').replaceChildren(table(columns,backupRows($('search').value)));$('versions').replaceChildren(table(columns,backupRows()));}
$('search').oninput=history;
function showRecords(){history();$('navBadgeHistory').textContent=state.backups.length;const unfinished=state.backups.filter(m=>!ready(m)),rest=state.restores.filter(t=>!['completed','preflight'].includes(t.status));$('kpi0').textContent=state.backups.length-unfinished.length;$('kpi1').textContent=unfinished.length+rest.length;$('resumeList').replaceChildren(...[...unfinished,...rest].map(t=>{const line=node('div',`${t.id} · ${t.error||status(t)} · ${(t.tables||[]).map(x=>x.name+'：'+status(x)).join('、')} `);if(!state.busy)line.append(action('从已校验进度续接',()=>resume(t.backupPath?'restore':'backup',t)));return line;}));$('restoreTasks').replaceChildren(table(['目标库','状态','操作'],state.restores.map(t=>[t.targetDatabase,t.error||status(t),rest.includes(t)?action('续接恢复',()=>resume('restore',t)):action('查看报告',()=>{state.selected=state.backups.find(m=>pathOf(m)===t.backupPath);$('target').value=t.targetDatabase;if(state.selected)$('selectedVersion').textContent=state.selected.id;report(t);})])));}
function editRule(){const req=request();modal('新增每日定时规则',`使用 ${req.database} 的 ${req.tables.length} 张表，写入 ${req.destination}。`,async()=>{await save();const [hour,minute]=$('clock').value.split(':').map(Number);await api('schedules',[...state.schedules,{id:crypto.randomUUID(),name:$('ruleName').value.trim(),hour,minute,enabled:true,backup:req}]);await refresh(true);show('schedules');},true);}
$('planBackup').onclick=editRule;$('addRule').onclick=()=>{steps('backup',1);show('backup');};
function renderRules(){const schedules=state.schedules;const next=schedules.filter(s=>s.enabled).map(s=>new Date(s.nextRun)).sort((a,b)=>a-b)[0];$('navSchedDot').hidden=!next;$('nextRun').textContent='下次定时：'+(next?next.toLocaleString():'未设置');$('kpi2').textContent=schedules.length;$('rules').replaceChildren(table(['规则名称与范围','目标位置','下次执行','上次结果','操作'],schedules.map(s=>[s.name+' · '+s.backup.database,s.backup.destination,s.enabled?new Date(s.nextRun).toLocaleString():'已暂停',s.lastError||(!s.lastRun?.startsWith('0001')&&s.lastRun?new Date(s.lastRun).toLocaleString():'尚未执行'),action('删除',()=>modal('删除定时规则？',s.name,async()=>{await api('schedules',state.schedules.filter(x=>x.id!==s.id));await refresh(true);}))])));}
// Steady-state polling only touches the in-memory /api/status endpoint. The
// filesystem-scanning /api/history runs as a decoupled, single-flight
// background job triggered when the server-side state-file version or the
// destination changes, on first load, after a completed action, or when the
// user opens the history or restore views — never on every tick, so the
// dashboard does not compete with backups for files on a network share, and
// a hung share can never stall progress or the stop button.
let snapshot='',histKey='',histDirty=true,curDest='',histBusy=false,histQueued=null,poll=Promise.resolve(),lastBusy=null;
// Switching destination invalidates what is on screen immediately: records
// of the previous directory must not render, be picked for restore, or be
// resumed while the new directory's history is still loading.
function invalidateHistory(){state.backups=[];state.restores=[];state.selected=null;state.report=null;histKey='';snapshot='';showRecords();}
function requestHistory(key,force){histDirty=true;if(histBusy){histQueued={key,force:force||histQueued?.force||false};return;}histQueued=null;histBusy=true;(async()=>{try{for(;;){const h=await api('history');if((h?.destination??'')!==(curDest||'')){if(!histQueued)break;const q=histQueued;histQueued=null;key=q.key;force=q.force;continue;}const dataKey=JSON.stringify([h?.backups||[],h?.restores||[]]);histKey=key;const renderBusy=state.busy!==lastBusy;if(force||renderBusy||dataKey!==snapshot){snapshot=dataKey;state.backups=h?.backups||[];state.restores=h?.restores||[];showRecords();}if(histQueued){const q=histQueued;histQueued=null;key=q.key;force=q.force;}else{histDirty=false;break;}}}catch(e){/* key/dirty stay dirty: the next tick retries without user action */}finally{histBusy=false;}})();}
function refresh(force=false){poll=poll.catch(()=>{}).then(async()=>{
  const s=await api('status');
  lastBusy=state.busy;
  state.busy=s.busy;state.schedules=s.schedules||[];state.task=s.task||null;
  $('activeTask').textContent=s.progress||state.pending||'暂无运行中的任务';
  const stop=$('stopTask');if(state.task){stop.hidden=false;stop.textContent='停止'+(state.task.kind==='backup'?'备份':'恢复');}else{stop.hidden=true;}
  $('kpi3').textContent=s.busy?'执行中':'待命';
  $('statusText').textContent=s.busy?'当前任务：'+s.progress:'ClickHouse 单机 · 托盘调度待命';
  const match=/^(\d+)\/(\d+)/.exec(s.progress);$('progress').hidden=!match;if(match){$('progress').max=Number(match[2])||1;$('progress').value=Number(match[1]);}
  renderRules();
  const dest=s.destination||'';
  if($('dataTzHint')){const r=s.resolvedDataTimezone||'';$('dataTzHint').textContent=r?`随每个 ClickHouse 请求作为 session_timezone 发送；空值跟随操作系统。当前生效：${r}`:'随每个 ClickHouse 请求作为 session_timezone 发送；空值跟随操作系统。⚠ 无法解析操作系统时区，请手动指定 IANA 时区名。';}
  if(dest!==curDest){curDest=dest;state.destination=dest;invalidateHistory();}
  const key=String(s.historyVersion||0)+'|'+dest;
  if(force||key!==histKey||histDirty||state.busy!==lastBusy)requestHistory(key,force);
  pollLogs(s.logs);
});return poll;}
async function init(){const c=await api('config');applyConfig(c);if($('dataTz'))$('dataTz').value=c.dataTimezone||'';$('dest').value=state.destination=c.destination||'';steps('backup',1);steps('restore',1);theme(false);show('overview');try{await refresh(true);}finally{async function tick(){try{await refresh();}catch(e){error(e.message);}finally{setTimeout(tick,2500);}}setTimeout(tick,2500);}}
let editing;
function security(id){const tls=!$(id+'Security').hidden && $(id+'TLS').checked;return {tls,verify:tls && $(id+'Verify').checked};}
function syncSecurity(id){$(id+'Security').hidden=!/^clickhouse:\/\//i.test($(id+'Url').value.trim());$(id+'Options').hidden=!$(id+'TLS').checked;$(id+'Hint').textContent=$(id+'Verify').checked?'仅连接证书受信任且与主机名匹配的服务器。':'连接已加密，但未校验服务器身份。冒充的服务器可能获取你的凭据或数据。建议在生产环境开启证书校验。';}
function setSecurity(id,c){$(id+'TLS').checked=!!c?.tls;$(id+'Verify').checked=!!c?.verify;syncSecurity(id);}
for(const id of ['ch','p']){for(const suffix of ['Url','TLS','Verify'])$(id+suffix).oninput=()=>{syncSecurity(id);$(id==='p'?'pPassword':'password').value='';};}
function updatePresets(c){state.profiles=c.profiles;$('preset').replaceChildren(new Option('手工输入',''),...c.profiles.map(p=>new Option(p.name,p.id)));$('preset').value=c.active;}
// 连接参数键值对编辑（APP-9）：行即时编辑，键为空或重复即时标红；invalid 行不随请求发送。
let paramRows=[];
function validateParamKey(rows,idx){const key=(rows[idx].key||'').trim();if(!key)return true;return rows.some((p,j)=>j!==idx&&(p.key||'').trim().toLowerCase()===key.toLowerCase());}
function paramErrorCount(){return paramRows.reduce((n,p,i)=>n+(validateParamKey(paramRows,i)?1:0),0);}
function markParamValidity(){document.querySelectorAll('#paramList .param-row input[data-key]').forEach(el=>{el.classList.toggle('error',validateParamKey(paramRows,Number(el.dataset.idx)));});const bad=paramErrorCount()>0;$('paramError').hidden=!bad;$('paramHint').hidden=bad;tzParamNotice();}
// 应用级数据时区经由 session_timezone 发送：用户在同名参数里另写时值时明示会被覆盖，避免误以为自定义值生效。
function tzParamNotice(){const w=$('dataTzParamWarn');if(!w)return;const hit=paramRows.some(p=>(p.key||'').trim().toLowerCase()==='session_timezone');w.hidden=!hit;if(hit)w.textContent='此连接已填写 session_timezone 参数：应用级数据时区会覆盖该值，请在上方「数据时区」调整。';}
// Only valid rows ride on requests; empty or duplicate keys are never sent.
function paramsOut(){return paramRows.filter((p,i)=>!validateParamKey(paramRows,i)).map(p=>({key:p.key.trim(),value:p.value}));}
function renderParams(){
  const list=$('paramList');list.replaceChildren();
  if(!paramRows.length){list.append(node('div','未配置连接参数，请求将不携带任何自定义参数','param-empty'));markParamValidity();return;}
  const head=node('div',null,'param-row param-head');head.append(node('span','参数名'),node('span','参数值'),node('span','操作'));list.append(head);
  paramRows.forEach((p,i)=>{
    const row=node('div',null,'param-row');
    const key=node('input',null,'input mono');key.placeholder='如 session_timezone';key.value=p.key;key.dataset.key='';key.dataset.idx=i;key.setAttribute('aria-label','参数名 第'+(i+1)+'行');
    const val=node('input',null,'input mono');val.placeholder='参数值';val.value=p.value;val.dataset.idx=i;val.setAttribute('aria-label','参数值 第'+(i+1)+'行');
    key.oninput=()=>{paramRows[i].key=key.value;markParamValidity();};
    val.oninput=()=>{paramRows[i].value=val.value;};
    row.append(key,val,action('删除',()=>{paramRows.splice(i,1);renderParams();}));
    list.append(row);
  });
  markParamValidity();
}
$('addParam').onclick=()=>{paramRows.push({key:'',value:''});renderParams();const inputs=document.querySelectorAll('#paramList input[data-key]');const last=inputs[inputs.length-1];if(last)last.focus();};
$('preset').onchange=()=>{const c=state.profiles.find(p=>p.id===$('preset').value)?.connection;$('chUrl').value=c?.url||'';$('db').value=c?.database||'default';$('user').value=c?.username||'default';$('password').value='';setSecurity('ch',c);$('tableChoices').replaceChildren();};
function fields(p){editing=p?.id||'';$('pName').value=p?.name||'';$('pRemember').checked=!!p?.remember;$('pPassword').value='';const c=p?.connection||{};$('pUrl').value=c.url||'http://127.0.0.1:8123';$('pDb').value=c.database||'default';$('pUser').value=c.username||'default';setSecurity('p',c);paramRows=(c.params||[]).map(x=>({key:x.key,value:x.value}));renderParams();$('deleteProfile').disabled=!p;}
function applyConfig(c){updatePresets(c);const options=c.profiles.map(p=>new Option(p.name,p.id));$('profiles').replaceChildren(...options);$('profiles').value=c.active;fields(c.profiles.find(p=>p.id===c.active));$('chUrl').value=c.clickhouse.url;$('db').value=c.clickhouse.database;$('user').value=c.clickhouse.username;setSecurity('ch',c.clickhouse);$('password').value='';$('tableChoices').replaceChildren();steps('backup',1);state.selected=null;state.report=null;steps('restore',1);}
async function profile(cmd){applyConfig(await api('profile',cmd));if(cmd.action!=='select')error('连接配置已更新。','success');}
$('profiles').onchange=()=>profile({action:'select',id:$('profiles').value}).catch(async e=>{applyConfig(await api('config'));error(e.message);});$('newProfile').onclick=()=>{fields(null);$('pName').focus();};$('deleteProfile').onclick=()=>modal('删除连接？',$('pName').value,()=>profile({action:'delete',id:editing}));$('saveProfile').onclick=()=>{if(paramErrorCount()){error('参数名不能为空且不可重复，请修正后再保存。');return;}profile({action:'save',id:editing,name:$('pName').value.trim(),remember:$('pRemember').checked,connection:{...security("p"),url:$('pUrl').value.trim(),database:$('pDb').value.trim(),username:$('pUser').value.trim(),password:$('pPassword').value,params:paramsOut()}});};
// 数据时区与应用级保存：复用 save() 的 /api/config 通道；失败时 api() 抛出，error() 交给下方 catch。
if($('saveTz'))$('saveTz').onclick=async()=>{try{await save();error('数据时区已保存。','success');}catch(e){error(e.message);}};
if($('tzList')){let names=[];try{names=Intl.supportedValuesOf('timeZone')}catch{}
  const base=['UTC','Asia/Shanghai','Asia/Taipei','Asia/Tokyo','Asia/Seoul','Asia/Singapore','Europe/London','Europe/Berlin','America/New_York','America/Los_Angeles','Australia/Sydney'];
  const merged=[...new Set([...names,...base])];$('tzList').replaceChildren(...merged.map(z=>new Option(z,z)));
}
$('testProfile').onclick=async()=>{
  if(paramErrorCount()){error('参数名不能为空且不可重复，请修正后再测试连接。');return;}
  const body={...security("p"),url:$('pUrl').value.trim(),database:$('pDb').value.trim(),username:$('pUser').value.trim(),password:$('pPassword').value,params:paramsOut(),profileId:editing||''};
  $('testProfile').disabled=true;
  try{
    const list=await api('tables',body);
    error('连接成功 · 库 '+body.database+' 可读，共 '+(list?.length||0)+' 张表。','success');
  }finally{$('testProfile').disabled=false;}
};
$('chUrl').onchange=()=>{const raw=$('chUrl').value.trim();if(!/^clickhouse:\/\//i.test(raw))return;try{const u=new URL(raw);if(!u.hostname||u.search||u.hash)throw Error();const db=decodeURIComponent(u.pathname.slice(1)),user=decodeURIComponent(u.username),pwd=decodeURIComponent(u.password);if(db)$('db').value=db;if(user)$('user').value=user;if(pwd)$('password').value=pwd;$('chUrl').value='clickhouse://'+u.host;syncSecurity('ch');}catch{error(validation('v6','连接地址无效，请检查格式').message);}};
const bar=document.querySelector('.titlebar');
function windowAction(action){window.boltWindow?.(action);}
bar.querySelectorAll('[data-window]').forEach(b=>b.onclick=()=>windowAction(b.dataset.window));
bar.ondblclick=e=>{if(!e.target.closest('button'))windowAction('maximize');};
let drag;bar.onpointerdown=e=>{if(e.button===0&&!e.target.closest('button'))drag=[e.clientX,e.clientY];};bar.onpointermove=e=>{if(drag&&e.buttons===1&&Math.hypot(e.clientX-drag[0],e.clientY-drag[1])>3){drag=null;windowAction('drag');}};window.addEventListener('pointerup',()=>drag=null);
init();
