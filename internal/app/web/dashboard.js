'use strict';
const $ = id => document.getElementById(id);
const views = ['overview','backup','history','restore','schedules','logs','settings'];
let lastActive = '';
const state = {view:'overview', backupStep:1, restoreStep:1, backups:[], restores:[], schedules:[], destination:'', busy:false, selected:null, manifestPreview:null, rule:false, verify:{fullVerify:false,concurrency:2}, verifyProgress:null, verifyError:null, tasks:[], task:null, stopLock:null, update:null, staging:null, export:{format:'jsonl',compression:'none'}, exportDraft:{format:'jsonl',compression:'none'}, exportDraftDirty:false, exportConfirmed:false};
const labels = {pending:'待处理',in_progress:'处理中',completed:'已完成',failed:'失败',paused:'已暂停',running:'执行中',preflight:'同名表预检停止',interrupted:'中断待续接'};
function node(tag,text,cls){const n=document.createElement(tag);if(text!=null)n.textContent=text;if(cls)n.className=cls;return n;}
function fmtMs(ms){const n=Number(ms)||0;if(n<1000)return n+' ms';if(n<60000)return (n/1000).toFixed(2)+' s';return Math.floor(n/60000)+' 分 '+Math.round((n%60000)/1000)+' 秒';}
function action(label,run){const b=node('button',label,'btn btn-sm');b.onclick=run;return b;}
function disabledAction(label){const b=node('button',label,'btn btn-sm');b.disabled=true;return b;}
function taskKind(kind){return kind==='restore'?'恢复':'备份';}
function activeTaskById(id,version){return state.tasks.find(t=>t.id===id&&t.version===version);}
function activeVersion(version){return Boolean(version)&&state.tasks.some(t=>t.version===version);}
// Legacy single-task status (no task versions) blocks resume while busy;
// real parallel tasks only block the version that is actually running.
function resumeBlocked(version){if(!state.busy)return false;if(!state.tasks.length||state.tasks.some(t=>!t.version))return true;return Boolean(version)&&activeVersion(version);}
function taskRetrying(t){return (t.retries||[]).some(r=>r&&r.next);}
function unitPlace(r){if(r.day)return `日期 ${r.day}`;if(r.rangeFrom&&r.rangeTo)return `整表 · ${r.rangeFrom} 至 ${r.rangeTo}（不含）`;return '整表';}
function retryLine(r,now){const ms=Date.parse(r.next||'');const left=isFinite(ms)?Math.max(0,Math.ceil((ms-now)/1000)):0;const when=isFinite(ms)?new Date(ms).toLocaleTimeString():'—';const attempt=Math.min(3,Math.max(1,Number(r.attempts)||1));return `${r.table||'表'} · ${unitPlace(r)} · ${r.reason||'导出读取中断'} · 已尝试 ${r.attempts||0} 次 · 下次重试 ${when}${left?`（剩余 ${left} 秒）`:''} · 第 ${attempt}/3 次重试`;}
function gapLine(g){return `${g.table||'表'} · ${unitPlace(g)} · ${g.reason||'导出读取中断'} · 已尝试 ${g.attempts||0} 次`;}
function renderUnitMetricLine(u){
 const speed=u.bytesPerSec?` · ${fmtBytes(u.bytesPerSec)}/s`:'';
 const reason=u.error?` · 失败原因 ${u.error}`:'';
 return node('div',`最近单元 ${u.table||'表'}${u.day?' '+u.day:''}：查询 ${fmtMs(u.queryMs)} / 读取传输 ${fmtMs(u.readMs)} / 本地 ${fmtMs(u.localWriteMs)} / 刷新同步 ${fmtMs(u.flushSyncMs)} / 复制 ${fmtMs(u.copyMs)} / 提交 ${fmtMs(u.commitMs)} / 清单 ${fmtMs(u.manifestMs)} / 排队 ${fmtMs(u.queueWaitMs)} / 重试等待 ${fmtMs(u.retryWaitMs)} · 总 ${fmtMs(u.totalMs)}（阶段累计 ${fmtMs(u.stageSumMs)}）· ${u.rows||0} 行 / ${fmtBytes(u.bytes)}${speed} · 重试 ${u.retries||0} 次 · ${u.result||''}${reason}`,'field-hint mono');
}
function renderTaskMetrics(card,m){
 if(!m)return;
 card.append(node('div',`性能（${m.units||0} 个单元，多单元可并行重叠，阶段累计与单元总耗时均非任务墙钟）：单元总耗时累计 ${fmtMs(m.totalMs)} · 查询 ${fmtMs(m.queryMs)} · 读取传输 ${fmtMs(m.readMs)} · 本地写入 ${fmtMs(m.localWriteMs)} · 刷新同步 ${fmtMs(m.flushSyncMs)} · 复制 ${fmtMs(m.copyMs)} · 提交 ${fmtMs(m.commitMs)} · 清单 ${fmtMs(m.manifestMs)} · 排队 ${fmtMs(m.queueWaitMs)} · 重试等待 ${fmtMs(m.retryWaitMs)} · ${m.rows||0} 行 / ${fmtBytes(m.bytes)} · 重试 ${m.retries||0} 次`,'field-hint mono'));
 for(const u of (m.recent||[]).slice(-2))card.append(renderUnitMetricLine(u));
 if(m.hint)card.append(node('div',m.hint,'callout warn'));
}
function renderTaskCard(t,now){
 const retrying=taskRetrying(t),gaps=t.gaps||[],card=node('div',null,'callout '+(retrying?'warn':(gaps.length?'danger':'info')));
 const head=node('div',null,'toast-head');
 head.append(node('strong',`${taskKind(t.kind)} · #${t.id||'当前任务'} · ${t.source||''}`),node('span',retrying?'重试等待中':(gaps.length?'已有缺口 · 继续导出':'执行中'),'pill '+(retrying?'pill-warning':(gaps.length?'pill-danger':'pill-info'))));
 card.append(head,node('div',`${t.scope?t.scope+' · ':''}${t.progress||'准备中'}`,'field-hint mono'));
 if(t.stage||t.stagingDir)card.append(node('div',`当前阶段：${t.stage||'准备中'} · 本地中转目录：${t.stagingDir||'—'}`,(t.stage==='复制到 NAS'||t.stage==='查询到本地'||t.stage==='提交确认'||t.stage==='写入本地目标')?'callout info mono':'field-hint mono'));
 renderTaskMetrics(card,t.metrics);
 if(t.verify){const full=t.verify.mode==='full';card.append(node('div',`${full?'完整核验 (SHA-256)':'快速核验'} · 并发 ${t.verify.concurrency||2} · 已核验 ${t.verify.verifiedFiles||0}/${t.verify.totalFiles||0} 个文件`,'field-hint mono'));}
 for(const r of (t.retries||[]))if(r&&r.next)card.append(node('div',retryLine(r,now),'callout warn mono'));
 if(gaps.length)card.append(node('div',`已有缺口 · 其余日期或表继续导出，结束后汇总，不标记成功：${gaps.map(gapLine).join('；')}`,'callout warn'));
 const stop=action(`仅停止 #${t.id||'当前任务'}`,()=>openStopDialog(t));stop.disabled=!!t.stopping||!t.id;if(t.stopping){stop.textContent='正在停止…';}
 const logBtn=action('日志',()=>showTaskLogs(t));logBtn.disabled=!t.id;
 const acts=node('div',null,'task-acts');acts.append(logBtn,stop);card.append(acts);
 return card;
}
function renderTasks(){const list=$('taskList');if(!list)return;if(!state.tasks.length){list.replaceChildren();return;}const now=Date.now();list.replaceChildren(...state.tasks.map(t=>renderTaskCard(t,now)));}
function table(headers,rows){if(!rows.length)return node('p','暂无记录','field-hint');const wrap=node('div',null,'table-wrap'),t=node('table'),head=t.createTHead().insertRow();for(const h of headers)head.append(node('th',h));const body=t.createTBody();for(const values of rows){const row=body.insertRow();for(const value of values){row.insertCell().append(value instanceof Node?value:document.createTextNode(value??'—'));}}wrap.append(t);return wrap;}
async function api(name,data){const resp=await fetch('/api/'+name,data===undefined?{}:{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)});const v=await resp.json();if(!resp.ok){if(name==='resume'&&data?.kind==='backup'&&v.nativeConfirmationRequired&&!data.nativeConfirmed){return await new Promise((resolve,reject)=>{modal('确认使用未压缩 Native 续接？','该断点续接清单标记为未压缩 Native，继续操作可能明显增加磁盘占用。请确认目标磁盘有足够空间。',async()=>{try{resolve(await api(name,{...data,nativeConfirmed:true}));}catch(e){reject(e);}},false,{confirm:'确认续接',cancel:'取消'},()=>reject(Object.assign(Error('已取消未压缩 Native 续接'),{kind:'warning'})));});}const e=Error(v.error||resp.statusText);if(v.verifyError)e.verifyError=v.verifyError;throw e;}return v;}
function normalizeExportConfig(c){return {format:c?.exportFormat==='native'?'native':'jsonl',compression:c?.compression==='zstd'?'zstd':'none'};}
function exportLabel(c=state.export){return `${c.format==='native'?'Native':'JSONL'} + ${c.compression==='zstd'?'zstd':'无压缩'}`;}
function exportExtension(c=state.export){if(c.format==='native')return c.compression==='zstd'?'.native.zst':'.native';return c.compression==='zstd'?'.jsonl.zst':'.jsonl';}
function exportIsRisky(c=state.export){return c.format==='native'&&c.compression==='none';}
function exportNoticeText(c=state.export){const label=exportLabel(c);const extension=exportExtension(c);return `当前全局设置：${label} · 文件扩展名 ${extension}。向导和定时任务统一使用此值，不提供局部覆盖。`+(exportIsRisky(c)?' 未压缩 Native 可能明显增大文件，启动前需要确认磁盘空间。':'');}
function setExportFeedback(kind,message){const el=$('exportSaveStatus');if(!el)return;if(!message){el.hidden=true;el.replaceChildren();return;}el.hidden=false;el.className='callout '+kind;el.replaceChildren(node('div',message));}
function renderExportContext(){const current=state.export;const draft=state.exportDraft;const format=$('exportFormat'),compression=$('exportCompression');if(format)format.value=draft.format;if(compression)compression.value=draft.compression;const pill=$('exportSavedPill');if(pill){pill.textContent='已保存：'+exportLabel(current);pill.className='pill '+(exportIsRisky(current)?'pill-warning':'pill-info');}const summary=$('exportComboSummary');if(summary)summary.textContent='当前选择：'+exportLabel(draft)+' · 文件扩展名 '+exportExtension(draft)+(exportLabel(draft)===exportLabel(current)?'':' · 尚未保存');const risk=$('exportRisk');if(risk)risk.hidden=!exportIsRisky(draft);const backupNotice=$('backupExportNotice');if(backupNotice){backupNotice.className='callout '+(exportIsRisky(current)?'warn':'info');backupNotice.textContent=exportNoticeText(current);}const scheduleNotice=$('scheduleExportNotice');if(scheduleNotice){scheduleNotice.className='callout '+(exportIsRisky(current)?'warn':'info');scheduleNotice.textContent=exportNoticeText(current);}}
function applyExportConfig(c){const next=normalizeExportConfig(c);state.export={...next};state.exportDraft={...next};state.exportDraftDirty=false;state.exportConfirmed=!exportIsRisky(next);renderExportContext();}
function exportPayload(confirmed){const payload={exportOnly:true,exportFormat:state.exportDraft.format,compression:state.exportDraft.compression};if(confirmed&&exportIsRisky(state.exportDraft))payload.nativeConfirmed=true;return payload;}
async function commitExportSettings(nativeConfirmed=false){const saved=await api('config',exportPayload(nativeConfirmed));const current=normalizeExportConfig(saved);applyExportConfig({...saved,exportFormat:current.format,compression:current.compression});state.exportConfirmed=nativeConfirmed||!exportIsRisky(state.export);setExportFeedback('success','已保存全局导出设置：'+exportLabel(state.export)+'（后续新建备份和定时任务生效）。');error('导出格式与压缩设置已保存。','success');}
function saveExportSettings(){state.exportDraft={format:$('exportFormat')?.value==='native'?'native':'jsonl',compression:$('exportCompression')?.value==='zstd'?'zstd':'none'};state.exportDraftDirty=true;renderExportContext();const save=async()=>{try{await commitExportSettings(exportIsRisky(state.exportDraft));}catch(e){setExportFeedback('danger','保存失败：'+e.message);error(e.message);}};if(exportIsRisky(state.exportDraft)){modal('确认使用未压缩 Native？','未压缩 Native 可能明显增加磁盘占用。请确认目标磁盘有足够空间，确认后才会保存全局设置。',save,false,{confirm:'确认保存',cancel:'取消'});}else void save();}
function updateExportDraft(){state.exportDraft={format:$('exportFormat')?.value==='native'?'native':'jsonl',compression:$('exportCompression')?.value==='zstd'?'zstd':'none'};state.exportDraftDirty=true;setExportFeedback('','');renderExportContext();}
if($('exportFormat'))$('exportFormat').onchange=updateExportDraft;
if($('exportCompression'))$('exportCompression').onchange=updateExportDraft;
if($('saveExport'))$('saveExport').onclick=saveExportSettings;
function error(msg,kind='error'){const card=$('error');card.hidden=!msg;card.dataset.kind=kind;$('toastTitle').textContent={success:'已完成',warning:'请检查输入',error:'操作失败'}[kind];$('reason').textContent=msg||'';}
$('dismiss').onclick=()=>error('');
// 日志视图按「页」读取服务端分级日志：分页用 before 游标向后翻，增量用
// 最新事件的 byteOff 向前补新行——任何一次刷新都不会整读日志文件。
// 每次请求带递增序号与查询键；切换任务/级别/清除筛选后旧响应即使晚到，
// 也会在写入前被丢弃，不会用旧任务日志覆盖当前视图。
const logState={rows:[],more:false,busy:false,level:'info',task:'',table:'',day:'',seq:0,loading:false,error:''};
function logQuery(extra=''){const task=logState.task?'&task='+encodeURIComponent(logState.task):'';const table=logState.table?'&table='+encodeURIComponent(logState.table):'';const day=logState.day?'&day='+encodeURIComponent(logState.day):'';return `logs?level=${logState.level}&limit=200${extra}${task}${table}${day}`;}
function updateLogTask(){const box=$('logTaskFilter');if(!box)return;box.hidden=!logState.task;if(logState.task&&$('logTaskLabel'))$('logTaskLabel').textContent='仅显示任务 #'+logState.task;}
function logMessage(r){const prefix=r.Table?`[${r.Table}${r.Day?' '+r.Day:''}] `:(r.Day?`[${r.Day}] `:'');return prefix+(r.Message||'');}
function renderLogs(){$('logMore').hidden=!logState.more;if(logState.error){$('logRows').replaceChildren(node('p','日志加载失败：'+logState.error,'field-hint'));return;}if(logState.loading){$('logRows').replaceChildren(node('p','正在加载日志…','field-hint'));return;}$('logRows').replaceChildren(table(['时间','级别','模块','消息'],logState.rows.map(r=>[new Date(r.Time).toLocaleString(),r.Level,r.Module,logMessage(r)])));}
function logRequestKey(){return `${logState.level}|${logState.task}|${logState.table}|${logState.day}`;}
function beginLogRequest(){const req={seq:++logState.seq,key:logRequestKey()};logState.busy=true;return req;}
function logRequestCurrent(req){return req.seq===logState.seq&&req.key===logRequestKey();}
function finishLogRequest(req){if(req.seq===logState.seq)logState.busy=false;}
async function loadLogs(){const req=beginLogRequest();logState.rows=[];logState.more=false;logState.error='';logState.loading=true;renderLogs();try{const page=await api(logQuery());if(!logRequestCurrent(req))return;logState.rows=page?.events||[];logState.more=!!page?.more;logState.error='';logState.loading=false;renderLogs();}catch(err){if(!logRequestCurrent(req))return;logState.rows=[];logState.more=false;logState.error=err?.message||String(err);logState.loading=false;renderLogs();}finally{finishLogRequest(req);}}
async function loadOlderLogs(){if(logState.busy||!logState.more)return;const req=beginLogRequest();try{const cursor=logState.rows.length?logState.rows[logState.rows.length-1].byteOff:0;const page=await api(logQuery('&before='+cursor));if(!logRequestCurrent(req))return;if(page?.events?.length)logState.rows=logState.rows.concat(page.events);logState.more=!!page?.more;renderLogs();}finally{finishLogRequest(req);}}
// 增量尾部拉取：取最新一页，只保留比当前最新行更新的条目；若一页装不下
// 新条目则回退到整页重载（下一次轮询再向前补齐）。
async function tailLogs(){if(logState.busy)return;if(!logState.rows.length)return loadLogs();const req=beginLogRequest();try{const newest=logState.rows[0].byteOff;const page=await api(logQuery());if(!logRequestCurrent(req))return;const events=page?.events||[];const fresh=events.filter(e=>e.byteOff>newest);const oldest=events.length?events[events.length-1]:null;if(oldest&&oldest.byteOff>newest){// >200 行突发：一页全是新行，已有列表与最新页之间出现缺口；
// 直接替换为最新页（比整页重载少一次请求），之后再增量补齐。
logState.rows=events;logState.more=!!page?.more;renderLogs();return;}if(fresh.length){logState.rows=fresh.concat(logState.rows);renderLogs();}logState.more=logState.more||!!page?.more;}finally{finishLogRequest(req);}}
function pollLogs(sig){const key=JSON.stringify(sig||{});if(pollLogs.last===key)return;pollLogs.last=key;if(state.view==='logs')void tailLogs();}
$('logLevel').onchange=()=>{logState.level=$('logLevel').value;logState.seq++;void loadLogs();};
if($('logTable'))$('logTable').onchange=()=>{logState.table=$('logTable').value.trim();logState.seq++;void loadLogs();};
if($('logDay'))$('logDay').onchange=()=>{logState.day=$('logDay').value.trim();logState.seq++;void loadLogs();};
$('logRefresh').onclick=()=>loadLogs();
$('logMore').onclick=()=>loadOlderLogs();
$('logTaskClear').onclick=()=>{logState.task='';logState.table='';logState.day='';if($('logTable'))$('logTable').value='';if($('logDay'))$('logDay').value='';logState.seq++;logState.rows=[];logState.more=false;logState.busy=false;updateLogTask();void loadLogs();};
function showTaskLogs(t){if(!t?.id)return;logState.task=t.id;logState.table='';logState.day='';if($('logTable'))$('logTable').value='';if($('logDay'))$('logDay').value='';logState.seq++;logState.rows=[];logState.more=false;logState.busy=false;updateLogTask();show('logs',true);}
window.addEventListener('unhandledrejection',e=>{error(e.reason?.message||String(e.reason),e.reason?.kind);});
function show(view,keepLogTask=false){error('');if(view==='logs'){if(!keepLogTask){if(logState.task||logState.table||logState.day){logState.task='';logState.table='';logState.day='';if($('logTable'))$('logTable').value='';if($('logDay'))$('logDay').value='';logState.rows=[];logState.more=false;}}updateLogTask();void loadLogs();}views.forEach(id=>$(id).hidden=id!==view);document.querySelectorAll('[data-nav]').forEach(n=>n.classList.toggle('active',n.dataset.nav===view));if((view==='history'||view==='restore')&&state.view!==view)void refresh(true);state.view=view;syncManifestDropZone();}
document.querySelectorAll('[data-nav],[data-go]').forEach(n=>n.onclick=()=>show(n.dataset.nav||n.dataset.go));
function steps(which,n){const prefix=which==='backup'?'b':'r';state[which+'Step']=n;Array.from($(which+'Steps').children).forEach((el,i)=>{el.classList.toggle('current',i+1===n);el.classList.toggle('done',i+1<n);$(prefix+(i+1)).hidden=i+1!==n;});if(which==='backup'){$('back').hidden=n===1;$('next').hidden=n===5;$('next').textContent=n===1?'测试连接并选择库表':'下一步';}error('');}
function connection(){return {...security("ch"),profileId:$("preset").value,url:$('chUrl').value.trim(),database:$('db').value.trim(),username:$('user').value.trim(),password:$('password').value};}
function validation(id,message){void api('validation',id).catch(()=>{});return Object.assign(Error(message),{kind:"warning"});}
function request(){const req={database:connection().database,destination:$('dest').value.trim(),tables:[...$('tableChoices').querySelectorAll(':checked')].map(n=>n.value)};if(!req.tables.length)throw validation('v0','请选择至少一张表');if($('range').value==='date'){const column=$('column').value.trim(),fromDay=$('from').value,toDay=$('to').value;if(!column||!fromDay||!toDay)throw validation('v1','请填写共用日期字段与起止日期。');const from=new Date(fromDay+'T00:00:00Z'),to=new Date(toDay+'T00:00:00Z');if(!(from<to))throw validation('v1','结束日期须晚于开始日期。');req.dateRange={column,from:from.toISOString(),to:to.toISOString()};req.split={enabled:$('splitEnabled').checked,concurrency:Number($('sliceConcurrency').value)};}return req;}
async function save(overrideVerify){const c=connection();const nd=$('dest').value.trim()||state.destination;const config=await api('config',{profileId:c.profileId,clickhouse:c,destination:nd,dataTimezone:$('dataTz')?$('dataTz').value.trim():'',verify:overrideVerify||state.verify});if(nd!==curDest){curDest=nd;state.destination=nd;invalidateHistory();}updatePresets(config);fields(config.profiles.find(p=>p.id===config.active));$('profiles').replaceChildren(...config.profiles.map(p=>new Option(p.name,p.id)));$('profiles').value=config.active;$('password').value='';state.destination=$('dest').value.trim()||config.destination||'';if(config.verify)applyVerifyConfig(config.verify);return config;}
$('range').onchange=()=>$('rangeFields').hidden=$('range').value!=='date';
function syncSplitFields(){const off=!$('splitEnabled').checked;$('sliceConcurrency').disabled=off;$('splitHint').textContent=off?'已关闭拆分：整个日期范围将用一条查询导出。':'拆分后按自然天（数据时区）逐日查询导出、可并发，中断续接以「表 × 天」为粒度复核；关闭后回到一次性范围查询。';}
$('splitEnabled').onchange=syncSplitFields;
$('next').onclick=async()=>{const step=state.backupStep;$('next').disabled=true;try{if(step===1){const list=await api('tables',connection());if(!list?.length)throw validation('v2','连接成功，但未读取到表；请检查源库名称和读取权限。');const old=new Set([...$('tableChoices').querySelectorAll(':checked')].map(n=>n.value));$('tableChoices').replaceChildren(...list.map(name=>{const label=node('label',null,'choice-card'),box=node('input');box.type='checkbox';box.value=name;box.checked=old.has(name);label.append(box,name);return label;}));}if(step>=2){const req=request();if(step===3){if(!/^(?:[A-Za-z]:[\\/]|\\\\[^\\]+\\[^\\]+)/.test(req.destination))throw validation('v3','请输入 Windows 绝对目录或 UNC 共享路径');$('review').replaceChildren(table(['参数','当前选择'],[['源连接',connection().url],['数据库',req.database],['库表',req.tables.join('、')],['范围',req.dateRange?rangeLabel(req.dateRange)+(req.split?.enabled?` · 按天拆分（并发 ${req.split.concurrency}）`:' · 一次性查询'):'全量'],['目标存储',req.destination],['导出格式与压缩',exportLabel(state.export)+' · '+exportExtension(state.export)]]));}}steps('backup',step+1);}finally{$('next').disabled=false;}};
$('back').onclick=()=>steps('backup',state.backupStep-1);
function modal(title,message,run,rule=false,labels={},onCancel=null){state.stopLock=null;$('confirm').disabled=false;$('dialogTitle').textContent=title;$('dialogMessage').textContent=message;$('ruleFields').hidden=!rule;$('confirm').textContent=labels.confirm||'确认';$('cancel').textContent=labels.cancel||'取消';$('dialog').showModal();$('confirm').onclick=async()=>{if(rule&&(!$('ruleName').value.trim()||!$('clock').value)){$('dialogMessage').textContent='请填写规则名称及每日执行时间。';return;}$('dialog').close();await run();};$('cancel').onclick=()=>{state.stopLock=null;$('dialog').close();if(onCancel)onCancel();};}
function stopConsequences(task){
 const match=/^(\d+)\/(\d+)/.exec(task.progress||'');const done=match?Number(match[1]):0;const vp=task.verify;
 const waiting=taskRetrying(task)?`该任务正在等待导出自动重试：${(task.retries||[]).filter(r=>r&&r.next).map(r=>retryLine(r,Date.now())).join('；')}。停止会立即取消等待和后续重试，不再为该单元发出查询，已完成单元保留。`:'';
 if(vp)return `当前处于${vp.mode==='full'?'完整核验':'快速核验'}阶段（已完成 ${vp.verifiedFiles||0}/${vp.totalFiles||0} 个文件）。停止后将不再派发新的核验文件，正在读取的长文件按块响应取消；所有已完成文件与清单记录完整保留，不会误报损坏，任务可随时再次续接。${waiting}`;
 if(task.kind==='backup')return `${waiting}正在导出或拼装的当前单元数据将被丢弃（下次续接沿用原核验规则，重试不会在半截文件上追加）；进度计数 ${done} 为完成单元数——未拆分时是整表、拆分时是日期，已完成的单元会保留，之后可在历史页续接。其他任务与定时计划不受影响。`;
 return `正在写入的当前表将从其临时表断点续接；目标库可能留下 _boltdump_ 临时表，不会自动删除，需要时可手动清理。其他任务与定时计划不受影响。`;
}
function openStopDialog(task){
 if(!task)return;const kind=taskKind(task.kind);
 modal(`停止${kind}任务 #${task.id||'当前任务'}？`,`本次仅停止任务 #${task.id||''}（${task.source}${task.scope?' · '+task.scope:''}）：${stopConsequences(task)}`,async()=>{
  const lock=state.stopLock;state.stopLock=null;
  const live=lock&&activeTaskById(lock.id,lock.version);
  if(!live){error(`原任务 #${lock?.id||''} 已结束，不会停止其他任务。`,'warning');return;}
  await api('tasks/cancel',{id:live.id,version:live.version});
  await refresh(true);
 },false,{confirm:`仅停止 #${task.id||'当前任务'}`,cancel:'继续执行'});
 state.stopLock={id:task.id,version:task.version,kind:task.kind};
 $('confirm').disabled=!task.id;
}
$('stopTask').onclick=()=>openStopDialog(state.task);
$('cancel').onclick=()=>{state.stopLock=null;$('dialog').close();};
if($('dialog').addEventListener)$('dialog').addEventListener('cancel',()=>{state.stopLock=null;});
function theme(dark){document.documentElement.dataset.theme=dark?'dark':'light';$('theme').textContent=dark?'切换浅色':'切换深色';}
// WebView origin uses a new loopback port per launch; persist non-secret preferences via config only if needed.
$('theme').onclick=()=>theme(document.documentElement.dataset.theme!=='dark');
function fmtDay(v){const d=new Date(v);return isNaN(d)?String(v):d.toISOString().slice(0,10);}
function rangeLabel(dr){return `${dr.column}：[${fmtDay(dr.from)}, ${fmtDay(dr.to)})`;}
function status(t){return labels[t.status]||t.status;}
function pathOf(m){return state.destination.replace(/[\\/]$/,'')+'\\backups\\'+m.id;}
function ready(m){return m.status==='completed'&&m.tables?.length&&m.tables.every(t=>t.status==='completed'&&t.createSql&&t.dataFile);}
function backupStatus(m){if(ready(m))return '已完成 · 可恢复';if((m.gaps||[]).length)return `已结束 · 有缺口（${m.gaps.length} 处）：${m.gaps.map(gapLine).join('；')} · 可手动续接`;return `不可恢复 · ${m.error||status(m)}`;}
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
let pendingJobs=0;
async function runJob(label,work,after){pendingJobs++;state.pending=label;state.verifyError=null;renderVerifyPanel();show('overview');$('activeTask').textContent=label;try{const result=await work();await refresh(true);after(result);}catch(e){if(e?.verifyError){state.verifyError=e.verifyError;renderVerifyPanel();}if(!/手动停止/.test(e?.message||''))throw e;}finally{pendingJobs=Math.max(0,pendingJobs-1);if(!pendingJobs)state.pending='';await refresh(true);}}
function startBackup(){const launch=()=>runJob('正在启动备份…',async()=>{const req=request();await save();return api('backups',{...req,...(exportIsRisky(state.export)?{nativeConfirmed:true}:{})});},()=>show('history'));if(exportIsRisky(state.export)){modal('确认使用未压缩 Native？','未压缩 Native 可能明显增加磁盘占用。请确认目标磁盘有足够空间，确认后才会启动手动备份。',launch,false,{confirm:'确认启动',cancel:'取消'});}else void launch();}
$('startBackup').onclick=startBackup;
function restore(policy){const target=$('target').value.trim();if(!target)throw validation('v5','请输入已存在的 Atomic 目标库');const dates=selectedDates();return runJob('正在预检并恢复…',()=>api('restores',{backupPath:pathOf(state.selected),targetDatabase:target,policy,...(dates?{dates}:{})}),report);}
$('choose').onclick=()=>steps('restore',1);$('startRestore').onclick=()=>restore('stop');$('retarget').onclick=()=>steps('restore',state.selected?2:1);$('skip').onclick=()=>modal('确认跳过同名表？',`以下表保持原样，不覆盖、不追加：${state.report.tables.filter(r=>state.report.conflicts.includes(r.name)).map(r=>r.name+'（目标 '+(r.targetRows??'未知')+' 行 / 备份 '+(r.backupRows??'未知')+' 行）').join('、')}。其余表继续恢复。`,()=>restore('skip'));
function resume(kind,item){return runJob('正在核验断点…',()=>api('resume',{kind,id:item.id,path:kind==='restore'?(item.backupPath||pathOf(item)):undefined}),kind==='restore'?report:()=>show('history'));}
function manifestTableStatus(t){return `${t.name}：${status(t)}${t.rows!=null?` · ${t.rows} 行`:''}${t.error?` · ${t.error}`:''}`;}
function renderManifestPreview(p){
 const box=$('manifestPreview'),button=$('resumeManifest');
 if(!box||!button)return;
 if(!p){box.hidden=true;box.replaceChildren();button.disabled=true;return;}
 const details=[
  ['备份 ID',p.id],['备份目录',p.backupDir],['备份根目录',p.root],['源库',p.database],
  ['清单源连接',p.source],['当前源连接',p.currentSource],['清单状态',status(p)],
  ['连接匹配',p.origin?`${p.originMatch?'原连接匹配':'原连接不匹配'} · ${p.sourceMatch?'源连接匹配':'源连接不匹配'}`:'缺少原连接身份'],
  ['备份模式',p.dateRange?'日期范围':'全量'],
  ['日期范围',p.dateRange?rangeLabel(p.dateRange):'—'],
  ['导出格式',exportLabel(normalizeExportConfig(p))],
  ['本地中转',p.staged?'已启用':'未启用']
 ];
 const grid=node('div',null,'manifest-preview-grid');
 for(const [label,value] of details){const item=node('div');item.append(node('span',label+'：','field-hint'),node('strong',String(value??'—')));grid.append(item);}
 const tableLine=node('div','表完成状态','manifest-tables');
 for(const table of p.tables||[]){
  tableLine.append(node('div',manifestTableStatus(table)));
  if(!table.dates?.length)continue;
  const dates=table.dates.map(day=>`${day.date}：${status(day)}${day.status==='completed'?` · ${day.rows} 行`:''}${day.error?` · ${day.error}`:''}`);
  tableLine.append(node('div',dates.join('；'),'field-hint'));
 }
 const gaps=(p.gaps||[]).length?`缺口：${p.gaps.map(gapLine).join('；')}`:'缺口：无';
 const message=node('div',p.message,'callout '+(p.completed?'info':(p.resumable?'success':'warn')));
 box.hidden=false;box.replaceChildren(grid,tableLine,node('div',gaps,'field-hint'),message);
 button.disabled=!p.resumable;
}
let manifestRevision=0;
function invalidateManifest(){
 manifestRevision++;
 state.manifestPreview=null;
 renderManifestPreview(null);
 $('loadManifest').disabled=false;
 $('loadManifest').textContent='加载清单';
}
async function loadManifest(raw){
 invalidateManifest();
 const revision=manifestRevision,path=String(raw||'').trim();
 if(!path){error('请输入 manifest.json 的绝对路径。','warning');return;}
 const button=$('loadManifest');
 button.disabled=true;button.textContent='正在加载…';error('');
 try{
  const preview=await api('manifest/preview',{path});
  if(revision!==manifestRevision)return;
  $('manifestPath').value=preview.path;
  state.manifestPreview=preview;
  renderManifestPreview(preview);
 }catch(e){
  if(revision===manifestRevision)error(e?.message||String(e),'warning');
 }finally{
  if(revision===manifestRevision){button.disabled=false;button.textContent='加载清单';}
 }
}
function syncManifestDropZone(){
 if(!window.boltManifestDropZone)return;
 const zone=$('manifestDropZone'),w=window.innerWidth,h=window.innerHeight;
 const rect=state.view==='history'&&!$('history').hidden&&zone?.getBoundingClientRect();
 if(!rect||!w||!h){void window.boltManifestDropZone({});return;}
 void window.boltManifestDropZone({left:Math.max(0,rect.left/w),top:Math.max(0,rect.top/h),right:Math.min(1,rect.right/w),bottom:Math.min(1,rect.bottom/h)});
}
function bindManifestLoader(){
 const zone=$('manifestDropZone'),input=$('manifestPath'),load=$('loadManifest'),resumeButton=$('resumeManifest');
 if(!zone||!input||!load||!resumeButton)return;
 for(const event of ['dragenter','dragover'])zone.addEventListener(event,e=>{e.preventDefault();zone.classList.add('is-dragover');});
 for(const event of ['dragleave','drop'])zone.addEventListener(event,e=>{e.preventDefault();zone.classList.remove('is-dragover');});
 function acceptDrop(path){
  if(state.view!=='history'||$('history').hidden)return;
  if(!path){invalidateManifest();error('当前环境无法读取拖放文件路径，请粘贴 manifest.json 绝对路径。','warning');return;}
  input.value=path;
  return loadManifest(path);
 }
 zone.addEventListener('drop',e=>{
  const file=e.dataTransfer?.files?.[0];
  void acceptDrop(file?.path||file?.fullPath);
 });
 zone.onclick=()=>input.focus();
 zone.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();input.focus();}});
 load.onclick=()=>void loadManifest(input.value);
 input.oninput=invalidateManifest;
 input.addEventListener('keydown',e=>{if(e.key==='Enter')void loadManifest(input.value);});
 resumeButton.onclick=()=>{
  const p=state.manifestPreview;
  if(!p?.resumable||resumeButton.disabled||p.path!==input.value)return;
  invalidateManifest();
  return runJob('正在核验断点…',()=>api('resume',{kind:'backup',id:p.id,path:p.path}),()=>show('history'));
 };
 window.__boltdumpManifestDrop=(path,x,y)=>{
  if(state.view!=='history'||!Number.isFinite(x)||!Number.isFinite(y))return;
  // Recheck the visible target after dispatch, including scroll and dialogs.
  const target=document.elementFromPoint(x*window.innerWidth,y*window.innerHeight);
  if(target!==zone&&!zone.contains(target))return;
  return acceptDrop(path);
 };
 if(window.boltManifestDropZone){
  new ResizeObserver(syncManifestDropZone).observe(zone);
  window.addEventListener('resize',syncManifestDropZone);
  window.addEventListener('scroll',syncManifestDropZone,true);
 }
}
bindManifestLoader();
function backupRows(filter=''){return state.backups.filter(m=>`${m.id} ${m.database}`.toLowerCase().includes(filter.toLowerCase())).map(m=>[`${m.database} · ${m.id}`,new Date(m.createdAt).toLocaleString(),m.dateRange?'日期范围':'全量',`${m.tables?.length||0} 表 · ${(m.tables||[]).reduce((n,t)=>n+t.rows,0)} 行`,backupStatus(m),ready(m)?action('选择此版本',()=>pick(m)):resumeBlocked(m.id)?disabledAction('该版本运行中'):action('续接备份',()=>resume('backup',m))]);}
const columns=['源库 / 版本','创建时间','模式','数据量','状态','操作'];
function history(){ $('historyRows').replaceChildren(table(columns,backupRows($('search').value)));$('versions').replaceChildren(table(columns,backupRows()));}
$('search').oninput=history;
function showRecords(){history();$('navBadgeHistory').textContent=state.backups.length;const unfinished=state.backups.filter(m=>!ready(m)),rest=state.restores.filter(t=>!['completed','preflight'].includes(t.status));$('kpi0').textContent=state.backups.length-unfinished.length;$('kpi1').textContent=unfinished.length+rest.length;$('resumeList').replaceChildren(...[...unfinished,...rest].map(t=>{const gaps=(t.gaps||[]).length?` · 缺口：${t.gaps.map(gapLine).join('；')}`:'';const line=node('div',`${t.id} · ${t.error||status(t)}${gaps} · ${(t.tables||[]).map(x=>x.name+'：'+status(x)).join('、')} `);if(!resumeBlocked(t.id))line.append(action('从已校验进度续接',()=>resume(t.backupPath?'restore':'backup',t)));return line;}));$('restoreTasks').replaceChildren(table(['目标库','状态','操作'],state.restores.map(t=>[t.targetDatabase,t.error||status(t),rest.includes(t)?action('续接恢复',()=>resume('restore',t)):action('查看报告',()=>{state.selected=state.backups.find(m=>pathOf(m)===t.backupPath);$('target').value=t.targetDatabase;if(state.selected)$('selectedVersion').textContent=state.selected.id;report(t);})])));}
function editRule(){const req=request();const open=()=>modal('新增每日定时规则',`使用 ${req.database} 的 ${req.tables.length} 张表，写入 ${req.destination}。`,async()=>{await save();const [hour,minute]=$('clock').value.split(':').map(Number);await api('schedules',[...state.schedules,{id:crypto.randomUUID(),name:$('ruleName').value.trim(),hour,minute,enabled:true,backup:req}]);await refresh(true);show('schedules');},true);if(exportIsRisky(state.export)){modal('确认使用未压缩 Native？','未压缩 Native 可能明显增加磁盘占用。请确认目标磁盘有足够空间，确认后才会创建定时规则。',open,false,{confirm:'继续创建规则',cancel:'取消'});}else open();}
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
function fmtBytes(b){if(!b||b<=0)return '0 B';const u=['B','KB','MB','GB','TB'];let i=0,v=b;while(v>=1024&&i<u.length-1){v/=1024;i++;}return (i===0?String(Math.round(v)):v.toFixed(1))+' '+u[i];}
function renderVerifyPanel(){
  const panel=$('verifyPanel');if(!panel)return;
  const vp=state.verifyProgress,ve=state.verifyError;
  if(vp){
    panel.hidden=false;panel.className='verify-panel';
    const isFull=vp.mode==='full';
    const head=node('div',null,'verify-card-head');
    const title=node('strong',vp.active?'断点续接核验中':'断点续接核验已完成');
    const pill=node('span',`${isFull?'完整核验 (SHA-256)':'快速核验'} · 并发 ${vp.concurrency}`,'pill '+(isFull?'pill-warning':'pill-info'));
    head.append(title,pill);
    const grid=node('div',null,'verify-metrics-grid');
    const box=(lbl,val,sub)=>{const b=node('div',null,'verify-metric-box');b.append(node('div',lbl,'verify-metric-label'),node('div',val,'verify-metric-val mono tabular'),node('div',sub,'verify-metric-sub'));return b;};
    const progVal=isFull?`${fmtBytes(vp.readBytes)} / ${fmtBytes(vp.totalBytes)}`:`${vp.verifiedFiles} / ${vp.totalFiles} 个文件`;
    const progSub=isFull?`${vp.verifiedFiles} / ${vp.totalFiles} 个文件${vp.skippedBytes?` · 已跳过未读 ${fmtBytes(vp.skippedBytes)} 不计入`:''}`:'逐文件校验存在性及清单字节数';
    const warming=!vp.sampleReady;
    const speedVal=warming?'估算中':(isFull?`${fmtBytes(vp.readSpeedBytesPerSec||0)}/s`:`${(vp.fileRate||0).toFixed(1)} 文件/秒`);
    const speedSub=warming?'采样窗口预热中，请稍候…':(isFull?'流式 SHA-256 吞吐':'元数据 Stat 核验吞吐');
    const etaVal=(warming||!vp.etaText)?'估算中':vp.etaText;
    const etaSub=warming?'待样本稳定后显示':'按当前稳定速率估算';
    grid.append(
      box('核验模式',isFull?'完整核验（流式 SHA-256）':'快速核验（存在与字节数）',`并发上限：${vp.concurrency}（来自桌面设置 · 独立于导出分片并发）`),
      box('核验进度',progVal,progSub),
      box('当前速度',speedVal,speedSub),
      box('预计剩余时间 (ETA)',etaVal,etaSub)
    );
    const slotsWrap=node('div',null,'verify-slots');
    for(const sl of (vp.slots||[])){
      const item=node('div',null,'verify-slot-item');
      const row=node('div',null,'verify-slot-head');
      row.append(node('span',`[槽位 ${sl.slot}] ${sl.label}`,'mono'),node('span',isFull?`${sl.percent||0}%`:'大小校验中','mono tabular'));
      item.append(row);
      if(isFull){const bar=node('div',null,'verify-bar'),fill=node('div',null,'verify-bar-fill');fill.style.width=`${sl.percent||0}%`;bar.append(fill);item.append(bar);}
      slotsWrap.append(item);
    }
    const queueInfo=node('div',`已通过：${(vp.verifiedTables||[]).join(', ')||'暂无'} · 待续接队列：${(vp.pendingTables||[]).join(', ')||'无'}`,'field-hint mono');
    panel.replaceChildren(head,grid,slotsWrap,queueInfo);
    return;
  }
  if(ve&&!state.busy){
    panel.hidden=false;panel.className='verify-panel is-error';
    const isFull=ve.mode==='full';
    const head=node('div',null,'verify-card-head');
    const left=node('div',null,'verify-actions');
    left.append(node('strong',`核验失败，已中止续接${ve.code?' ('+ve.code+')':''}`),node('span',`${isFull?'完整核验 (SHA-256)':'快速核验'} · 并发 ${ve.concurrency||2} · 已中止`,'pill pill-danger'));
    const right=node('div',null,'verify-actions');
    const targetBackup=ve.backupId?state.backups.find(b=>b.id===ve.backupId):null;
    if(targetBackup)right.append(action('重新校验并续接',()=>resume('backup',targetBackup)));
    right.append(action('调整核验设置',()=>show('settings')),action('新建备份',()=>show('backup')));
    head.append(left,right);
    const tbl=node('table',null,'verify-error-kv');tbl.setAttribute('aria-label','核验失败定位明细');
    const body=tbl.createTBody();
    const addKV=(k,vNode)=>{const r=body.insertRow();r.append(node('th',k));const td=r.insertCell();td.append(vNode instanceof Node?vNode:document.createTextNode(vNode||'—'));};
    addKV('异常表与文件',node('span',`${ve.table||'—'}${ve.date?' · 日期 '+ve.date:''}${ve.file?' · '+ve.file:''}`,'mono'));
    addKV('失败原因',node('strong',ve.reason||'核验失败'));
    addKV('保护策略',`严格中止 · ${ve.detail||'已完成表与清单记录已保留，未触发自动重导、覆盖或删除。'}`);
    const ol=node('ol');ol.style.margin='0';ol.style.paddingLeft='18px';
    for(const a of (ve.actions||[]))ol.append(node('li',a));
    addKV('处理建议',ol);
    const breakdown=node('div',`已通过：${(ve.verifiedTables||[]).join(', ')||'暂无'} · 中止点：${ve.currentTable||ve.table||'—'} · 未开始：${(ve.pendingTables||[]).join(', ')||'暂无'}`,'callout danger mono');
    panel.replaceChildren(head,tbl,breakdown);
    return;
  }
  panel.hidden=true;panel.replaceChildren();
}
function refreshUpdateView(u){
  if(!$('updateVersion'))return;
  state.update=u||null;
  const el=id=>$(id);
  if(!u){
    el('updateVersion').textContent='—';el('versionPill').textContent='当前版本 —';
    el('updateLatest').textContent='—';el('updateStatus').textContent='启动后每天最多静默检查一次；也可手动检查。下载和重启安装都需要你明确确认。';
    el('updateNotes').hidden=true;el('updateProgressWrap').hidden=true;el('updateError').hidden=true;
    el('downloadUpdate').hidden=true;el('installUpdate').hidden=true;el('updateReleaseLink').hidden=true;el('updateInstallHint').hidden=true;
    el('checkUpdate').disabled=false;el('checkUpdate').textContent='检查更新';
    return;
  }
  const dev=!!u.dev;
  const current=u.currentVersion||'dev';
  el('updateVersion').textContent=dev?`${current}（开发版）`:current;
  el('versionPill').textContent=dev?`当前版本 ${current}`:`当前版本 ${current}`;
  el('versionPill').className='pill '+(u.hasUpdate?'pill-warning':'pill-info');
  el('updateLatest').textContent=u.latestVersion||'—';
  const checked=u.lastChecked?new Date(u.lastChecked).toLocaleString():'';
  el('updateLastChecked').textContent=checked?`上次检查：${checked}`:'尚未检查更新';
  const phase=u.phase||'idle';
  const busy=phase==='downloading'||phase==='verifying'||phase==='installing';
  const ready=phase==='ready'&&!!u.prepared;
  let statusText=u.message||'';
  if(u.error)statusText=u.error;
  if(!statusText){
    if(phase==='checking')statusText='正在检查更新…';
    else if(phase==='up-to-date')statusText='当前已是最新版本';
    else if(u.hasUpdate)statusText='发现新版本 '+u.latestVersion;
    else statusText='启动后每天最多静默检查一次；也可手动检查。下载和重启安装都需要你明确确认。';
  }
  el('updateStatus').textContent=statusText;
  el('updateError').hidden=!u.error;
  el('updateError').textContent=u.error||'';
  const notes=el('updateNotes');
  if(u.latestVersion&&u.latestNotes){notes.hidden=false;notes.textContent=u.latestNotes;}else{notes.hidden=true;notes.textContent='';}
  const prog=u.progress;
  const showProg=busy&&(phase==='downloading'||phase==='verifying')&&!!prog;
  el('updateProgressWrap').hidden=!showProg;
  if(showProg){
    const pct=Number(prog?.percent)||0;
    el('updateProgress').max=100;el('updateProgress').value=pct;
    const total=Number(prog?.total)||0,downloaded=Number(prog?.downloaded)||0;
    el('updateProgressText').textContent=total>0?`${phase==='verifying'?'正在校验 SHA-256':'正在下载'}：${fmtBytes(downloaded)} / ${fmtBytes(total)}（${pct}%）`:`${phase==='verifying'?'正在校验 SHA-256':'正在下载'}：${fmtBytes(downloaded)}`;
  }
  const check=el('checkUpdate');check.hidden=false;check.disabled=busy||phase==='checking'||phase==='installing';check.textContent=phase==='checking'?'检查中…':'检查更新';
  const dl=el('downloadUpdate');dl.hidden=!u.hasUpdate||ready;dl.disabled=busy||phase==='checking';dl.textContent=phase==='downloading'?'正在下载…':phase==='verifying'?'正在校验…':(phase==='error'&&u.hasUpdate?'重新下载更新':'下载更新');
  const inst=el('installUpdate');inst.hidden=!ready&&phase!=='installing';inst.disabled=phase==='installing';inst.textContent=phase==='installing'?'正在重启并安装…':'确认重启并安装';
  const link=el('updateReleaseLink');if(u.latestUrl){link.hidden=false;link.href=u.latestUrl;}else{link.hidden=true;link.removeAttribute('href');}
  el('updateInstallHint').hidden=!(u.hasUpdate||ready||phase==='installing');
}
async function refreshUpdateStatus(){try{const st=await api('update/status');refreshUpdateView(st);}catch{}}
function checkForUpdates(){return (async()=>{try{const st=await api('update/check',{});refreshUpdateView(st);return st;}catch(e){error(e.message);await refreshUpdateStatus();throw e;}})().catch(()=>{});}
function startUpdateDownload(){return (async()=>{try{const st=await api('update/download',{});refreshUpdateView(st);return st;}catch(e){error(e.message);await refreshUpdateStatus();throw e;}})().catch(()=>{});}
function installUpdateNow(){return (async()=>{try{const st=await api('update/install',{});refreshUpdateView(st);return st;}catch(e){error(e.message);await refreshUpdateStatus();throw e;}})().catch(()=>{});}
function confirmInstallUpdate(){
  const u=state.update||{};
  modal(`安装更新 ${u.latestVersion||''} 并重启 BoltDump？`,`将替换当前程序文件并重启到新版本。正在运行的备份或恢复任务会阻止安装；当前配置、定时规则、历史备份和日志不受影响，更新期间不要手动移动 boltdump.exe。`,()=>installUpdateNow(),false,{confirm:'确认重启并安装',cancel:'暂不安装'});
}
if($('checkUpdate'))$('checkUpdate').onclick=()=>checkForUpdates();
if($('downloadUpdate'))$('downloadUpdate').onclick=()=>startUpdateDownload();
if($('installUpdate'))$('installUpdate').onclick=()=>confirmInstallUpdate();
function refresh(force=false){poll=poll.catch(()=>{}).then(async()=>{
  const s=await api('status');
  refreshUpdateView(s.update||null);
  lastBusy=state.busy;
  const prevActive=lastActive;
  state.busy=s.busy;state.schedules=s.schedules||[];state.task=s.task||null;
  state.tasks=Array.isArray(s.tasks)?s.tasks:(s.task?[Object.assign({progress:s.progress||'',scope:s.task.scope||'',verify:s.verifyProgress||null,retries:[],gaps:[]},s.task)]:[]);
  state.task=state.tasks[0]||null;
  if((s.exportFormat||s.compression)&&!state.exportDraftDirty){const next=normalizeExportConfig(s);if(next.format!==state.export.format||next.compression!==state.export.compression)applyExportConfig(s);}
  lastActive=state.tasks.map(t=>t.version||'').sort().join(',');
  state.verifyProgress=s.verifyProgress||null;
  state.verifyError=s.verifyError||null;
  if(s.verify)updateSavedVerifyPill(s.verify);
  if(s.staging){state.staging=s.staging;renderStagingStatus(s.staging);}
  renderVerifyPanel();
  $('activeTask').textContent=state.tasks.length>1?`${state.tasks.length} 个任务并行中 · 最近：${s.progress||''}`:(s.progress||state.pending||'暂无运行中的任务');
  const stop=$('stopTask');if(state.task){stop.hidden=false;stop.textContent='停止'+(state.task.kind==='backup'?'备份':'恢复');}else{stop.hidden=true;}
  if(state.stopLock&&$('dialog').open){
    const lock=state.stopLock,live=activeTaskById(lock.id,lock.version),confirm=$('confirm');
    if(!live){confirm.disabled=true;confirm.textContent='原任务已结束';$('dialogMessage').textContent=`原任务 #${lock.id} 已结束，不会停止其他任务，也不会影响其已完成结果。`;}
    else{confirm.disabled=false;confirm.textContent=`仅停止 #${live.id}`;$('dialogMessage').textContent=`本次仅停止任务 #${live.id}（${live.source}${live.scope?' · '+live.scope:''}）：${stopConsequences(live)}`;}
  }
  renderTasks();
  $('kpi3').textContent=s.busy?'执行中':'待命';
  $('statusText').textContent=s.busy?(state.tasks.length>1?`${state.tasks.length} 个任务并行中（停止只影响所选任务详情）`:'当前任务：'+s.progress):'ClickHouse 单机 · 托盘调度待命';
  const match=/^(\d+)\/(\d+)/.exec(s.progress);$('progress').hidden=!match;if(match){$('progress').max=Number(match[2])||1;$('progress').value=Number(match[1]);}
  renderRules();
  const dest=s.destination||'';
  if($('dataTzHint')){const r=s.resolvedDataTimezone||'';$('dataTzHint').textContent=r?`随每个 ClickHouse 请求作为 session_timezone 发送；空值跟随操作系统。当前生效：${r}`:'随每个 ClickHouse 请求作为 session_timezone 发送；空值跟随操作系统。⚠ 无法解析操作系统时区，请手动指定 IANA 时区名。';}
  if(dest!==curDest){curDest=dest;state.destination=dest;invalidateHistory();}
  const key=String(s.historyVersion||0)+'|'+dest;
  if(force||key!==histKey||histDirty||state.busy!==lastBusy||lastActive!==prevActive)requestHistory(key,force||lastActive!==prevActive);
  pollLogs(s.logs);
});return poll;}
const stagingState={saved:'',dirty:false};
function updateStagingPill(){const pill=$('stagingSavedPill');if(!pill)return;pill.textContent='已保存：'+(stagingState.saved||'—');}
function setStagingFeedback(kind,msg){const el=$('stagingSaveStatus');if(!el)return;if(!msg){el.hidden=true;el.replaceChildren();return;}el.hidden=false;el.className='callout '+kind;el.replaceChildren(node('div',msg));}
function renderStagingStatus(st){
  if(!st)return;
  if(($('stagingDir')?.value||'').trim()==='' && !stagingState.dirty) $('stagingDir').value=stagingState.saved||st.dir||'';
  const box=$('stagingStatusBox');if(box){
    if(st.error){box.className='callout danger';box.textContent='本地中转目录不可用：'+st.error;}
    else if(st.freeBytes!==undefined){box.className='callout '+(st.ok?'info':'warn');box.textContent=`当前生效：${st.dir} · 可用空间 ${fmtBytes(st.freeBytes)} · 最低要求 ${fmtBytes(st.minFreeBytes)}${st.ok?' · 空间充足':' · 可用空间不足，任务启动前会失败'}`;}
    else{box.className='callout info';box.textContent='当前生效：'+(st.dir||'—');}
  }
  const err=$('stagingError');if(err){err.hidden=true;err.textContent='';}
}
if($('stagingDir'))$('stagingDir').oninput=()=>{stagingState.dirty=true;setStagingFeedback('','');if($('stagingError')){$('stagingError').hidden=true;$('stagingError').textContent='';}};
if($('saveStaging'))$('saveStaging').onclick=async()=>{
  const val=($('stagingDir')?.value||'').trim();
  if(!val){if($('stagingError')){$('stagingError').hidden=false;$('stagingError').textContent='请填写本地中转目录（本机磁盘绝对路径）。';}error('请填写本地中转目录。','warning');return;}
  $('saveStaging').disabled=true;
  try{
    const config=await api('config',{stagingOnly:true,stagingDir:val});
    stagingState.saved=config.stagingDir||val;stagingState.dirty=false;
    if($('stagingDir'))$('stagingDir').value=stagingState.saved;
    updateStagingPill();setStagingFeedback('success','已保存本地中转目录：'+stagingState.saved+'（新任务生效，重启后保留）。');
    error('本地中转目录已保存。','success');
    await refresh(true);
  }catch(e){setStagingFeedback('danger','保存失败：'+e.message);if($('stagingError')){$('stagingError').hidden=false;$('stagingError').textContent=e.message;}error(e.message);}
  finally{$('saveStaging').disabled=false;}
};
async function init(){const c=await api('config');applyConfig(c);applyVerifyConfig(c.verify);if($('dataTz'))$('dataTz').value=c.dataTimezone||'';$('dest').value=state.destination=c.destination||'';if($('stagingDir')){stagingState.saved=c.stagingDir||'';$('stagingDir').value=stagingState.saved;updateStagingPill();}steps('backup',1);steps('restore',1);theme(false);show('overview');try{await refresh(true);}finally{async function tick(){try{await refresh();}catch(e){error(e.message);}finally{setTimeout(tick,2500);}}setTimeout(tick,2500);}}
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
function applyConfig(c){applyExportConfig(c);updatePresets(c);const options=c.profiles.map(p=>new Option(p.name,p.id));$('profiles').replaceChildren(...options);$('profiles').value=c.active;fields(c.profiles.find(p=>p.id===c.active));$('chUrl').value=c.clickhouse.url;$('db').value=c.clickhouse.database;$('user').value=c.clickhouse.username;setSecurity('ch',c.clickhouse);$('password').value='';$('tableChoices').replaceChildren();steps('backup',1);state.selected=null;state.report=null;steps('restore',1);}
async function profile(cmd){applyConfig(await api('profile',cmd));if(cmd.action!=='select')error('连接配置已更新。','success');}
$('profiles').onchange=()=>profile({action:'select',id:$('profiles').value}).catch(async e=>{applyConfig(await api('config'));error(e.message);});$('newProfile').onclick=()=>{fields(null);$('pName').focus();};$('deleteProfile').onclick=()=>modal('删除连接？',$('pName').value,()=>profile({action:'delete',id:editing}));$('saveProfile').onclick=()=>{if(paramErrorCount()){error('参数名不能为空且不可重复，请修正后再保存。');return;}profile({action:'save',id:editing,name:$('pName').value.trim(),remember:$('pRemember').checked,connection:{...security("p"),url:$('pUrl').value.trim(),database:$('pDb').value.trim(),username:$('pUser').value.trim(),password:$('pPassword').value,params:paramsOut()}});};
// 数据时区与应用级保存：复用 save() 的 /api/config 通道；失败时 api() 抛出，error() 交给下方 catch。
if($('saveTz'))$('saveTz').onclick=async()=>{try{await save();error('数据时区已保存。','success');}catch(e){error(e.message);}};
function parseVerifyConcurrency(raw){const s=String(raw??'').trim();if(!s)return {ok:false,msg:'请输入核验并发数'};if(!/^\d+$/.test(s))return {ok:false,msg:'请输入 1～8 之间的整数'};const n=Number(s);if(!Number.isInteger(n)||n<1||n>8)return {ok:false,msg:'核验并发数须在 1～8 之间'};return {ok:true,value:n};}
function updateSavedVerifyPill(v){const full=!!(v?.fullVerify);const conc=Number(v?.concurrency)||2;state.verify={fullVerify:full,concurrency:conc};const pill=$('verifySavedPill');if(pill){pill.textContent=`已保存：${full?'完整核验 (SHA-256)':'快速核验'} · 并发 ${conc}`;pill.className='pill '+(full?'pill-warning':'pill-info');}}
function renderVerifyDraft(){
  const full=$('verifyFull')?.checked;
  const hint=$('verifyModeHint');
  if(hint){
    hint.className='callout '+(full?'info':'warn');
    hint.replaceChildren();
    const box=node('div');
    if(full){
      box.append(node('strong','完整核验模式提示：'),document.createTextNode('续接时将逐个重读已完成文件并流式计算 SHA-256 比对清单摘要，可检出等长内容篡改，但大文件与网络共享（NAS）耗时较长。'));
    }else{
      box.append(node('strong','快速核验边界说明（默认）：'),document.createTextNode('仅校验已完成文件是否存在及字节数是否与清单一致，不读取正常文件内容。'),node('strong','注意：快速核验无法识别字节数相同的内容损坏'),document.createTextNode('（如等长篡改或静默位翻转）；需要内容级校验时请勾选上方「完整核验」。'));
    }
    hint.append(box);
  }
  const res=parseVerifyConcurrency($('verifyConc')?.value);
  const errEl=$('verifyConcError'),concHint=$('verifyConcHint'),input=$('verifyConc');
  if(input)input.setAttribute('aria-invalid',res.ok?'false':'true');
  if(errEl){errEl.hidden=res.ok;errEl.textContent=res.ok?'':`${res.msg} · 仅支持 1～8 的整数，当前无法保存。`;}
  if(concHint)concHint.hidden=!res.ok;
}
function applyVerifyConfig(v){
  updateSavedVerifyPill(v);
  if($('verifyFull'))$('verifyFull').checked=!!state.verify.fullVerify;
  if($('verifyConc'))$('verifyConc').value=String(state.verify.concurrency);
  renderVerifyDraft();
}
function setVerifySaveFeedback(kind,msg){const el=$('verifySaveStatus');if(!el)return;if(!msg){el.hidden=true;el.replaceChildren();return;}el.hidden=false;el.className='callout '+kind;el.replaceChildren(node('div',msg));}
if($('verifyFull'))$('verifyFull').onchange=()=>{setVerifySaveFeedback('','');renderVerifyDraft();};
if($('verifyConc'))$('verifyConc').oninput=()=>{setVerifySaveFeedback('','');renderVerifyDraft();};
document.querySelectorAll('[data-verify-conc]').forEach(btn=>{btn.onclick=()=>{if($('verifyConc'))$('verifyConc').value=btn.dataset.verifyConc;setVerifySaveFeedback('','');renderVerifyDraft();};});
async function saveVerifySettings(next){const config=await api('config',{verifyOnly:true,verify:next});if(config.verify)applyVerifyConfig(config.verify);return config;}
if($('saveVerify'))$('saveVerify').onclick=async()=>{
  const res=parseVerifyConcurrency($('verifyConc').value);
  if(!res.ok){renderVerifyDraft();setVerifySaveFeedback('danger',`保存失败：${res.msg} · 仅支持 1～8 的整数，未覆盖已保存配置。`);error(`${res.msg}，仅支持 1～8 的整数。`,'warning');return;}
  try{
    const next={fullVerify:$('verifyFull').checked,concurrency:res.value};
    await saveVerifySettings(next);
    const label=`已保存：${next.fullVerify?'完整核验（SHA-256）':'快速核验（存在与字节数）'} · 并发 ${next.concurrency}（概览页与历史备份页已同步生效，重启后保留）。`;
    setVerifySaveFeedback('success',label);
    error('断点续接核验设置已保存。','success');
  }catch(e){setVerifySaveFeedback('danger',`保存失败：${e.message}`);error(e.message);}
};
if($('resetVerify'))$('resetVerify').onclick=async()=>{
  if($('verifyFull'))$('verifyFull').checked=false;
  if($('verifyConc'))$('verifyConc').value='2';
  renderVerifyDraft();
  try{
    await saveVerifySettings({fullVerify:false,concurrency:2});
    setVerifySaveFeedback('success','已恢复默认：快速核验（存在与字节数） · 并发 2。');
    error('已恢复默认核验设置。','success');
  }catch(e){setVerifySaveFeedback('danger',`恢复默认失败：${e.message}`);error(e.message);}
};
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
