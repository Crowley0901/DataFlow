"use strict";
const $ = id => document.getElementById(id);
const metrics = [["input_rows","Input"],["clean_rows","Clean"],["rejected_rows","Quarantined"],["dropped_rows","Removed"],["warning_rows","Warnings"]];
let presets = [], busy = false;
const make = (tag, text, cls) => {
  const el=document.createElement(tag);
  if(text!==undefined) el.textContent=String(text);
  if(cls) el.className=cls;
  return el;
};
function message(id,text,error=false){
  const el=$(id);el.textContent=text;el.classList.toggle("error",error);
}
async function api(path, body){
  const options=body===undefined?{}:{method:"POST",headers:{"Content-Type":"application/json","X-DataFlow-Local":"1"},body:JSON.stringify(body)};
  const response=await fetch(path,options);
  const data=await response.json();
  if(!response.ok){
    const detail=data.detail;
    throw new Error(Array.isArray(detail)?detail.map(x=>[x.field,x.message].filter(Boolean).join(": ")).join("\n"):String(detail||"Request failed."));
  }
  return data;
}
function table(id, records, columns, empty="No entries yet."){
  const tbody=$(id);tbody.replaceChildren();
  if(!records.length){const tr=make("tr");const td=make("td",empty);td.colSpan=columns.length;tr.append(td);tbody.append(tr);return;}
  for(const record of records){
    const tr=make("tr");
    for(const field of columns){
      const value=typeof field==="function"?field(record):record[field];
      const td=make("td");if(value instanceof Node)td.append(value);else td.textContent=value??"—";
      tr.append(td);
    }
    tbody.append(tr);
  }
}
function showResult(data){
  const r=data.report;
  $("runName").textContent=r.pipeline+" · Run "+data.run_id.slice(0,12);
  $("gate").className="gate "+(r.gate_passed?"pass":"fail");
  $("gate").textContent=r.gate_passed?"Gate passed":"Gate failed";
  $("metrics").replaceChildren(...metrics.map(([key,label])=>{
    const box=make("div",undefined,"metric");box.append(make("span",label),make("strong",Number(r[key]).toLocaleString("en-US")));return box;
  }));
  const dist=$("distribution"), n=r.input_rows;
  dist.replaceChildren();dist.setAttribute("aria-label",`Clean ${r.clean_rows}; rejected ${r.rejected_rows}; removed ${r.dropped_rows}`);
  if(n){const a=Math.round(100*r.clean_rows/n), b=Math.round(100*(r.clean_rows+r.rejected_rows)/n);
    for(let i=0;i<100;i++)dist.append(make("div",undefined,i<a?"clean":i<b?"rejected":"dropped"));
  }
  $("gateDetail").textContent=`Rejected: ${(Number(r.rejected_fraction)*100).toFixed(1)}% · Maximum: ${(Number(r.gate.max_rejected_fraction)*100).toFixed(1)}% · Minimum clean: ${r.gate.min_clean_rows}`;
  table("rules",r.rules,["id","severity","failed_rows"]);
  table("transforms",r.transforms,["step","operation",x=>`${x.changed} ${x.changed_unit}`],"No transformations.");
  $("integrity").textContent=data.integrity?`Artifact integrity verified: ${data.integrity.artifacts} files.`:"Run saved locally. Open it from history to verify stored checksums.";
}
async function loadRun(id){
  try{showResult(await api("/api/runs/"+encodeURIComponent(id)));message("editorStatus","Stored artifacts verified.");}
  catch(e){message("editorStatus",e.message,true);}
}
function selectRuns(records) {
  for(const id of ["before","after"]){
    const sel=$(id),prior=sel.value;
    sel.replaceChildren(...records.map(r=>new Option(r.pipeline+" · "+r.created_at+" · "+r.id.slice(0,8),r.id)));
    if(records.some(r=>r.id===prior))sel.value=prior;
    else if(id==="before"&&records.length>1)sel.selectedIndex=1;
  }
  $("compare").disabled=records.length<2;
}
async function refresh(){
  const data=await api("/api/history");
  table("history",data,["pipeline","created_at",r=>r.gate_passed?"Pass":"Fail",r=>`${r.clean_rows} / ${r.input_rows}`,r=>{
    const button=make("button","Verify & view","secondary");
    button.addEventListener("click",()=>loadRun(r.id));return button;
  }],"No runs yet. Your pipeline results will appear here.");
  selectRuns(data);
  await selectPublicationRuns(data);
  const schedules=await api("/api/schedules");
  table("schedules",schedules,["name","next_due",r=>!r.enabled?"Paused":r.active_status||"Enabled","retry_at",r=>{
    if(!r.managed)return "CLI / other workspace";
    const box=make("div");
    const toggle=make("button",r.enabled?"Pause":"Resume","secondary");
    toggle.addEventListener("click",()=>scheduleAction(async()=>{
      await api("/api/schedules/"+encodeURIComponent(r.name)+"/state",{enabled:!r.enabled});
      message("schedule-status",r.enabled?"Schedule paused.":"Schedule resumed.");await refresh();
    }));
    const history=make("button","History","secondary");
    history.addEventListener("click",()=>scheduleAction(()=>scheduleHistory(r.name)));
    box.append(toggle,history);return box;
  }],"No schedules configured.");
}
let publicationBusy=false, schemaRun=null, schemaRequest=0, historyRequest=0, nextPublication=null;
function publicationControls(){
  $("publish-key-field").hidden=$("publish-mode").value!=="merge";
  $("publish-submit").disabled=publicationBusy||!schemaRun||schemaRun!==$("publish-run").value;
  for(const id of ["publish-run","publish-target","publish-mode","publish-key-field"])$(id).disabled=publicationBusy;
}
async function loadPublicationSchema(){
  const seq=++schemaRequest, run=$("publish-run").value;
  schemaRun=null;$("publish-keys").replaceChildren();publicationControls();
  if(!run)return;
  try{
    const info=await api("/api/publication-schema/"+encodeURIComponent(run));
    if(seq!==schemaRequest)return;
    if(!info.gate_passed)throw new Error("This run is not eligible for publication.");
    for(const column of info.columns){
      const input=make("input");input.type="checkbox";input.value=column;
      const label=make("label");label.append(input,document.createTextNode(column));$("publish-keys").append(label);
    }
    schemaRun=run;
  }catch(e){if(seq===schemaRequest)message("publish-status",e.message,true);}
  finally{if(seq===schemaRequest)publicationControls();}
}
async function selectPublicationRuns(records){
  if(publicationBusy)return;
  const sel=$("publish-run"), prior=sel.value, eligible=records.filter(r=>r.gate_passed);
  sel.replaceChildren(...eligible.map(r=>new Option(r.pipeline+" · "+r.id.slice(0,8),r.id)));
  if(eligible.some(r=>r.id===prior))sel.value=prior;
  if(!schemaRun||schemaRun!==sel.value)await loadPublicationSchema();
}
async function publicationHistory(before=null){
  const seq=++historyRequest,target=$("publish-history-target").value;
  nextPublication=null;$("publish-older").disabled=true;
  if(!target){$("publish-summary").textContent="No target selected.";table("publish-history",[],["published_at","run_id","records","inserted","updated"]);return;}
  const params=new URLSearchParams({limit:"15"});if(before!==null)params.set("before",before);
  try{
    const result=await api("/api/publications/"+encodeURIComponent(target)+"?"+params);
    if(seq!==historyRequest)return;
    $("publish-summary").textContent=result.target+" · "+result.mode+" · "+result.current_rows+" current records"+(result.keys.length?" · Keys: "+result.keys.join(", "):"");
    table("publish-history",result.items,[r=>r.published_at||"Legacy",r=>r.run_id.slice(0,12),"records","inserted","updated"]);
    nextPublication=result.next_before;$("publish-older").disabled=nextPublication===null;
  }catch(e){if(seq===historyRequest){$("publish-summary").textContent="History unavailable.";table("publish-history",[],["published_at","run_id","records","inserted","updated"]);message("publish-status",e.message,true);}}
}
async function publicationTargets(preferred=null){
  const rows=await api("/api/publications"),sel=$("publish-history-target"),prior=preferred||sel.value;
  sel.replaceChildren(...rows.map(r=>new Option(r.target+" · "+r.mode,r.target)));
  if(rows.some(r=>r.target===prior))sel.value=prior;
  await publicationHistory();
  document.dispatchEvent(new Event("dataflow-publications-changed"));
}
$("publish-run").addEventListener("change",loadPublicationSchema);
$("publish-mode").addEventListener("change",publicationControls);
$("publish-history-target").addEventListener("change",()=>publicationHistory());
$("publish-older").addEventListener("click",()=>publicationHistory(nextPublication));
$("publish-refresh").addEventListener("click",()=>publicationTargets().catch(e=>message("publish-status",e.message,true)));
$("publish-form").addEventListener("submit",async event=>{
  event.preventDefault();if(publicationBusy||!schemaRun||schemaRun!==$("publish-run").value)return;
  const mode=$("publish-mode").value,target=$("publish-target").value;
  const keys=mode==="merge"?[...$("publish-keys").querySelectorAll("input:checked")].map(el=>el.value):[];
  if(mode==="merge"&&(keys.length<1||keys.length>8)){message("publish-status","Select 1–8 business keys.",true);return;}
  const request={run_id:schemaRun,target,mode,keys};
  publicationBusy=true;publicationControls();message("publish-status","Publishing verified run…");
  try{
    const result=await api("/api/publications",request);
    message("publish-status",result.replayed?"Already published — no changes.":`Published: ${result.inserted} inserted, ${result.updated} updated.`);
    await publicationTargets(target.toLowerCase());
  }catch(e){message("publish-status",e.message,true);}
  finally{publicationBusy=false;publicationControls();}
});
let scheduleBusy=false, selectedSchedule=null;
async function scheduleHistory(name){
  const rows=await api("/api/schedules/"+encodeURIComponent(name)+"/history");
  selectedSchedule=name;
  $("schedule-history-title").textContent="Attempt history · "+name;
  table("schedule-history",rows,["due","attempt","attempt_status","error"],"No attempts yet.");
}
async function scheduleAction(action){
  if(scheduleBusy)return;
  scheduleBusy=true;
  for(const id of ["schedule-create","schedule-run"])$(id).disabled=true;
  try{await action();}catch(e){message("schedule-status",e.message,true);}
  finally{scheduleBusy=false;for(const id of ["schedule-create","schedule-run"])$(id).disabled=false;}
}
$("schedule-due").value=new Date().toISOString().replace(/\.\d{3}Z$/,"Z");
$("schedule-form").addEventListener("submit",event=>{
  event.preventDefault();
  scheduleAction(async()=>{
    await api("/api/schedules",{name:$("schedule-name").value,definition:$("definition").value,source:$("source").value,
      first_due:$("schedule-due").value,interval_minutes:Number($("schedule-interval").value),
      retry_minutes:Number($("schedule-retry").value),max_attempts:Number($("schedule-attempts").value)});
    message("schedule-status","Schedule saved with the current contract.");await refresh();await scheduleHistory($("schedule-name").value);
  });
});
$("schedule-run").addEventListener("click",()=>scheduleAction(async()=>{
  const rows=await api("/api/schedules/run-due",{limit:5});
  message("schedule-status",rows.length?rows.map(r=>r.name+": "+r.status).join(" · "):"No eligible schedules are due.");
  await refresh();if(selectedSchedule)await scheduleHistory(selectedSchedule);
}));
async function perform(action){
  if(busy)return;
  busy=true;for(const id of ["run","validate","sample","preset"])$(id).disabled=true;
  message("editorStatus",action==="run"?"Running pipeline…":"Validating contract…");
  try{
    const definition=$("definition").value;
    if(action==="validate"){
      const r=await api("/api/validate",{definition});
      message("editorStatus",`Valid contract: ${r.name} · ${r.transforms} transforms · ${r.rules} rules`);
    }else{
      if(!$("source").value)throw new Error("Select a source file.");
      const r=await api("/api/run",{definition,source:$("source").value});
      showResult(r);message("editorStatus",r.report.gate_passed?"Pipeline completed. Quality gate passed.":"Pipeline completed. Review quarantined records before publication.",!r.report.gate_passed);
      await refresh();
    }
  }catch(e){message("editorStatus",e.message,true);}
  finally{busy=false;for(const id of ["run","validate","sample","preset"])$(id).disabled=false;}
}
function loadPreset(notify=true){
  const preset=presets[Number($("preset").value)];
  if(!preset)return;
  $("definition").value=preset.definition;
  const present=Array.from($("source").options).some(o=>o.value===preset.source);
  if(present)$("source").value=preset.source;
  if(notify)message("editorStatus",present?"Example contract and sample loaded.":"Example contract loaded. Select a compatible local source.");
}
$("sample").addEventListener("click",()=>loadPreset());
$("validate").addEventListener("click",()=>perform("validate"));
$("run").addEventListener("click",()=>perform("run"));
$("refresh").addEventListener("click",()=>refresh().catch(e=>message("editorStatus",e.message,true)));
$("compare").addEventListener("click",async()=>{
  try{
    const before=$("before").value,after=$("after").value;
    if(!before||!after||before===after)throw new Error("Select two different runs.");
    const c=await api("/api/compare?"+new URLSearchParams({before,after}));
    const lines=[`${c.pipeline} · ${c.configuration_changed?"Contract changed; interpret deltas with caution.":"Same contract."}`,`Gate: ${c.gate_before?"pass":"fail"} → ${c.gate_after?"pass":"fail"}`];
    lines.push(metrics.map(([key,label])=>`${label}: ${c.delta[key]>0?"+":""}${c.delta[key]}`).join("  ·  "));
    lines.push(...c.rule_changes.filter(r=>r.delta!==0).map(r=>`${r.id}: ${r.before??"—"} → ${r.after??"—"} failed`));
    message("comparison",lines.join("\n"));
  }catch(e){message("comparison",e.message,true);}
});
(async()=>{
  try{
    const s=await api("/api/setup");presets=s.presets;
    $("version").textContent=s.version;
    $("source").replaceChildren(...s.sources.map(name=>new Option(name,name)));
    if(!s.sources.length)$("source").append(new Option("No supported local files",""));
    $("preset").replaceChildren(...presets.map((p,i)=>new Option(p.label,String(i))));
    loadPreset(false);
    await refresh();
    await publicationTargets();
  }catch(e){message("editorStatus",e.message,true);}
})();
