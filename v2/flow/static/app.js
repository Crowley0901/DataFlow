"use strict";
const $ = id => document.getElementById(id);
const metrics = [["input_rows","Input"],["clean_rows","Clean"],["rejected_rows","Quarantined"],["dropped_rows","Removed"],["warning_rows","Warnings"]];
let example = "", busy = false;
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
  busy=true;for(const id of ["run","validate","sample"])$(id).disabled=true;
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
  finally{busy=false;for(const id of ["run","validate","sample"])$(id).disabled=false;}
}
$("sample").addEventListener("click",()=>{$("definition").value=example;if(Array.from($("source").options).some(o=>o.value==="sales_dirty.csv"))$("source").value="sales_dirty.csv";message("editorStatus","Example contract loaded.");});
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
    const s=await api("/api/setup");example=s.sample;
    $("version").textContent=s.version;
    $("source").replaceChildren(...s.sources.map(name=>new Option(name,name)));
    if(!s.sources.length)$("source").append(new Option("No supported local files",""));
    $("definition").value=example;
    await refresh();
  }catch(e){message("editorStatus",e.message,true);}
})();
