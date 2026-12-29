"use strict";
// DOM-only rendering: input text and schema fields are never interpreted as HTML.
(() => {
 const get=id=>document.getElementById(id);
 const node=(tag,text,cls)=>{const n=document.createElement(tag);if(text!==undefined)n.textContent=text;if(cls)n.className=cls;return n};
 let draft=null,opening=false,applying=false,serial=0,revision=0;
 const transformLabels={trim:"Trim whitespace",case:"Change case",rename:"Rename columns",fill:"Fill empty values",deduplicate:"Remove duplicates"};
 const ruleLabels={required:"Required",type:"Data type",range:"Numeric range",allowed:"Allowed values",unique:"Unique"};
 function status(text,error=false){const n=get("builder-status");n.textContent=text;n.classList.toggle("error",error)}
 function button(text,handler,label=text){const b=node("button",text,"secondary");b.type="button";b.setAttribute("aria-label",label);b.addEventListener("click",()=>{handler();status("Draft changed. Validate again.");});return b}
 function field(parent,label,value,update,options=null,multiline=false){
  const wrap=node("div",undefined,"builder-field"), id="draft-field-"+(++serial);
  const l=node("label",label);l.htmlFor=id;const input=node(options?"select":multiline?"textarea":"input");
  input.id=id;
  if(options)for(const x of options)input.append(new Option(x,x));
  if(!options&&!multiline)input.type="text";
  if(multiline)input.rows=1;
  input.value=value??"";
  input.addEventListener(options?"change":"input",()=>{update(input.value);status("Draft changed. Validate again.");});
  wrap.append(l,input);parent.append(wrap);return input;
 }
 function listFields(parent,label,items,rerender,max){
  const group=node("div",undefined,"builder-list");group.append(node("strong",label));
  items.forEach((value,i)=>{
   const row=node("div",undefined,"builder-list-row");
   field(row,label+" "+(i+1),value,v=>items[i]=v,null,true);
   const remove=button("−",()=>{items.splice(i,1);rerender()}, "Remove "+label+" "+(i+1));row.append(remove);group.append(row);
  });
  const add=button("+ Add",()=>{items.push("");rerender()},"Add "+label);add.disabled=items.length>=max;group.append(add);parent.append(group);
 }
 function swap(items,i,j){if(j<0||j>=items.length)return;[items[i],items[j]]=[items[j],items[i]];render()}
 function rowCard(items,item,i,kind,title){
  const card=node("section",undefined,"builder-card");
  const head=node("div",undefined,"builder-card-head"),controls=node("div",undefined,"builder-row-actions");
  head.append(node("h4",title));
  const up=button("↑",()=>swap(items,i,i-1),"Move "+kind+" "+(i+1)+" up");
  const down=button("↓",()=>swap(items,i,i+1),"Move "+kind+" "+(i+1)+" down");
  up.disabled=i===0;down.disabled=i===items.length-1;
  controls.append(up,down,button("Remove",()=>{items.splice(i,1);render()},"Remove "+kind+" "+(i+1)));head.append(controls);
  card.append(head);return card;
 }
 function render(){
  if(!draft)return;
  const meta=get("builder-meta");meta.replaceChildren();
  field(meta,"Pipeline name",draft.name,v=>draft.name=v);
  field(meta,"Source kind",draft.source.kind,v=>{draft.source={kind:v, ...(draft.source.columns?{columns:draft.source.columns}:{})};render()},["csv","xlsx","sqlite"]);
  if(draft.source.kind==="xlsx")field(meta,"Excel sheet (optional)",draft.source.sheet,v=>draft.source.sheet=v,null,true);
  if(draft.source.kind==="sqlite")field(meta,"SQLite table",draft.source.table,v=>draft.source.table=v,null,true);
  field(meta,"Exact source schema",draft.source.columns?"enabled":"disabled",v=>{
   if(v==="enabled")draft.source.columns=[""];else delete draft.source.columns;
   render();
  },["disabled","enabled"]);
  if(draft.source.columns)listFields(meta,"Expected source column",draft.source.columns,render,100);
  const ts=get("builder-transforms");ts.replaceChildren();
  draft.transforms.forEach((t,i)=>{
   const card=rowCard(draft.transforms,t,i,"transform",(i+1)+". "+transformLabels[t.op]);
   if(["trim","case","deduplicate"].includes(t.op))listFields(card,"Column",t.columns,render,100);
   if(t.op==="case")field(card,"Case style",t.style,v=>t.style=v,["lower","upper"]);
   if(t.op==="fill"){field(card,"Column",t.column,v=>t.column=v,null,true);field(card,"Replacement value",t.value,v=>t.value=v,null,true);}
   if(t.op==="rename"){
    const group=node("div",undefined,"builder-list");
    t.entries.forEach((pair,j)=>{const row=node("div",undefined,"rename-row");field(row,"Original column "+(j+1),pair[0],v=>pair[0]=v,null,true);field(row,"New column "+(j+1),pair[1],v=>pair[1]=v,null,true);row.append(button("−",()=>{t.entries.splice(j,1);render()},"Remove mapping "+(j+1)));group.append(row)});
    const b=button("+ Add mapping",()=>{t.entries.push(["",""]);render()});b.disabled=t.entries.length>=100;group.append(b);card.append(group);
   }
   ts.append(card);
  });
  if(!draft.transforms.length)ts.append(node("p","No transformations. Source records will be validated without modification."));
  const rs=get("builder-rules");rs.replaceChildren();
  draft.rules.forEach((r,i)=>{
   const card=rowCard(draft.rules,r,i,"rule",(i+1)+". "+ruleLabels[r.kind]);
   const base=node("div",undefined,"builder-grid");
   field(base,"Rule ID",r.id,v=>r.id=v);field(base,"Severity",r.severity,v=>r.severity=v,["error","warning"]);card.append(base);
   if(["required","unique"].includes(r.kind))listFields(card,"Column",r.columns,render,100);
   else field(card,"Column",r.column,v=>r.column=v,null,true);
   if(r.kind==="type")field(card,"Data type",r.data_type,v=>r.data_type=v,["integer","decimal","date_iso","datetime_iso"]);
   if(r.kind==="range"){const bounds=node("div",undefined,"builder-grid");field(bounds,"Minimum (optional)",r.minimum,v=>r.minimum=v);field(bounds,"Maximum (optional)",r.maximum,v=>r.maximum=v);card.append(bounds);}
   if(r.kind==="allowed")listFields(card,"Allowed value",r.values,render,500);
   rs.append(card);
  });
  if(!draft.rules.length)rs.append(node("p","Add at least one validation rule."));
  const gate=get("builder-gate");gate.replaceChildren();gate.className="builder-grid";
  field(gate,"Maximum rejected fraction (0–1)",draft.gate.max_rejected_fraction,v=>draft.gate.max_rejected_fraction=v);
  field(gate,"Minimum clean rows",draft.gate.min_clean_rows,v=>draft.gate.min_clean_rows=v);
  get("add-transform").disabled=draft.transforms.length>=50;get("add-rule").disabled=draft.rules.length>=100;
 }
 function fromNormalized(text){
  const d=JSON.parse(text);
  d.transforms=d.transforms.map(t=>t.op==="rename"?{op:t.op,entries:Object.entries(t.mapping)}:t);
  d.gate.min_clean_rows=String(d.gate.min_clean_rows);
  return d;
 }
 function blank(){return {version:1,name:"new-pipeline",source:{kind:"csv"},transforms:[],rules:[],gate:{max_rejected_fraction:"0",min_clean_rows:"1"}}}
 function compile(){
  const d=structuredClone(draft);
  if(d.source.kind==="xlsx"&&!d.source.sheet)delete d.source.sheet;
  for(const t of d.transforms)if(t.op==="rename"){
    if(new Set(t.entries.map(x=>x[0].trim())).size!==t.entries.length)throw Error("Rename mappings must have distinct original column names.");
    t.mapping=Object.fromEntries(t.entries);delete t.entries;
  }
  for(const r of d.rules)if(r.kind==="range"){
    if(r.minimum===undefined||r.minimum==="")delete r.minimum;
    if(r.maximum===undefined||r.maximum==="")delete r.maximum;
  }
  if(!/^\d+$/.test(d.gate.min_clean_rows)||Number(d.gate.min_clean_rows)>50000)throw Error("Minimum clean rows must be an integer from 0 to 50,000.");
  d.gate.min_clean_rows=Number(d.gate.min_clean_rows);
  return JSON.stringify(d);
 }
 async function open(){
  if(opening)return;opening=true;get("open-builder").disabled=true;
  try{
   const raw=get("definition").value;
   const result=await api("/api/normalize",{definition:raw});
   if(get("definition").value!==raw)throw Error("Definition changed; open the editor again.");
   draft=fromNormalized(result.definition);revision++;render();status("");get("builder").showModal();
  }catch(e){message("editorStatus","Visual editor requires a valid current contract. "+e.message,true)}
  finally{opening=false;get("open-builder").disabled=false}
 }
 get("open-builder").addEventListener("click",open);
 get("builder-close").addEventListener("click",()=>get("builder").close());
 get("builder").addEventListener("close",()=>{revision++;draft=null;get("builder-meta").replaceChildren();get("builder-transforms").replaceChildren();get("builder-rules").replaceChildren();get("builder-gate").replaceChildren();status("")});
 get("builder-new").addEventListener("click",()=>{draft=blank();render();status("Blank draft. The current workbench contract has not changed.")});
 get("add-transform").addEventListener("click",()=>{
  if(draft.transforms.length>=50)return;
  const op=get("transform-type").value,t={op};
  if(["trim","case","deduplicate"].includes(op))t.columns=[""];
  if(op==="case")t.style="lower";
  if(op==="fill"){t.column="";t.value=""}
  if(op==="rename")t.entries=[["",""]];
  draft.transforms.push(t);render();status("Draft changed. Validate again.");
 });
 get("add-rule").addEventListener("click",()=>{
  if(draft.rules.length>=100)return;
  const kind=get("rule-type").value;let n=1;while(draft.rules.some(r=>r.id==="rule-"+n))n++;
  const r={kind,id:"rule-"+n,severity:"error"};
  if(["required","unique"].includes(kind))r.columns=[""];else r.column="";
  if(kind==="type")r.data_type="integer";
  if(kind==="range"){r.minimum="";r.maximum=""}
  if(kind==="allowed")r.values=[""];
  draft.rules.push(r);render();status("Draft changed. Validate again.");
 });
 get("builder-apply").addEventListener("click",async()=>{
  if(!draft||applying)return;applying=true;const epoch=revision;
  // Freeze editable controls until validation returns; cancellation still works.
  const controls=[...get("builder").querySelectorAll(".builder-scroll input,.builder-scroll select,.builder-scroll textarea,.builder-scroll button")];
  const previous=controls.map(c=>c.disabled);controls.forEach(c=>c.disabled=true);get("builder-apply").disabled=true;
  status("Validating draft…");
  try{
   const result=await api("/api/normalize",{definition:compile()});
   if(!get("builder").open||revision!==epoch)return;
   get("definition").value=result.definition;get("builder").close();message("editorStatus","Visual draft validated and applied. Run the pipeline when ready.");
  }catch(e){if(revision===epoch)status(e.message,true)}
  finally{applying=false;get("builder-apply").disabled=false;controls.forEach((c,i)=>c.disabled=previous[i])}
 });
})();
