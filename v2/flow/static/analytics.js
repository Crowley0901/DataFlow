"use strict";
// Render only text/DOM nodes. Untrusted CSV cell values are never HTML.
(() => {
  const kinds=["operations","incidents"];
  let catalogue=[], catalogSeq=0;
  const queries={operations:0,incidents:0};
  const cents=value=>{
    let n=BigInt(value),sign=n<0n?"−":"";
    if(n<0n)n=-n;
    return sign+(n/100n).toLocaleString("en-US")+"."+(n%100n).toString().padStart(2,"0");
  };
  const count=value=>BigInt(value).toLocaleString("en-US");
  function metricCards(metrics,definitions){
    const grid=make("div",undefined,"analytics-metrics");
    for(const [key,label,format] of definitions){
      const card=make("div",undefined,"metric");
      card.append(make("span",label),make("strong",format(metrics[key])));
      if(key==="net_sales"&&BigInt(metrics[key])<0n)card.classList.add("negative");
      grid.append(card);
    }
    return grid;
  }
  function dataTable(title,head,records,fields){
    const section=make("div");
    section.append(make("h4",title));
    if(!records.length){section.append(make("p","No recorded activity.","hint"));return section;}
    const wrap=make("div",undefined,"tablewrap"),grid=make("table"),thead=make("thead"),tr=make("tr"),tbody=make("tbody");
    for(const h of head){const th=make("th",h);th.scope="col";tr.append(th);}
    thead.append(tr);grid.append(thead,tbody);
    for(const row of records){
      const tr=make("tr");
      for(const [key,format] of fields){
        const td=make("td",format(row[key]));
        if(key==="net_sales"&&BigInt(row[key])<0n)td.classList.add("negative");
        tr.append(td);
      }
      tbody.append(tr);
    }
    wrap.append(grid);section.append(wrap);return section;
  }
  function showOperations(result,container){
    container.append(make("p",`Branch ${result.branch_id} · ${result.period_start_utc} to ${result.period_end_utc} UTC`,"analytics-scope"));
    container.append(metricCards(result.metrics,[
      ["gross_sales","Gross sales",cents],["returns","Returns",cents],["net_sales","Net sales",cents],
      ["expenses","Expenses",cents],["purchase_receipts","Purchase receipts",cents],
      ["sale_transactions","Sale transactions",count],["return_transactions","Return transactions",count]
    ]));
    const text=v=>v;
    container.append(dataTable("Daily activity",["Day (UTC)","Gross","Returns","Net"],result.daily,
      [["day",text],["gross_sales",cents],["returns",cents],["net_sales",cents]]));
    container.append(dataTable("Payment methods",["Method","Gross","Returns","Net"],result.payments,
      [["method",text],["gross_sales",cents],["returns",cents],["net_sales",cents]]));
  }
  function showIncidents(result,container){
    container.append(make("p","Snapshot · "+result.snapshot_utc,"analytics-scope"));
    container.append(metricCards(result.metrics,[
      ["total","Incidents",count],["active","Active",count],["active_critical","Active critical",count],
      ["response_breached","Response breached",count],["resolution_breached","Resolution breached",count]
    ]));
    const group=make("div");group.append(make("h4","Incident status"));
    for(const [name,value] of Object.entries(result.statuses)){
      const row=make("div",undefined,"analytics-progress");
      const label=make("span",name),bar=make("progress"),number=make("strong",count(value));
      bar.max=result.metrics.total;bar.value=value;bar.setAttribute("aria-label",name+" incidents");
      row.append(label,bar,number);group.append(row);
    }
    container.append(group,dataTable("By team",["Team","Total","Active","Response breached","Resolution breached"],result.teams,
      [["team",v=>v],["total",count],["active",count],["response_breached",count],["resolution_breached",count]]));
  }
  function selection(kind){
    const value=$(kind+"-publication").value;
    for(const target of catalogue.filter(t=>t.kind===kind)){
      for(const run of target.runs)if(value===target.target+":"+run.run_id)return {target:target.target,run:run.run_id};
    }
    return null;
  }
  function reset(kind){
    queries[kind]++;
    $(kind+"-results").replaceChildren();
    message(kind+"-status",selection(kind)?"Select Review to verify this publication.":"Publish a compatible snapshot to begin.");
    $(kind+"-load").disabled=!selection(kind);
  }
  async function refresh(){
    const seq=++catalogSeq;
    // Clear old figures while the catalog is refreshing. Do not display stale
    // metrics for a new selection, or old async responses after a publish.
    for(const kind of kinds){
      queries[kind]++;
      $(kind+"-results").replaceChildren();
      $(kind+"-load").disabled=true;$(kind+"-publication").disabled=true;
      message(kind+"-status","");
    }
    try{
      const rows=await api("/api/analytics");
      if(seq!==catalogSeq)return;
      catalogue=rows;
      for(const kind of kinds){
        const select=$(kind+"-publication"),previous=select.value;
        const options=[];
        for(const target of rows.filter(t=>t.kind===kind)){
          for(const run of target.runs){
            options.push(new Option(target.target+" · "+run.run_id.slice(0,8)+" · "+(run.published_at||"Legacy"),target.target+":"+run.run_id));
          }
        }
        select.replaceChildren(...(options.length?options:[new Option("No compatible publication","")]));
        if(options.some(o=>o.value===previous))select.value=previous;
        select.disabled=!options.length;
        reset(kind);
      }
      message("analytics-catalog-status",rows.length?"Select an export to review its reconciled indicators.":"No operational publications yet. Load a cross-project example, run it and publish its passing records.");
    }catch(e){
      if(seq!==catalogSeq)return;
      catalogue=[];
      for(const kind of kinds){$(kind+"-publication").replaceChildren(new Option("Unavailable",""));reset(kind);}
      message("analytics-catalog-status",e.message,true);
    }
  }
  async function load(kind){
    const selected=selection(kind);if(!selected)return;
    const seq=++queries[kind],button=$(kind+"-load"),container=$(kind+"-results");
    button.disabled=true;container.replaceChildren();message(kind+"-status","Verifying artifacts and published rows…");
    try{
      const result=await api("/api/analytics/"+encodeURIComponent(selected.target)+"?"+new URLSearchParams({run_id:selected.run}));
      if(seq!==queries[kind])return;
      if(result.kind!==kind)throw new Error("Publication kind changed; refresh and retry.");
      if(kind==="operations")showOperations(result,container);else showIncidents(result,container);
      const details=make("details",undefined,"analytics-lineage");
      details.append(make("summary","Verified publication lineage"),
        make("p","Run: "+result.provenance.run_id),
        make("p","Clean SHA-256: "+result.provenance.clean_sha256),
        make("p",result.provenance.records+" records · "+result.provenance.mode+" · "+(result.provenance.published_at||"Legacy")));
      container.append(details);
      message(kind+"-status","Verified snapshot. Published rows and indicators reconcile.");
    }catch(e){if(seq===queries[kind]){container.replaceChildren();message(kind+"-status",e.message,true);}}
    finally{if(seq===queries[kind])button.disabled=!selection(kind);}
  }
  for(const kind of kinds){
    $(kind+"-publication").addEventListener("change",()=>reset(kind));
    $(kind+"-load").addEventListener("click",()=>load(kind));
  }
  $("analytics-refresh").addEventListener("click",refresh);
  document.addEventListener("dataflow-publications-changed",refresh);
  refresh();
})();
