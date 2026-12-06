import React, {useEffect, useState} from "react";
import {createRoot} from "react-dom/client";

function Investigation({id}) {
  const [threshold, setThreshold] = useState("1000");
  const [result, setResult] = useState(null);
  const [error, setError] = useState("");
  async function inspect(e) {
    e.preventDefault();
    setResult(null); setError("");
    try {
      const base = "/decisions/" + id;
      const responses = await Promise.all([fetch(base + "/replay"),
        fetch(base + "/counterfactual?threshold_minor=" + Math.round(Number(threshold) * 100))]);
      if (responses.some(response => !response.ok)) throw new Error();
      setResult(await Promise.all(responses.map(response => response.json())));
    } catch { setError("Comparison unavailable. Try again."); }
  }
  return <aside><h2>Investigate payment</h2><code>{id}</code>
    <form onSubmit={inspect}><label>Review threshold (USD) <input required type="number" min=".01" step=".01" value={threshold} onChange={e=>{setThreshold(e.target.value);setResult(null);}}/></label>
    <button>Compare decisions</button></form>{error && <p role="alert">{error}</p>}
    {result && <p role="status">Recorded: {result[0].original.action} · Replay: {result[0].matches ? "match" : "mismatch"} · Hypothetical: {result[1].hypothetical_action}</p>}</aside>;
}

const pages=["Executive Overview","Live Transaction Monitor","Investigation Console","Historical Replay","Data Engineering Console","Machine Learning Console","Infrastructure Console","Benchmark Laboratory","Simulation Centre"];
function active(){const name=decodeURIComponent(location.hash.slice(1));return pages.includes(name)?name:pages[0]}
function Stats({values}){return <dl>{Object.entries(values).map(([key,value])=><div key={key}><dt>{key}</dt><dd>{value??"Unavailable"}</dd></div>)}</dl>}
const scenarioLabels = {bursts:"Traffic spikes",duplicates:"Duplicate deliveries",malformed:"Malformed events",delayed_labels:"Delayed confirmations",drift:"Distribution drift"};
function Dashboard(){
 const [settings,setSettings]=useState(()=>Object.fromEntries(Object.keys(scenarioLabels).map(key=>[key,true])));
 const [page,setPage]=useState(active),[data,setData]=useState(null),[error,setError]=useState(""),[search,setSearch]=useState(""),[filter,setFilter]=useState("all"),[selected,select]=useState(""),[at,setAt]=useState(""),[count,setCount]=useState(100),[seed,setSeed]=useState(7),[failure,setFailure]=useState(false),[busy,setBusy]=useState(false),[notice,setNotice]=useState("");
 useEffect(()=>{const change=()=>setPage(active());window.addEventListener("hashchange",change);let stopped=false,timer;
 async function poll(){try{const res=await fetch("/console");if(!res.ok)throw Error();const next=await res.json();if(!stopped){setData(next);setError("")}}catch{if(!stopped)setError("Disconnected · retrying")}finally{if(!stopped)timer=setTimeout(poll,2000)}}poll();return()=>{stopped=true;clearTimeout(timer);window.removeEventListener("hashchange",change)}},[]);
 const rows=data?.rows??[],eligible=rows.filter(r=>!at||Date.parse(r.occurred_at)<=Date.parse(at)),item=(page===pages[3]?eligible:rows).find(r=>r.event_id===selected)||(page===pages[3]?eligible:rows)[0],runs=data?.experiments??[],run=runs[0];
 async function simulate(e){e.preventDefault();setBusy(true);try{const res=await fetch('/console/experiment?'+new URLSearchParams({count,seed,failure,...settings}),{method:'POST'});if(!res.ok)throw Error();const x=await res.json();setNotice('Completed '+x.valid+' valid payments. Results are available in the engineering, ML and benchmark consoles.')}catch{setNotice('Experiment failed. Check the development server.')}finally{setBusy(false)}}
 return <><a className="skip" href="#content" onClick={e=>{e.preventDefault();document.getElementById("content").focus()}}>Skip navigation</a><nav aria-label="Console"><strong>Aegis<span>Stream</span></strong><div>{pages.map(n=><a key={n} href={'#'+encodeURIComponent(n)} aria-current={page===n?"page":undefined}>{n}</a>)}</div></nav><article id="content" tabIndex="-1"><small>{error|| (data?"Connected · updated "+new Date(data.observed).toLocaleTimeString():"Connecting…")}</small><h1>{page}</h1>
 {data && <>
 {page===pages[0]&&<><Stats values={{"Payments":data.total,"Sent for review":data.reviews,"Allowed":data.total-data.reviews,"Local store":"Online"}}/><section><h2>Daily payment volume · UTC</h2>{data.trend.map(([day,n])=><p key={day}>{day} <meter min="0" max={Math.max(...data.trend.map(t=>t[1]))} value={n}/> {n}</p>)}</section><p>Live decisions use the USD amount rule. Confirmed fraud rates and measured scoring latency for isolated simulations appear in the experiment consoles.</p></>}
 {page===pages[1]&&<><label>Search payments <input value={search} onChange={e=>setSearch(e.target.value)} placeholder="Event or account ID"/></label><label>Decision <select value={filter} onChange={e=>setFilter(e.target.value)}>{["all","allow","review"].map(x=><option key={x}>{x}</option>)}</select></label><section><h2>Latest {rows.length} payments</h2>{!rows.length&&<p>Waiting for the first payment.</p>}<table><thead><tr>{["Event","Account","USD","Decision","Event time"].map(x=><th key={x}>{x}</th>)}</tr></thead><tbody>{rows.filter(r=>(r.event_id+r.account_id).includes(search)&&(filter==="all"||filter===r.decision.action)).map(r=><tr key={r.event_id}><td><a href="#Investigation%20Console" onClick={()=>select(r.event_id)}>{r.event_id}</a></td><td>{r.account_id}</td><td>{(r.amount_minor/100).toFixed(2)}</td><td>{r.decision.action}</td><td>{r.occurred_at}</td></tr>)}</tbody></table></section></>}
 {[pages[2],pages[3]].includes(page)&&<>{page===pages[3]&&<label>Events through (local time) <input type="datetime-local" value={at} onChange={e=>setAt(e.target.value)}/></label>}<label>Payment <select value={item?.event_id||""} onChange={e=>select(e.target.value)}>{(page===pages[3]?eligible:rows).map(r=><option key={r.event_id}>{r.event_id}</option>)}</select></label>{item?<><Stats values={{Account:item.account_id,"Event time":item.occurred_at,"Rule version":item.decision.rule_version,"Reason":item.decision.reason,"Earlier account events in window":rows.filter(r=>r.account_id===item.account_id&&Date.parse(r.occurred_at)<Date.parse(item.occurred_at)).length}}/><Investigation key={item.event_id} id={item.event_id}/></>:<p>No payments in the selected window.</p>}</>}
 {page===pages[4]&&<><Stats values={{"Local decision rows":data.total,"Latest simulation valid":run?.valid,"Invalid deliveries":run?.counts.invalid,"Duplicate deliveries":run?.counts.duplicate}}/><h2>Processing history</h2>{runs.map(x=><p key={x.at}>{x.at} · {x.count} generated · {x.valid} valid</p>)}<p>Kafka lag and lakehouse jobs require a connected distributed pipeline.</p></>}
 {page===pages[5]&&<><h2>USD amount rule · synthetic evaluation</h2>{runs.length===0?<p>Run a simulation to evaluate confirmed synthetic outcomes.</p>:runs.map(x=><section key={x.at}><small>{x.at} · seed {x.seed}</small><Stats values={Object.fromEntries(["true positive","false positive","true negative","false negative"].map(k=>[k,x.matrix[k]||0]))}/><p>Confirmed fraud rate: {(100*x.positives/x.valid).toFixed(1)}%</p></section>)}<p>Model registry and calibrated probabilities are unavailable.</p></>}
 {page===pages[6]&&<><Stats values={{"SQLite":"Online","Requests (60 s)":data.requests,"HTTP errors (60 s)":data.errors,"HTTP p95 (ms)":data.p95_ms?.toFixed(2),"Process CPU (s)":data.cpu_seconds.toFixed(2),"Uptime (s)":data.uptime_seconds,"Rollback probe":runs.find(x=>x.recovered!==null)?.recovered?"Passed":"No successful probe"}}/><p>Request statistics cover up to the latest 1,000 requests in this process.</p></>}
 {page===pages[7]&&<><Stats values={{"Current dashboard query (ms)":data.query_ms.toFixed(2)}}/><h2>Single-process synthetic runs</h2>{runs.length===0?<p>No benchmark runs yet.</p>:runs.map(x=><section key={x.at}><small>{x.at}</small><p>{Object.keys(scenarioLabels).filter(key=>x.settings?.[key]).map(key=>scenarioLabels[key]).join(", ") || "Baseline traffic"}</p><Stats values={{"Generated":x.count,Seed:x.seed,"Valid payments/s":Math.round(x.per_second),"Scoring p95 (ms)":x.score_p95_ms.toFixed(4)}}/></section>)}<p>Cloud cost and multi-instance measurements are unavailable.</p></>}
 {page===pages[8]&&<section><h2>Run a synthetic scenario</h2><p>Generates bursty payments, duplicates, invalid messages, delayed confirmations and a mid-run distribution change in isolation.</p><form onSubmit={simulate}><label>Payments <input type="number" min="10" max="2000" required value={count} onChange={e=>setCount(e.target.value)}/></label><label>Seed <input required type="number" min="0" max="100000" value={seed} onChange={e=>setSeed(e.target.value)}/></label><fieldset><legend>Scenario conditions</legend>{Object.entries(scenarioLabels).map(([key,label])=><label key={key}><input type="checkbox" checked={settings[key]} onChange={e=>setSettings({...settings,[key]:e.target.checked})}/>{label}</label>)}</fieldset><label><input type="checkbox" checked={failure} onChange={e=>setFailure(e.target.checked)}/>Test SQLite rollback</label><button disabled={busy||!data.development}>{busy?"Running…":"Run scenario"}</button></form>{!data.development&&<p>Start the local server with AEGIS_DEV_SIMULATION=1 to enable runs.</p>}<p role="status">{notice}</p></section>}
 </>}</article></>
}
createRoot(document.getElementById("root")).render(<Dashboard/>);
