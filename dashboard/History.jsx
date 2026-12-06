import React, {useEffect, useState} from "react";

export function History({id, at, replay}) {
  const [result, setResult] = useState(null);
  const [reveal, setReveal] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    setResult(null);
    const query = at ? "?as_of=" + encodeURIComponent(new Date(at).toISOString()) : "";
    fetch("/history/" + id + query, {signal:controller.signal})
      .then(r => {if (!r.ok) throw Error(); return r.json()})
      .then(setResult).catch(() => {if (!controller.signal.aborted) setResult({error:true})});
    return () => controller.abort();
  }, [id,at]);
  if (!result || result.error) return <p role="status">{result ? "History unavailable." : "Loading history…"}</p>;
  const events=result.timeline.filter(([,label])=>!replay || reveal || !label.startsWith("Confirmed"));
  return <section><h2>Payment timeline</h2><ol>{events.map(([time,label])=><li key={label}><time>{new Date(time).toLocaleString()}</time> · {label}</li>)}</ol>
    {replay && <button onClick={()=>setReveal(!reveal)}>{reveal?"Hide outcome":"Reveal outcome at replay time"}</button>}
    {(!replay||reveal)&&!events.some(([,label])=>label.startsWith("Confirmed"))&&<p>No confirmation at this time.</p>}
    <h2>Account history</h2><p>{result.prior_count} earlier payments · Average amount {result.prior_average_minor==null?"unavailable":"$"+(result.prior_average_minor/100).toFixed(2)}</p>
    <p>Feature version <code>{result.feature_version}</code> · Reason <code>{result.reason_code}</code></p>
    <h2>Rule comparison</h2><dl>{Object.entries(result.comparison).map(([version,action])=><div key={version}><dt>{version}</dt><dd>{action}</dd></div>)}</dl>
  </section>;
}
