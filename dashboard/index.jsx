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

function Dashboard() {
  const [selected,setSelected] = useState(null);
  const [rows, setRows] = useState(null);
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    let timer;
    async function refresh() {
      try {
        const response = await fetch("/decisions", {signal: controller.signal});
        if (!response.ok) throw new Error();
        setRows(await response.json());
        setError("");
      } catch {
        if (!controller.signal.aborted) setError("Connection lost. Retrying…");
      } finally {
        if (!controller.signal.aborted) timer = setTimeout(refresh, 2000);
      }
    }
    refresh();
    return () => {controller.abort(); clearTimeout(timer);};
  }, []);
  return <><header>AegisStream</header><h1>Payment decisions</h1><p>Latest 50 synthetic payments · Updates every two seconds</p>
    {error && <p role="alert">{error}</p>}
    {rows === null ? <p>Loading decisions…</p> : rows.length === 0 ? <p>Waiting for the first payment.</p> :
    <section><table><thead><tr><th>Event ID</th><th>Decision</th><th>Reason</th></tr></thead>
    <tbody>{rows.map(row => <tr key={row.event_id}><td><button className="link" onClick={()=>setSelected(row.event_id)}>{row.event_id}</button></td>
    <td>{row.action}</td><td>{row.reason}</td></tr>)}</tbody></table></section>}{selected && <Investigation key={selected} id={selected}/>}</>;
}
createRoot(document.getElementById("root")).render(<Dashboard/>);
