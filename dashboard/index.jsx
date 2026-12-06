import React, {useEffect, useState} from "react";
import {createRoot} from "react-dom/client";

function Dashboard() {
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
  return <><h1>Payment decisions</h1><p>Latest 50 synthetic payments · Updates every two seconds</p>
    {error && <p role="alert">{error}</p>}
    {rows === null ? <p>Loading decisions…</p> : rows.length === 0 ? <p>Waiting for the first payment.</p> :
    <section><table><thead><tr><th>Event ID</th><th>Decision</th><th>Reason</th></tr></thead>
    <tbody>{rows.map(row => <tr key={row.event_id}><td><code>{row.event_id}</code></td>
    <td>{row.action}</td><td>{row.reason}</td></tr>)}</tbody></table></section>}</>;
}
createRoot(document.getElementById("root")).render(<Dashboard/>);
