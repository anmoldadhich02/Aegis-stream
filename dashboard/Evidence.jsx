import React from "react";

export function Evidence({data, names}) {
  return names.map(name=>{
    const rows = data[name] || [];
    const fields = [...new Set(rows.flatMap(Object.keys))];
    return <section key={name}><h2>{name}</h2>{rows.length ? <table><thead><tr>{fields.map(k=><th key={k}>{k}</th>)}</tr></thead>
      <tbody>{rows.map((r,i)=><tr key={i}>{fields.map(k=><td key={k}>{String(r[k]??"—")}</td>)}</tr>)}</tbody></table> : <p>No recorded observations.</p>}</section>;
  });
}
