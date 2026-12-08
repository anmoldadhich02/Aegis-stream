"""Read local pipeline evidence, including optional read-only deployment exports."""
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path


def _load_tabular_export(env_var, allowed_keys, error_label):
    source = os.getenv(env_var)
    if not source:
        return {}
    try:
        document = json.loads(Path(source).read_text())
        loaded = {}
        for key in allowed_keys:
            if key not in document:
                continue
            rows = document.get(key, [])
            if not isinstance(rows, list) or not all(
                isinstance(r, dict) and all(isinstance(v, (str, float, int, bool, type(None))) for v in r.values())
                for r in rows
            ):
                raise ValueError("invalid rows")
            loaded[key] = rows[:100]
        return loaded
    except (OSError, ValueError, AttributeError):
        return {error_label: [{"Status": f"Cannot read configured {error_label.lower()}"}]}


def evidence(conn):
    result = {}
    if conn is not None and conn.execute("SELECT 1 FROM sqlite_master WHERE name='backfills'").fetchone():
        result["Backfills"] = [dict(zip(("Start","End","Finished UTC"),row)) for row in
                               conn.execute("SELECT start,end,finished FROM backfills ORDER BY rowid DESC LIMIT 20")]
    path = os.getenv("AEGIS_SILVER_DB")
    if path:
        try:
            with closing(sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True)) as silver:
                result["Validated payments"] = [{"Rows":silver.execute("SELECT COUNT(*) FROM payments").fetchone()[0]}]
                result["Pipeline imports"] = [{"Source digest":row[0]} for row in silver.execute("SELECT digest FROM imports ORDER BY rowid DESC LIMIT 20")]
                result["Quarantine"] = [dict(zip(("Source digest","Line","Reason"),row)) for row in
                                        silver.execute("SELECT digest,line,reason FROM rejected ORDER BY rowid DESC LIMIT 50")]
        except sqlite3.Error:
            result["Silver database"] = [{"Status":"Cannot read configured import database"}]
    progress = os.getenv("AEGIS_SPARK_PROGRESS")
    if progress:
        try:
            rows = json.loads(Path(progress).read_text())
            if not isinstance(rows,list) or not all(isinstance(row,dict) for row in rows):
                raise ValueError("unexpected progress format")
            result["Spark processing"] = rows[-30:]
        except (OSError, ValueError):
            result["Spark processing"] = [{"Status":"Cannot read configured Spark progress"}]
    result.update(_load_tabular_export(
        "AEGIS_OPERATIONS_EXPORT",
        ("Kafka consumer lag","Lakehouse tables","Scaling measurements","Cost results","Service health","Model registry"),
        "Export status",
    ))
    result.update(_load_tabular_export(
        "AEGIS_AIRFLOW_STATUS",
        ("Airflow DAG runs", "Airflow tasks"),
        "Airflow status",
    ))
    result.update(_load_tabular_export(
        "AEGIS_DBT_STATUS",
        ("dbt models", "dbt tests", "dbt lineage"),
        "dbt status",
    ))
    result.update(_load_tabular_export(
        "AEGIS_MLFLOW_STATUS",
        ("MLflow experiments", "Model versions", "Drift measurements", "Promotion and rollback history"),
        "MLflow status",
    ))
    snapshot = os.getenv("AEGIS_DELTA_STATS")
    if snapshot:
        try:
            delta = json.loads(Path(snapshot).read_text())
            tables, runs = delta["Lakehouse tables"], delta["Backfills"]
            if not isinstance(tables,list) or not isinstance(runs,list):
                raise ValueError("Invalid Delta statistics")
            result["Lakehouse tables"] = tables
            result["Backfills"] = runs + result.get("Backfills",[])
        except (OSError, ValueError, KeyError, TypeError):
            result["Export status"] = [{"Status":"Cannot read Delta snapshot"}]
    local_changes = []
    if conn is not None:
        local_changes = [dict(zip(("Version","Previous","Action","Recorded UTC"),row)) for row in
                         conn.execute("SELECT * FROM rule_changes ORDER BY rowid DESC LIMIT 30")]
    result["Model registry"] = local_changes + result.get("Model registry",[])
    return result
