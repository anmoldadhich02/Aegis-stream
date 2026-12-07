"""Reusable, idempotent task functions invoked by AegisStream Airflow DAGs."""
from contextlib import closing
from datetime import date, datetime
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile


REPO_ROOT = Path(__file__).resolve().parent.parent


def _aware_iso(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("Timestamp requires a UTC offset")
    return stamp


def _aegis_python() -> str:
    """Resolve the Python interpreter that has AegisStream app and ML dependencies."""
    configured = os.environ.get("AEGIS_PYTHON")
    if configured:
        return configured
    venv_py = REPO_ROOT / ".venv" / "bin" / "python"
    if venv_py.exists():
        return str(venv_py)
    return sys.executable


def _subprocess_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    """Build a deterministic subprocess environment, preserving macOS libomp lookup if present."""
    env = os.environ.copy()
    py = Path(_aegis_python())
    dylibs = py.parent.parent / "lib" / "python3.11" / "site-packages" / "sklearn" / ".dylibs"
    if dylibs.is_dir():
        existing = env.get("DYLD_LIBRARY_PATH", "")
        env["DYLD_LIBRARY_PATH"] = f"{dylibs}:{existing}" if existing else str(dylibs)
    env.setdefault("OMP_NUM_THREADS", "1")
    env.setdefault("OPENBLAS_NUM_THREADS", "1")
    env.setdefault("MPLBACKEND", "Agg")
    env.setdefault("PYTHONPATH", str(REPO_ROOT))
    if extra:
        env.update(extra)
    return env


def _run_py(code_or_args: list[str], env: dict[str, str] | None = None, timeout: int = 300) -> str:
    """Execute a subprocess using the configured AegisStream Python interpreter."""
    proc = subprocess.run(
        [_aegis_python(), *code_or_args],
        cwd=str(REPO_ROOT),
        env=_subprocess_env(env),
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"Command failed ({proc.returncode}): {' '.join(code_or_args)}\n"
            f"STDOUT:\n{proc.stdout[-1500:]}\nSTDERR:\n{proc.stderr[-1500:]}"
        )
    return proc.stdout


def generate_and_land_bronze(root: str, count: int = 100, seed: int = 7) -> dict:
    """Generate deterministic scenario envelopes and land an immutable SHA-256 JSONL copy."""
    root_path = Path(root)
    root_path.mkdir(parents=True, exist_ok=True)
    raw_dir = root_path / "raw"
    script = (
        "import json, tempfile\n"
        "from pathlib import Path\n"
        "from scenarios import generate\n"
        "from land_raw import land\n"
        f"root_path = Path({str(root_path)!r})\n"
        f"raw_dir = Path({str(raw_dir)!r})\n"
        "with tempfile.NamedTemporaryFile(mode='w', suffix='.jsonl', dir=root_path, delete=False, encoding='utf-8') as tmp:\n"
        "    staging = Path(tmp.name)\n"
        f"    for row in generate({int(count)}, {int(seed)}):\n"
        "        tmp.write(json.dumps(row) + '\\n')\n"
        "try:\n"
        "    print(land(staging, raw_dir))\n"
        "finally:\n"
        "    staging.unlink(missing_ok=True)\n"
    )
    out = _run_py(["-c", script])
    landed = Path(out.strip().splitlines()[-1])
    return {"raw_path": str(landed), "sha256": landed.stem, "count": int(count), "seed": int(seed)}


def validate_data_quality(raw_path: str, as_of: str, root: str) -> dict:
    """Audit landed Bronze data quality at the specified UTC cutoff."""
    _aware_iso(as_of)
    out = _run_py(["audit_scenarios.py", raw_path, "--as-of", as_of])
    report = json.loads(out)
    if report["sha256"] != Path(raw_path).stem:
        raise ValueError("Landed file SHA-256 mismatch during quality audit")
    if report["valid_payments"] <= 0:
        raise ValueError("Quality audit found zero valid payments")
    reports_dir = Path(root) / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    (reports_dir / "quality_audit.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def bronze_to_silver_import(raw_path: str, root: str) -> dict:
    """Import landed Bronze deliveries into SQLite silver.db and record immutable API decisions."""
    root_path = Path(root)
    silver_db = root_path / "silver.db"
    api_db = root_path / "api.db"
    _run_py(["import_deliveries.py", raw_path, str(silver_db)])
    # Ingest canonical Silver payments idempotently into api.db using the real FastAPI contract.
    script = (
        "import json, sqlite3\n"
        "from fastapi.testclient import TestClient\n"
        "from api import create_app\n"
        f"client = TestClient(create_app({str(api_db)!r}))\n"
        f"with sqlite3.connect({str(silver_db)!r}) as s:\n"
        "    rows = [json.loads(r[0]) for r in s.execute('SELECT payload FROM payments ORDER BY line')]\n"
        "created = replayed = 0\n"
        "for p in rows:\n"
        "    r = client.post('/transactions', json=p)\n"
        "    if r.status_code == 201: created += 1\n"
        "    elif r.status_code == 200: replayed += 1\n"
        "    else: raise RuntimeError(f'Unexpected status {r.status_code}: {r.text}')\n"
        "print(json.dumps({'silver_rows': len(rows), 'api_created': created, 'api_replayed': replayed}))\n"
    )
    out = _run_py(["-c", script])
    summary = json.loads(out.strip().splitlines()[-1])
    with closing(sqlite3.connect(silver_db)) as conn:
        summary["rejected_rows"] = conn.execute("SELECT COUNT(*) FROM rejected").fetchone()[0]
    return summary


def reconcile_delayed_labels(
    raw_path: str,
    as_of: str,
    root: str,
    fail_marker: str | None = None,
) -> dict:
    """Apply confirmation labels available at or before as_of via the API confirmation endpoint."""
    cutoff = _aware_iso(as_of)
    if fail_marker:
        marker_path = Path(fail_marker)
        if marker_path.exists():
            marker_path.unlink()
            raise RuntimeError("Injected transient failure for Airflow recovery verification")
    api_db = Path(root) / "api.db"
    script = (
        "import json\n"
        "from datetime import datetime\n"
        "from fastapi.testclient import TestClient\n"
        "from api import create_app\n"
        f"cutoff = datetime.fromisoformat({cutoff.isoformat()!r})\n"
        f"client = TestClient(create_app({str(api_db)!r}))\n"
        "applied = skipped_future = orphan_skipped = 0\n"
        f"with open({raw_path!r}, 'r', encoding='utf-8') as src:\n"
        "    for line in src:\n"
        "        row = json.loads(line)\n"
        "        if row.get('kind') != 'confirmation': continue\n"
        "        avail = datetime.fromisoformat(row['available_at'])\n"
        "        if avail > cutoff:\n"
        "            skipped_future += 1\n"
        "            continue\n"
        "        ev = row['data']\n"
        "        r = client.put(f\"/decisions/{ev['event_id']}/confirmation\", json={'fraud': ev['fraud'], 'confirmed_at': row['available_at']})\n"
        "        if r.status_code == 404:\n"
        "            orphan_skipped += 1\n"
        "            continue\n"
        "        if r.status_code != 200: raise RuntimeError(f'Confirmation failed: {r.status_code} {r.text}')\n"
        "        applied += 1\n"
        "print(json.dumps({'applied': applied, 'skipped_future': skipped_future, 'orphan_skipped': orphan_skipped}))\n"
    )
    out = _run_py(["-c", script])
    return json.loads(out.strip().splitlines()[-1])


def silver_to_gold_backfill(root: str, start_date: str, end_date: str) -> dict:
    """Execute idempotent daily Gold rebuild over [start_date, end_date]."""
    date.fromisoformat(start_date)
    date.fromisoformat(end_date)
    api_db = Path(root) / "api.db"
    out = _run_py(["daily_metrics.py", str(api_db), start_date, end_date])
    rows = []
    for line in out.strip().splitlines():
        parts = line.split("\t")
        if len(parts) == 4:
            rows.append({
                "day": parts[0],
                "payments": int(parts[1]),
                "amount_minor": int(parts[2]),
                "reviews": int(parts[3]),
            })
    return {"start_date": start_date, "end_date": end_date, "rows": rows}


def verify_backfill_idempotency(root: str, start_date: str, end_date: str) -> dict:
    """Re-run daily_metrics rebuild and assert identical canonical Gold aggregates."""
    first = silver_to_gold_backfill(root, start_date, end_date)
    second = silver_to_gold_backfill(root, start_date, end_date)
    if first["rows"] != second["rows"]:
        raise AssertionError(f"Backfill was not idempotent: {first['rows']} != {second['rows']}")
    return {"verified": True, "rows": second["rows"]}


def run_ml_train_and_evaluate(source: str, cache_dir: str, ml_out_dir: str) -> dict:
    """Execute offline_ml.experiment train and evaluate via the ML environment."""
    _run_py(["-m", "offline_ml.experiment", "train", source, "--cache", cache_dir, "--output", ml_out_dir], timeout=600)
    _run_py(["-m", "offline_ml.experiment", "evaluate", source, "--cache", cache_dir, "--output", ml_out_dir], timeout=600)
    eval_path = Path(ml_out_dir) / "evaluation.json"
    report = json.loads(eval_path.read_text(encoding="utf-8"))
    return {
        "evaluation_path": str(eval_path),
        "selected": report["selected"],
        "sha256": report["sha256"],
        "feature_version": report.get("feature_version"),
    }


def assess_drift_and_gate(ml_out_dir: str, root: str) -> dict:
    """Assess covariate drift and verify promotion policy (drift never auto-approves serving)."""
    report = json.loads((Path(ml_out_dir) / "evaluation.json").read_text(encoding="utf-8"))
    selected = report["selected"]
    selected_metrics = report["metrics"][selected]
    ks = report.get("eda", {}).get("train_val_amount_ks") or {}
    ks_p = ks.get("p_value")
    drift_alert = bool(ks_p is not None and ks_p < 0.01)
    # Promotion gate requires positive cost-optimal precision and F1 >= 0.50 (conservative offline gate).
    meets_gate = bool(selected_metrics["precision"] >= 0.50 and selected_metrics["f1"] >= 0.50)
    status = {
        "source": report["source"],
        "selected_candidate": selected,
        "feature_version": report.get("feature_version"),
        "dataset_sha256": report["sha256"],
        "ks_statistic": ks.get("statistic"),
        "ks_p_value": ks_p,
        "drift_alert": drift_alert,
        "cost_optimal_precision": selected_metrics["precision"],
        "cost_optimal_recall": selected_metrics["recall"],
        "cost_optimal_f1": selected_metrics["f1"],
        "meets_promotion_gate": meets_gate,
        "promotion_approved": False,
        "reason": "Offline Airflow assessment never auto-promotes models into live serving.",
    }
    reports_dir = Path(root) / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    (reports_dir / "drift_status.json").write_text(json.dumps(status, indent=2), encoding="utf-8")
    return status


def export_airflow_status(airflow_db: str, output_path: str) -> dict:
    """Query Airflow's SQLite metadata DB and atomically export DAG run and task instance state."""
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(Path(airflow_db).resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        dag_runs = [
            {
                "DAG": r[0],
                "Run ID": r[1],
                "State": r[2],
                "Run type": r[3],
                "Execution UTC": r[4],
                "Start UTC": r[5],
                "End UTC": r[6],
            }
            for r in conn.execute(
                """SELECT dag_id, run_id, state, run_type, execution_date, start_date, end_date
                   FROM dag_run ORDER BY execution_date DESC, id DESC LIMIT 30"""
            )
        ]
        tasks = [
            {
                "DAG": r[0],
                "Task": r[1],
                "Run ID": r[2],
                "State": r[3],
                "Try": r[4],
                "Duration (s)": round(r[5], 3) if r[5] is not None else None,
            }
            for r in conn.execute(
                """SELECT dag_id, task_id, run_id, state, try_number, duration
                   FROM task_instance ORDER BY start_date DESC, map_index ASC LIMIT 100"""
            )
        ]
    payload = {"Airflow DAG runs": dag_runs, "Airflow tasks": tasks}
    with tempfile.NamedTemporaryFile(mode="w", dir=out.parent, delete=False, encoding="utf-8") as tmp:
        json.dump(payload, tmp, indent=2)
        temp_name = tmp.name
    os.replace(temp_name, out)
    return {"dag_runs": len(dag_runs), "tasks": len(tasks), "output": str(out)}
