"""Live acceptance test for C2 dbt Core + DuckDB models, incremental updates, tests, docs, and parity."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from deltalake import write_deltalake
import duckdb
from fastapi.testclient import TestClient
import pandas as pd

from api import create_app


REPO_ROOT = Path(__file__).resolve().parent
DBT_DIR = REPO_ROOT / "dbt_aegis"


def _run_dbt(args: list[str], env: dict[str, str]) -> str:
    dbt_bin = str(Path(sys.executable).with_name("dbt"))
    proc = subprocess.run(
        [dbt_bin, *args, "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"dbt command failed ({proc.returncode}): {' '.join(args)}\n"
            f"STDOUT:\n{proc.stdout[-2500:]}\nSTDERR:\n{proc.stderr[-2500:]}"
        )
    return proc.stdout


def _write_delta_fixture(delta_root: Path, phase: int):
    """Write deterministic B3-schema Delta Lake tables; phase 2 adds new payments and a late confirmation."""
    t_base = pd.Timestamp("2026-01-01T00:00:00Z")
    bronze_rows = [
        {"topic": "b3.payments", "partition": 0, "offset": 0, "schema_id": "payment-v1", "event_id": "e1", "event_time": t_base + pd.Timedelta(minutes=1), "ingested_at": t_base + pd.Timedelta(minutes=1)},
        {"topic": "b3.payments", "partition": 0, "offset": 1, "schema_id": "payment-v1", "event_id": "e2", "event_time": t_base + pd.Timedelta(minutes=66), "ingested_at": t_base + pd.Timedelta(minutes=66)},
        {"topic": "b3.payments", "partition": 0, "offset": 2, "schema_id": "payment-v1", "event_id": "e3", "event_time": t_base + pd.Timedelta(hours=25), "ingested_at": t_base + pd.Timedelta(hours=25)},
        {"topic": "b3.payments", "partition": 0, "offset": 3, "schema_id": "payment-v1", "event_id": None, "event_time": None, "ingested_at": t_base + pd.Timedelta(hours=25)},
        {"topic": "b3.labels", "partition": 0, "offset": 0, "schema_id": "confirmation-v1", "event_id": "e1", "event_time": t_base + pd.Timedelta(hours=48), "ingested_at": t_base + pd.Timedelta(hours=48)},
        {"topic": "b3.labels", "partition": 0, "offset": 1, "schema_id": "confirmation-v1", "event_id": "e2", "event_time": t_base + pd.Timedelta(hours=48), "ingested_at": t_base + pd.Timedelta(hours=48)},
    ]
    payments_rows = [
        {"event_id": "e1", "account_id": "acct-A", "occurred_at": t_base + pd.Timedelta(minutes=1), "amount_minor": 200, "currency": "USD", "topic": "b3.payments", "partition": 0, "offset": 0},
        {"event_id": "e2", "account_id": "acct-A", "occurred_at": t_base + pd.Timedelta(minutes=66), "amount_minor": 120000, "currency": "USD", "topic": "b3.payments", "partition": 0, "offset": 1},
        {"event_id": "e3", "account_id": "acct-B", "occurred_at": t_base + pd.Timedelta(hours=25), "amount_minor": 5000, "currency": "USD", "topic": "b3.payments", "partition": 0, "offset": 2},
    ]
    labels_rows = [
        {"event_id": "e1", "available_at": t_base + pd.Timedelta(hours=48), "fraud": True, "topic": "b3.labels", "partition": 0, "offset": 0},
        {"event_id": "e2", "available_at": t_base + pd.Timedelta(hours=48), "fraud": False, "topic": "b3.labels", "partition": 0, "offset": 1},
    ]
    quarantine_rows = [
        {"topic": "b3.payments", "partition": 0, "offset": 3, "reason": "invalid_schema"},
    ]
    training_rows = [
        {"event_id": "e1", "account_id": "acct-A", "occurred_at": t_base + pd.Timedelta(minutes=1), "amount_minor": 200, "prior_count": 0, "prior_amount_minor": 0, "action": "allow", "rule_version": "usd-amount-v1", "available_at": t_base + pd.Timedelta(hours=48), "fraud": True},
        {"event_id": "e2", "account_id": "acct-A", "occurred_at": t_base + pd.Timedelta(minutes=66), "amount_minor": 120000, "prior_count": 1, "prior_amount_minor": 200, "action": "review", "rule_version": "usd-amount-v1", "available_at": t_base + pd.Timedelta(hours=48), "fraud": False},
        {"event_id": "e3", "account_id": "acct-B", "occurred_at": t_base + pd.Timedelta(hours=25), "amount_minor": 5000, "prior_count": 0, "prior_amount_minor": 0, "action": "allow", "rule_version": "usd-amount-v1", "available_at": pd.NaT, "fraud": None},
    ]

    if phase >= 2:
        bronze_rows.extend([
            {"topic": "b3.payments", "partition": 0, "offset": 4, "schema_id": "payment-v1", "event_id": "e4", "event_time": t_base + pd.Timedelta(hours=26), "ingested_at": t_base + pd.Timedelta(hours=26)},
            {"topic": "b3.labels", "partition": 0, "offset": 2, "schema_id": "confirmation-v1", "event_id": "e3", "event_time": t_base + pd.Timedelta(hours=72), "ingested_at": t_base + pd.Timedelta(hours=72)},
        ])
        payments_rows.append(
            {"event_id": "e4", "account_id": "acct-B", "occurred_at": t_base + pd.Timedelta(hours=26), "amount_minor": 150000, "currency": "USD", "topic": "b3.payments", "partition": 0, "offset": 4}
        )
        labels_rows.append(
            {"event_id": "e3", "available_at": t_base + pd.Timedelta(hours=72), "fraud": True, "topic": "b3.labels", "partition": 0, "offset": 2}
        )
        training_rows[2]["available_at"] = t_base + pd.Timedelta(hours=72)
        training_rows[2]["fraud"] = True
        training_rows.append(
            {"event_id": "e4", "account_id": "acct-B", "occurred_at": t_base + pd.Timedelta(hours=26), "amount_minor": 150000, "prior_count": 1, "prior_amount_minor": 5000, "action": "review", "rule_version": "usd-amount-v1", "available_at": pd.NaT, "fraud": None}
        )

    for name, rows in [
        ("bronze", bronze_rows),
        ("payments", payments_rows),
        ("labels", labels_rows),
        ("quarantine", quarantine_rows),
        ("training", training_rows),
    ]:
        df = pd.DataFrame(rows)
        if name in ("labels", "training"):
            df["fraud"] = pd.array(df["fraud"], dtype="boolean")
        write_deltalake(str(delta_root / name), df, mode="overwrite")


def _export_dbt_status(target_dir: Path, out_path: Path) -> dict:
    run_results = json.loads((target_dir / "run_results.json").read_text(encoding="utf-8"))
    manifest = json.loads((target_dir / "manifest.json").read_text(encoding="utf-8"))
    nodes = manifest.get("nodes", {})

    models, tests = [], []
    for res in run_results.get("results", []):
        uid = res["unique_id"]
        node = nodes.get(uid, {})
        rtype = node.get("resource_type")
        row = {
            "Name": node.get("name", uid),
            "Status": res.get("status"),
            "Execution (s)": round(float(res.get("execution_time", 0.0)), 3),
        }
        if rtype == "model":
            row["Materialization"] = node.get("config", {}).get("materialized")
            models.append(row)
        elif rtype == "test":
            row["Failures"] = res.get("failures", 0)
            tests.append(row)

    lineage = []
    for uid, node in sorted(nodes.items()):
        if node.get("resource_type") != "model":
            continue
        deps = [dep.split(".")[-1] for dep in node.get("depends_on", {}).get("nodes", [])]
        lineage.append({"Model": node["name"], "Depends on": ", ".join(sorted(deps)) or "—"})

    payload = {"dbt models": models, "dbt tests": tests, "dbt lineage": lineage}
    out_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return payload


def main():
    with TemporaryDirectory() as tmp:
        base = Path(tmp)
        delta_root = base / "delta"
        delta_root.mkdir(parents=True)
        duckdb_path = base / "aegis_dbt.duckdb"
        eval_json = base / "evaluation.json"
        target_dir = base / "dbt_target"
        status_path = base / "dbt-status.json"

        eval_json.write_text(json.dumps({
            "source": "Synthetic • AegisStream CI fixture",
            "sha256": "fixture-sha256",
            "feature_version": "decision-features-v2",
            "selected": "XGBoost",
            "splits": [{"rows": 3469, "fraud": 175}, {"rows": 1125, "fraud": 58}, {"rows": 1125, "fraud": 68}],
            "limitations": "Generated fixture.",
            "metrics": {
                "Amount rule": {"n": 1125, "positive": 68, "precision": 0.237, "recall": 0.132, "f1": 0.170, "average_precision": None, "roc_auc": None, "brier": None, "ece": None, "cost_units": 6045},
                "XGBoost": {"n": 1125, "positive": 68, "precision": 0.339, "recall": 0.559, "f1": 0.422, "average_precision": 0.269, "roc_auc": 0.756, "brier": 0.049, "ece": 0.027, "cost_units": 3370},
            },
        }), encoding="utf-8")

        env = os.environ.copy()
        env.update({
            "AEGIS_DBT_DELTA_ROOT": str(delta_root),
            "AEGIS_DBT_DB_PATH": str(duckdb_path),
            "AEGIS_DBT_EVAL_JSON": str(eval_json),
            "DBT_TARGET_PATH": str(target_dir),
            "DBT_LOG_PATH": str(base / "dbt_logs"),
        })

        # Phase 1: Initial Delta snapshot (3 payments, 1 unknown outcome) -> full dbt build.
        _write_delta_fixture(delta_root, phase=1)
        _run_dbt(["build"], env)

        # Phase 2: Append new payment e4 and resolve delayed confirmation for e3 -> incremental dbt build.
        _write_delta_fixture(delta_root, phase=2)
        _run_dbt(["build"], env)
        # Export dbt build run_results & lineage before docs generate overwrites run_results.json.
        exported = _export_dbt_status(target_dir, status_path)
        _run_dbt(["docs", "generate"], env)
        assert (target_dir / "manifest.json").is_file() and (target_dir / "catalog.json").is_file()

        # Verify actual DuckDB mart query outputs against independently computed reference values.
        con = duckdb.connect(str(duckdb_path), read_only=True)
        daily = con.execute(
            "SELECT period_day::VARCHAR, payments, amount_minor, reviews, confirmed, fraud, unknown FROM mart_daily_metrics ORDER BY period_day"
        ).fetchall()
        assert daily == [
            ("2026-01-01", 2, 120200, 1, 2, 1, 0),
            ("2026-01-02", 2, 155000, 1, 1, 1, 1),
        ], f"Unexpected daily mart: {daily}"

        accounts = con.execute(
            "SELECT account_id, total_payments, total_amount_minor, review_count, confirmed_count, fraud_count, unknown_count FROM mart_account_risk_summary ORDER BY account_id"
        ).fetchall()
        assert accounts == [
            ("acct-A", 2, 120200, 1, 2, 1, 0),
            ("acct-B", 2, 155000, 1, 1, 1, 1),
        ], f"Unexpected account mart: {accounts}"

        conf = con.execute(
            "SELECT total_payments, confirmed_fraud, confirmed_legitimate, unknown_outcomes, true_positives, false_positives, false_negatives, true_negatives FROM mart_fraud_confirmations"
        ).fetchone()
        assert conf == (4, 2, 1, 1, 0, 1, 2, 0), f"Unexpected confirmation mart: {conf}"

        qual = con.execute(
            "SELECT bronze_deliveries, silver_canonical_payments, silver_labels, quarantined_rows, unknown_outcomes FROM mart_data_quality"
        ).fetchone()
        assert qual == (8, 4, 3, 1, 1), f"Unexpected quality mart: {qual}"

        evals = con.execute("SELECT model_name, is_selected, cost_units FROM mart_model_evaluation_history ORDER BY cost_units").fetchall()
        assert evals == [("XGBoost", True, 3370), ("Amount rule", False, 6045)], f"Unexpected eval mart: {evals}"
        con.close()

        # Verify exported dbt build status & lineage and /console parity.
        assert len(exported["dbt models"]) == 15
        assert all(m["Status"] == "success" for m in exported["dbt models"])
        assert len(exported["dbt tests"]) >= 25
        assert all(t["Status"] == "pass" and t["Failures"] == 0 for t in exported["dbt tests"])

        os.environ["AEGIS_DBT_STATUS"] = str(status_path)
        client = TestClient(create_app(str(base / "api.db")))
        ops = client.get("/console").json()["operations"]
        assert ops["dbt models"] == exported["dbt models"]
        assert ops["dbt tests"] == exported["dbt tests"][:100]
        assert ops["dbt lineage"] == exported["dbt lineage"]

        print(
            "DBT_VERIFIED",
            json.dumps({
                "models_built": len(exported["dbt models"]),
                "tests_passed": len(exported["dbt tests"]),
                "lineage_nodes": len(exported["dbt lineage"]),
                "daily_rows": daily,
                "quality": qual,
            }),
        )


if __name__ == "__main__":
    main()
