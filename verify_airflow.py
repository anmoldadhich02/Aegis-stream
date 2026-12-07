"""Live acceptance test for C1 Apache Airflow DAGs, retries/recovery, backfills, and telemetry export."""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory


REPO_ROOT = Path(__file__).resolve().parent


def _run_airflow(cmd: list[str], env: dict[str, str], timeout: int = 300) -> str:
    airflow_bin = str(Path(sys.executable).with_name("airflow"))
    proc = subprocess.run(
        [airflow_bin, *cmd],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"Airflow command failed ({proc.returncode}): {' '.join(cmd)}\n"
            f"STDOUT:\n{proc.stdout[-2000:]}\nSTDERR:\n{proc.stderr[-2000:]}"
        )
    return proc.stdout


def main():
    with TemporaryDirectory() as tmp:
        base = Path(tmp)
        airflow_home = base / "airflow_home"
        work_root = base / "work"
        airflow_home.mkdir(parents=True)
        work_root.mkdir(parents=True)
        airflow_db = airflow_home / "airflow.db"
        status_path = work_root / "airflow-status.json"
        fail_marker = work_root / "inject_failure.flag"
        fail_marker.write_text("fail_once", encoding="utf-8")

        aegis_python = os.environ.get("AEGIS_PYTHON")
        if not aegis_python:
            candidate = REPO_ROOT / ".venv" / "bin" / "python"
            aegis_python = str(candidate if candidate.exists() else sys.executable)

        env = os.environ.copy()
        venv_bin = str(Path(sys.executable).parent)
        env.update({
            "PATH": f"{venv_bin}:{env.get('PATH', '')}",
            "AIRFLOW_HOME": str(airflow_home),
            "AIRFLOW__CORE__DAGS_FOLDER": str(REPO_ROOT / "airflow_dags"),
            "AIRFLOW__CORE__EXECUTOR": "SequentialExecutor",
            "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
            "AIRFLOW__CORE__UNIT_TEST_MODE": "False",
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{airflow_db}",
            "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "False",
            "PYTHONPATH": str(REPO_ROOT),
            "AEGIS_PYTHON": aegis_python,
            "AEGIS_AIRFLOW_ROOT": str(work_root),
            "AEGIS_AIRFLOW_STATUS": str(status_path),
            "AEGIS_BACKFILL_START": "2026-01-01",
            "AEGIS_BACKFILL_END": "2026-01-02",
        })

        # 1. Initialize real Airflow metadata database and verify DagBag has zero import errors.
        _run_airflow(["db", "migrate"], env)
        from airflow.models import DagBag
        os.environ.update(env)
        bag = DagBag(dag_folder=str(REPO_ROOT / "airflow_dags"), include_examples=False)
        assert not bag.import_errors, f"Airflow DAG import errors: {bag.import_errors}"
        assert {"aegis_ingestion_medallion", "aegis_historical_backfill", "aegis_ml_offline_pipeline"} <= set(bag.dags)

        # 2. Execute ingestion + quality + silver + immature cutoff (2026-01-02 -> 0 confirmations).
        ing_conf = json.dumps({
            "root": str(work_root),
            "count": 100,
            "seed": 7,
            "as_of": "2026-01-02T00:00:00Z",
            "start_date": "2026-01-01",
            "end_date": "2026-01-02",
            "status_path": str(status_path),
        })
        _run_airflow(
            ["dags", "test", "aegis_ingestion_medallion", "2026-01-01T00:00:00+00:00", "--conf", ing_conf],
            env,
        )
        with closing(sqlite3.connect(work_root / "silver.db")) as sconn:
            assert sconn.execute("SELECT COUNT(*) FROM payments").fetchone()[0] == 94
            assert sconn.execute("SELECT COUNT(*) FROM rejected").fetchone()[0] == 7
        with closing(sqlite3.connect(work_root / "api.db")) as aconn:
            original_decisions = aconn.execute("SELECT event_id, decision FROM decisions ORDER BY event_id").fetchall()
            assert len(original_decisions) == 94
            assert aconn.execute("SELECT COUNT(*) FROM confirmations").fetchone()[0] == 0
            early_daily = aconn.execute("SELECT day, payments, amount_minor, reviews FROM daily_metrics ORDER BY day").fetchall()
            assert len(early_daily) >= 1 and sum(r[1] for r in early_daily) == 94

        # 3. Execute real Airflow backfill with injected transient failure -> automatic retry recovery.
        bf_env = env | {
            "AEGIS_AS_OF": "2026-01-04T00:00:00Z",
            "AEGIS_FAIL_MARKER": str(fail_marker),
        }
        _run_airflow(
            [
                "dags",
                "backfill",
                "aegis_historical_backfill",
                "--start-date",
                "2026-01-01",
                "--end-date",
                "2026-01-01",
                "--reset-dagruns",
                "--yes",
            ],
            bf_env,
        )
        assert not fail_marker.exists(), "Injected failure marker should have been consumed on attempt 1"
        with closing(sqlite3.connect(airflow_db)) as afconn:
            ti_row = afconn.execute(
                """SELECT state, try_number FROM task_instance
                   WHERE dag_id='aegis_historical_backfill' AND task_id='reconcile_window_labels'
                   ORDER BY start_date DESC LIMIT 1"""
            ).fetchone()
            assert ti_row is not None and ti_row[0] == "success" and ti_row[1] >= 2, f"Expected retry recovery, got {ti_row}"

        with closing(sqlite3.connect(work_root / "api.db")) as aconn:
            assert aconn.execute("SELECT COUNT(*) FROM confirmations").fetchone()[0] == 94
            assert aconn.execute("SELECT event_id, decision FROM decisions ORDER BY event_id").fetchall() == original_decisions
            after_bf_daily = aconn.execute("SELECT day, payments, amount_minor, reviews FROM daily_metrics ORDER BY day").fetchall()
            assert after_bf_daily == early_daily

        # 4. Repeat backfill idempotently and verify identical canonical Gold and confirmation state.
        clean_bf_env = env | {"AEGIS_AS_OF": "2026-01-04T00:00:00Z"}
        _run_airflow(
            [
                "dags",
                "backfill",
                "aegis_historical_backfill",
                "--start-date",
                "2026-01-01",
                "--end-date",
                "2026-01-01",
                "--reset-dagruns",
                "--yes",
            ],
            clean_bf_env,
        )
        with closing(sqlite3.connect(work_root / "api.db")) as aconn:
            assert aconn.execute("SELECT COUNT(*) FROM confirmations").fetchone()[0] == 94
            assert aconn.execute("SELECT day, payments, amount_minor, reviews FROM daily_metrics ORDER BY day").fetchall() == after_bf_daily

        # 5. Execute offline ML + drift assessment DAG and verify no auto-promotion.
        ml_out = work_root / "ml_out"
        ml_conf = json.dumps({
            "root": str(work_root),
            "source": "fixture",
            "cache_dir": str(work_root / "ml_cache"),
            "ml_out_dir": str(ml_out),
            "status_path": str(status_path),
        })
        _run_airflow(
            ["dags", "test", "aegis_ml_offline_pipeline", "2026-01-04T00:00:00+00:00", "--conf", ml_conf],
            env,
        )
        drift_status = json.loads((work_root / "reports" / "drift_status.json").read_text(encoding="utf-8"))
        assert drift_status["promotion_approved"] is False
        assert (ml_out / "evaluation.json").is_file() and (ml_out / "MODEL_CARD.md").is_file()

        # 6. Verify real exported Airflow status JSON & /console API integration.
        exported = json.loads(status_path.read_text(encoding="utf-8"))
        assert len(exported["Airflow DAG runs"]) >= 3
        assert any(t["Task"] == "reconcile_window_labels" and t["Try"] >= 2 for t in exported["Airflow tasks"])

        check_console = (
            "import json, os\n"
            "from fastapi.testclient import TestClient\n"
            "from api import create_app\n"
            f"os.environ['AEGIS_AIRFLOW_STATUS'] = {str(status_path)!r}\n"
            f"c = TestClient(create_app({str(work_root / 'api.db')!r}))\n"
            "ops = c.get('/console').json()['operations']\n"
            f"assert ops['Airflow DAG runs'] == json.loads(open({str(status_path)!r}).read())['Airflow DAG runs'][:100]\n"
        )
        proc = subprocess.run([aegis_python, "-c", check_console], cwd=str(REPO_ROOT), capture_output=True, text=True)
        if proc.returncode != 0:
            raise RuntimeError(f"Console parity check failed:\n{proc.stderr}")

        print(
            "AIRFLOW_VERIFIED",
            json.dumps({
                "dags": sorted(bag.dags.keys()),
                "dag_runs_recorded": len(exported["Airflow DAG runs"]),
                "task_instances_recorded": len(exported["Airflow tasks"]),
                "retry_recovery_try_number": ti_row[1],
                "silver_payments": 94,
                "confirmations_after_maturity": 94,
                "drift_alert": drift_status["drift_alert"],
                "promotion_approved": drift_status["promotion_approved"],
            }),
        )


if __name__ == "__main__":
    main()
