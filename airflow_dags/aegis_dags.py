"""Apache Airflow DAGs orchestrating AegisStream ingestion, backfills, and offline ML."""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from airflow_dags import tasks  # noqa: E402


DEFAULT_ARGS = {
    "owner": "aegisstream",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=2),
    "execution_timeout": timedelta(minutes=5),
}


def _cfg(context, key, env_name, default):
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    if key in conf and conf[key] is not None:
        return conf[key]
    return os.environ.get(env_name, default)


def _airflow_db_path() -> str:
    uri = os.environ.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "")
    if uri.startswith("sqlite:///"):
        return uri[len("sqlite:///"):]
    home = os.environ.get("AIRFLOW_HOME", str(Path.home() / "airflow"))
    return str(Path(home) / "airflow.db")


def _export_status(**context):
    root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
    status_path = _cfg(context, "status_path", "AEGIS_AIRFLOW_STATUS", str(Path(root) / "airflow-status.json"))
    return tasks.export_airflow_status(_airflow_db_path(), status_path)


with DAG(
    dag_id="aegis_ingestion_medallion",
    description="Land raw scenarios, audit quality, import Silver, reconcile delayed labels, and rebuild Gold.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["aegis", "ingestion", "medallion"],
) as ingestion_dag:
    def t_land(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        count = int(_cfg(context, "count", "AEGIS_SCENARIO_COUNT", 100))
        seed = int(_cfg(context, "seed", "AEGIS_SCENARIO_SEED", 7))
        return tasks.generate_and_land_bronze(root, count=count, seed=seed)

    def t_quality(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        landed = context["ti"].xcom_pull(task_ids="generate_and_land_bronze")
        as_of = _cfg(context, "as_of", "AEGIS_AS_OF", "2026-01-04T00:00:00Z")
        return tasks.validate_data_quality(landed["raw_path"], as_of, root)

    def t_silver(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        landed = context["ti"].xcom_pull(task_ids="generate_and_land_bronze")
        return tasks.bronze_to_silver_import(landed["raw_path"], root)

    def t_labels(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        landed = context["ti"].xcom_pull(task_ids="generate_and_land_bronze")
        as_of = _cfg(context, "as_of", "AEGIS_AS_OF", "2026-01-04T00:00:00Z")
        return tasks.reconcile_delayed_labels(landed["raw_path"], as_of, root)

    def t_gold(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        start_d = _cfg(context, "start_date", "AEGIS_BACKFILL_START", "2026-01-01")
        end_d = _cfg(context, "end_date", "AEGIS_BACKFILL_END", "2026-01-02")
        return tasks.silver_to_gold_backfill(root, start_d, end_d)

    land_op = PythonOperator(task_id="generate_and_land_bronze", python_callable=t_land)
    qual_op = PythonOperator(task_id="validate_data_quality", python_callable=t_quality)
    silver_op = PythonOperator(task_id="bronze_to_silver_import", python_callable=t_silver)
    labels_op = PythonOperator(task_id="reconcile_delayed_labels", python_callable=t_labels)
    gold_op = PythonOperator(task_id="silver_to_gold_backfill", python_callable=t_gold)
    status_op = PythonOperator(task_id="publish_airflow_evidence", python_callable=_export_status, trigger_rule="all_done")

    land_op >> qual_op >> silver_op >> labels_op >> gold_op >> status_op


with DAG(
    dag_id="aegis_historical_backfill",
    description="Parameterized idempotent historical label reconciliation and Gold daily backfill with recovery.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    tags=["aegis", "backfill", "recovery"],
) as backfill_dag:
    def t_prepare(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        raw_dir = Path(root) / "raw"
        files = sorted(raw_dir.glob("*.jsonl"))
        if not files:
            raise FileNotFoundError(f"No landed raw JSONL files found in {raw_dir}")
        raw_path = _cfg(context, "raw_path", "AEGIS_RAW_PATH", str(files[-1]))
        return {
            "raw_path": raw_path,
            "start_date": _cfg(context, "start_date", "AEGIS_BACKFILL_START", context.get("ds", "2026-01-01")),
            "end_date": _cfg(context, "end_date", "AEGIS_BACKFILL_END", context.get("ds", "2026-01-02")),
            "as_of": _cfg(context, "as_of", "AEGIS_AS_OF", "2026-01-04T00:00:00Z"),
        }

    def t_reconcile(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        prep = context["ti"].xcom_pull(task_ids="prepare_backfill_window")
        fail_marker = _cfg(context, "fail_marker", "AEGIS_FAIL_MARKER", "") or None
        return tasks.reconcile_delayed_labels(prep["raw_path"], prep["as_of"], root, fail_marker=fail_marker)

    def t_rebuild(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        prep = context["ti"].xcom_pull(task_ids="prepare_backfill_window")
        return tasks.silver_to_gold_backfill(root, prep["start_date"], prep["end_date"])

    def t_verify_idem(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        prep = context["ti"].xcom_pull(task_ids="prepare_backfill_window")
        return tasks.verify_backfill_idempotency(root, prep["start_date"], prep["end_date"])

    prep_op = PythonOperator(task_id="prepare_backfill_window", python_callable=t_prepare)
    rec_op = PythonOperator(task_id="reconcile_window_labels", python_callable=t_reconcile, retries=2)
    reb_op = PythonOperator(task_id="rebuild_gold_daily_metrics", python_callable=t_rebuild)
    idem_op = PythonOperator(task_id="verify_backfill_idempotency", python_callable=t_verify_idem)
    stat_op = PythonOperator(task_id="publish_airflow_evidence", python_callable=_export_status, trigger_rule="all_done")

    prep_op >> rec_op >> reb_op >> idem_op >> stat_op


with DAG(
    dag_id="aegis_ml_offline_pipeline",
    description="Verify causal ML dataset, train/evaluate offline candidates, and assess drift without auto-promotion.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["aegis", "ml", "drift"],
) as ml_dag:
    def t_verify_data(**context):
        source = _cfg(context, "source", "AEGIS_ML_SOURCE", "fixture")
        cache_dir = _cfg(context, "cache_dir", "AEGIS_ML_CACHE", "/tmp/aegis-ml-cache")
        out = tasks._run_py([
            "-c",
            (
                "import json\nfrom pathlib import Path\nfrom offline_ml.data import load, predictors, split\n"
                f"f, prov = load({source!r}, Path({cache_dir!r}))\n"
                "parts, bounds = split(f)\nx = predictors(f)\n"
                "assert x.equals(predictors(f.assign(y=0, ready=0, account=0)))\n"
                "assert x.iloc[:100].equals(predictors(f.iloc[:100]))\n"
                "print(json.dumps({'sha256': prov['sha256'], 'rows': prov['rows'], 'fraud': prov['fraud']}))\n"
            ),
        ])
        return json.loads(out.strip().splitlines()[-1])

    def t_train_eval(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        source = _cfg(context, "source", "AEGIS_ML_SOURCE", "fixture")
        cache_dir = _cfg(context, "cache_dir", "AEGIS_ML_CACHE", "/tmp/aegis-ml-cache")
        ml_out_dir = _cfg(context, "ml_out_dir", "AEGIS_ML_OUT", str(Path(root) / "ml_out"))
        return tasks.run_ml_train_and_evaluate(source, cache_dir, ml_out_dir)

    def t_drift(**context):
        root = _cfg(context, "root", "AEGIS_AIRFLOW_ROOT", "/tmp/aegis-airflow-work")
        ml_out_dir = _cfg(context, "ml_out_dir", "AEGIS_ML_OUT", str(Path(root) / "ml_out"))
        return tasks.assess_drift_and_gate(ml_out_dir, root)

    import json  # ensure available inside module scope for t_verify_data

    v_op = PythonOperator(task_id="verify_ml_inputs", python_callable=t_verify_data)
    m_op = PythonOperator(task_id="train_and_evaluate_models", python_callable=t_train_eval)
    d_op = PythonOperator(task_id="assess_drift_and_gate", python_callable=t_drift)
    s_op = PythonOperator(task_id="publish_airflow_evidence", python_callable=_export_status, trigger_rule="all_done")

    v_op >> m_op >> d_op >> s_op
