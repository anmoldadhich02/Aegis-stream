from datetime import UTC, datetime
from fastapi.testclient import TestClient
from api import create_app
from events import sample_event


def test_outcome_visibility_and_idempotence(tmp_path):
    client = TestClient(create_app(str(tmp_path / "history.db")))
    payment = sample_event(1, datetime(2026,1,1,tzinfo=UTC))
    client.post("/transactions", json=payment.model_dump(mode="json"))
    url = f"/decisions/{payment.event_id}/confirmation"
    label = dict(confirmed_at="2026-01-02T00:00:00Z", fraud=True)
    for _ in range(2):
        assert client.put(url,json=label).status_code == 200
    assert client.put(url,json=label | {"fraud":False}).status_code == 409
    history = f"/history/{payment.event_id}"
    early = client.get(history,params={"as_of":"2026-01-01T12:00:00Z"}).json()
    assert len(early["timeline"]) == 1
    later = client.get(history,params={"as_of":label["confirmed_at"]}).json()
    assert later["timeline"][-1][1] == "Confirmed fraud"
    stats = client.get("/console").json()
    assert stats["labelled"] == stats["fraud"] == stats["scored"] == 1


def test_registry_lifecycle(tmp_path):
    from rule_registry import change
    db = str(tmp_path/"promotion.db")
    client = TestClient(create_app(db))
    change(db,"usd-amount-v2")
    event = sample_event(3,datetime(2026,1,1,tzinfo=UTC)).model_copy(update={"amount_minor":120000})
    result = client.post("/transactions",json=event.model_dump(mode="json")).json()
    assert result["rule_version"]=="usd-amount-v2" and result["action"]=="allow"
    change(db,"rollback")
    assert client.get(f"/decisions/{event.event_id}/replay").json()["matches"]
    stats = client.get("/console").json()
    assert stats["operations"]["Model registry"][0]["Action"]=="Rollback"
    assert len(client.get("/console/archive",params={"before":"2026-01-02"}).json()["rows"])==1


def test_console_ml_report_adapter(tmp_path, monkeypatch):
    import json
    db = str(tmp_path / "ml_console.db")
    report_path = tmp_path / "evaluation.json"
    sample = {
        "source": "External test",
        "splits": [{"rows": 100, "fraud": 2}, {"rows": 50, "fraud": 1}, {"rows": 50, "fraud": 1}],
        "limitations": "Offline only.",
        "selected": "XGBoost",
        "metrics": {
            "XGBoost": {
                "precision": 0.5,
                "recall": 1.0,
                "f1": 0.667,
                "average_precision": 0.75,
                "roc_auc": 0.9,
                "brier": 0.02,
                "ece": 0.01,
                "matrix": [[48, 1], [0, 1]],
                "cost_units": 5,
            }
        },
    }
    report_path.write_text(json.dumps(sample))
    monkeypatch.setenv("AEGIS_ML_REPORT", str(report_path))
    client = TestClient(create_app(db))
    assert client.get("/console").json()["ml_evaluation"] == sample
    report_path.write_text("{invalid")
    assert client.get("/console").json()["ml_evaluation"] is None


def test_console_airflow_status_adapter(tmp_path, monkeypatch):
    import json
    db = str(tmp_path / "airflow_console.db")
    status_path = tmp_path / "airflow-status.json"
    sample = {
        "Airflow DAG runs": [{"DAG": "aegis_ingestion_medallion", "Run ID": "manual__1", "State": "success"}],
        "Airflow tasks": [{"DAG": "aegis_ingestion_medallion", "Task": "validate_data_quality", "State": "success", "Try": 1}],
    }
    status_path.write_text(json.dumps(sample))
    monkeypatch.setenv("AEGIS_AIRFLOW_STATUS", str(status_path))
    client = TestClient(create_app(db))
    ops = client.get("/console").json()["operations"]
    assert ops["Airflow DAG runs"] == sample["Airflow DAG runs"]
    assert ops["Airflow tasks"] == sample["Airflow tasks"]
    status_path.write_text("{bad")
    assert client.get("/console").json()["operations"]["Airflow status"][0]["Status"].startswith("Cannot read")


def test_console_dbt_status_adapter(tmp_path, monkeypatch):
    import json
    db = str(tmp_path / "dbt_console.db")
    status_path = tmp_path / "dbt-status.json"
    sample = {
        "dbt models": [{"Name": "fct_transactions", "Status": "success", "Materialization": "incremental"}],
        "dbt tests": [{"Name": "unique_fct_transactions_event_id", "Status": "pass", "Failures": 0}],
        "dbt lineage": [{"Model": "fct_transactions", "Depends on": "int_payment_outcomes"}],
    }
    status_path.write_text(json.dumps(sample))
    monkeypatch.setenv("AEGIS_DBT_STATUS", str(status_path))
    client = TestClient(create_app(db))
    ops = client.get("/console").json()["operations"]
    assert ops["dbt models"] == sample["dbt models"]
    assert ops["dbt tests"] == sample["dbt tests"]
    assert ops["dbt lineage"] == sample["dbt lineage"]
    status_path.write_text("{bad")
    assert client.get("/console").json()["operations"]["dbt status"][0]["Status"].startswith("Cannot read")


def test_console_mlflow_status_adapter(tmp_path, monkeypatch):
    import json
    db = str(tmp_path / "mlflow_console.db")
    status_path = tmp_path / "mlflow-status.json"
    sample = {
        "MLflow experiments": [{"Run ID": "abc12345", "Candidate": "XGBoost", "PR-AUC": 0.269}],
        "Model versions": [{"Model": "aegis-fraud-offline-candidate", "Version": "v2", "Aliases": "champion"}],
        "Drift measurements": [{"Max feature": "log_amount", "Max feature PSI": 0.31, "Drift alert": True, "Auto promoted": False}],
        "Promotion and rollback history": [{"Model": "aegis-fraud-offline-candidate", "Version": "2", "Action": "Rollback"}],
    }
    status_path.write_text(json.dumps(sample))
    monkeypatch.setenv("AEGIS_MLFLOW_STATUS", str(status_path))
    client = TestClient(create_app(db))
    ops = client.get("/console").json()["operations"]
    for key in sample:
        assert ops[key] == sample[key]
    status_path.write_text("{bad")
    assert client.get("/console").json()["operations"]["MLflow status"][0]["Status"].startswith("Cannot read")
