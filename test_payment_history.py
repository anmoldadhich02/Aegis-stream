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
