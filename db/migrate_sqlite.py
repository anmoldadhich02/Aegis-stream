"""Idempotent migration of an existing local AegisStream SQLite database into PostgreSQL."""
import argparse
from contextlib import closing
from datetime import UTC, datetime
import json
from pathlib import Path
import sqlite3
from uuid import uuid4

from db.models import (
    BackfillRecord,
    ConfirmationRecord,
    DailyMetricRecord,
    DecisionRecord,
    ExperimentRecord,
    RuleChangeRecord,
    ScoringMetricRecord,
    TransactionRecord,
)
from db.store import SQLAlchemyStore


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def migrate_sqlite(sqlite_path: str | Path, target_url: str) -> dict:
    """Safely migrate all records from SQLite to PostgreSQL/SQLAlchemy with conflict checks."""
    src = Path(sqlite_path).resolve()
    store = SQLAlchemyStore(target_url)
    counts = {"transactions": 0, "confirmations": 0, "rule_changes": 0, "daily_metrics": 0, "experiments": 0}

    with closing(sqlite3.connect(src.as_uri() + "?mode=ro", uri=True)) as sconn:
        with store.transaction() as session:
            now = datetime.now(UTC)
            if _table_exists(sconn, "decisions"):
                pending_decisions: list[DecisionRecord] = []
                for event_id, payload_raw, dec_raw in sconn.execute(
                    "SELECT event_id, payload, decision FROM decisions ORDER BY rowid"
                ):
                    payload_obj = json.loads(payload_raw)
                    dec_obj = json.loads(dec_raw)
                    existing = session.get(TransactionRecord, event_id)
                    if existing is not None:
                        if existing.payload_json != payload_raw:
                            raise ValueError(f"Conflicting payload in target DB for event_id={event_id}")
                        continue
                    occ = datetime.fromisoformat(payload_obj["occurred_at"]).astimezone(UTC)
                    session.add(
                        TransactionRecord(
                            event_id=event_id,
                            account_id=payload_obj["account_id"],
                            occurred_at=occ,
                            amount_minor=int(payload_obj["amount_minor"]),
                            currency=payload_obj["currency"],
                            payload_json=payload_raw,
                            created_at=now,
                        )
                    )
                    pending_decisions.append(
                        DecisionRecord(
                            decision_id=str(dec_obj.get("decision_id") or uuid4()),
                            event_id=event_id,
                            action=dec_obj["action"],
                            reason=dec_obj["reason"],
                            reason_codes_json=json.dumps(dec_obj.get("reason_codes", [dec_obj["reason"]])),
                            risk_score=dec_obj.get("risk_score"),
                            serving_mode=dec_obj.get("serving_mode", "rule"),
                            rule_version=dec_obj.get("rule_version", "usd-amount-v1"),
                            feature_version=dec_obj.get("feature_version", "payment-amount-v1"),
                            feature_freshness_ms=dec_obj.get("feature_freshness_ms"),
                            fallback_used=bool(dec_obj.get("fallback_used", False)),
                            processing_latency_ms=dec_obj.get("processing_latency_ms"),
                            decided_at=now,
                            decision_json=dec_raw,
                        )
                    )
                    counts["transactions"] += 1
                session.flush()
                session.add_all(pending_decisions)
                session.flush()

            if _table_exists(sconn, "scoring"):
                for event_id, recorded_raw, elapsed_ms in sconn.execute(
                    "SELECT event_id, recorded, elapsed_ms FROM scoring"
                ):
                    if session.get(ScoringMetricRecord, event_id) is None:
                        session.add(
                            ScoringMetricRecord(
                                event_id=event_id,
                                recorded_at=datetime.fromisoformat(recorded_raw).astimezone(UTC),
                                elapsed_ms=float(elapsed_ms),
                            )
                        )

            if _table_exists(sconn, "confirmations"):
                for event_id, confirmed_raw, fraud_int in sconn.execute(
                    "SELECT event_id, confirmed, fraud FROM confirmations"
                ):
                    confirmed_dt = datetime.fromisoformat(confirmed_raw).astimezone(UTC)
                    existing_conf = session.get(ConfirmationRecord, event_id)
                    if existing_conf is not None:
                        if bool(existing_conf.fraud) != bool(fraud_int):
                            raise ValueError(f"Conflicting confirmation in target DB for event_id={event_id}")
                        continue
                    session.add(
                        ConfirmationRecord(
                            event_id=event_id,
                            confirmed_at=confirmed_dt,
                            fraud=bool(fraud_int),
                            recorded_at=now,
                        )
                    )
                    counts["confirmations"] += 1

            if _table_exists(sconn, "rule_changes"):
                existing_rc = {
                    (r.version, r.previous, r.operation, r.recorded_at.isoformat())
                    for r in session.query(RuleChangeRecord).all()
                }
                for version, prev, op, at_raw in sconn.execute(
                    "SELECT version, previous, operation, at FROM rule_changes ORDER BY rowid"
                ):
                    at_dt = datetime.fromisoformat(at_raw).astimezone(UTC)
                    sig = (version, prev, op, at_dt.isoformat())
                    if sig in existing_rc:
                        continue
                    session.add(
                        RuleChangeRecord(
                            version=version,
                            previous=prev,
                            operation=op,
                            actor="sqlite-migration",
                            reason="Migrated from SQLite",
                            recorded_at=at_dt,
                        )
                    )
                    counts["rule_changes"] += 1

            if _table_exists(sconn, "daily_metrics"):
                for day, payments, amount_minor, reviews in sconn.execute(
                    "SELECT day, payments, amount_minor, reviews FROM daily_metrics"
                ):
                    if session.get(DailyMetricRecord, day) is None:
                        session.add(
                            DailyMetricRecord(
                                day=day,
                                payments=int(payments),
                                amount_minor=int(amount_minor),
                                reviews=int(reviews),
                            )
                        )
                        counts["daily_metrics"] += 1

            if _table_exists(sconn, "backfills"):
                existing_bf = {
                    (b.start_day, b.end_day, b.finished_at.isoformat())
                    for b in session.query(BackfillRecord).all()
                }
                for start_d, end_d, fin_raw in sconn.execute("SELECT start, end, finished FROM backfills ORDER BY rowid"):
                    fin_dt = datetime.fromisoformat(fin_raw).replace(tzinfo=UTC)
                    if (start_d, end_d, fin_dt.isoformat()) not in existing_bf:
                        session.add(BackfillRecord(start_day=start_d, end_day=end_d, finished_at=fin_dt))

            if _table_exists(sconn, "experiments"):
                existing_exp = {e.result_json for e in session.query(ExperimentRecord).all()}
                for (res_json,) in sconn.execute("SELECT result FROM experiments ORDER BY rowid"):
                    if res_json not in existing_exp:
                        session.add(ExperimentRecord(result_json=res_json, created_at=now))
                        counts["experiments"] += 1
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sqlite_path", type=Path)
    parser.add_argument("postgres_url")
    args = parser.parse_args()
    print(json.dumps(migrate_sqlite(args.sqlite_path, args.postgres_url)))
