"""Local ingestion adapter and explainable baseline for synthetic USD payments."""

import os
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from time import perf_counter
from payment_history import initialize, install_history
from pathlib import Path
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import rule_registry
from events import Transaction


class Decision(BaseModel):
    event_id: UUID
    action: str
    reason: str
    rule_version: str = "usd-amount-v1"


def score_usd_amount_v1(event: Transaction) -> Decision:
    return score_version(event, "usd-amount-v1")


def score_version(event, version):
    limit = rule_registry.LIMITS[version]
    review = event.amount_minor >= limit
    return Decision(
        event_id=event.event_id,
        action="review" if review else "allow",
        rule_version=version,
        reason=f"USD amount {'at least' if review else 'below'} {limit//100}",
    )


def create_app(database: str, redis_url: str | None = None) -> FastAPI:
    app = FastAPI(title="AegisStream local ingestion")
    store = None
    if database.startswith(("postgresql", "sqlite+")):
        from db.store import SQLAlchemyStore
        store = SQLAlchemyStore(database)
    feature_store = None
    resolved_redis = redis_url if redis_url is not None else os.getenv("AEGIS_REDIS_URL")
    if resolved_redis:
        from feature_store import RedisFeatureStore
        feature_store = RedisFeatureStore(resolved_redis)

    def connect():
        conn = sqlite3.connect(database, timeout=10)
        conn.execute("""CREATE TABLE IF NOT EXISTS decisions (
            event_id TEXT PRIMARY KEY, payload TEXT NOT NULL, decision TEXT NOT NULL
        )""")
        initialize(conn)
        rule_registry.initialize(conn)
        return conn

    @app.post("/transactions", response_model=Decision)
    def ingest(event: Transaction, response: Response):
        if feature_store is not None:
            feature_store.read_features(
                event.account_id,
                event.occurred_at,
                exclude_event_id=str(event.event_id),
            )
        if store is not None:
            decision_dict, status_code = store.ingest_transaction(event, score_version)
            response.status_code = status_code
            return Decision.model_validate(decision_dict)
        utc_event = event.model_copy(update={"occurred_at": event.occurred_at.astimezone(UTC)})
        payload = utc_event.model_dump_json()
        key = str(event.event_id)
        with closing(connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            stored = conn.execute(
                "SELECT payload, decision FROM decisions WHERE event_id=?", (key,)
            ).fetchone()
            if stored:
                if stored[0] != payload:
                    raise HTTPException(409, "Event ID already belongs to another payload")
                return Decision.model_validate_json(stored[1])
            version = rule_registry.active(conn)
            start = perf_counter()
            decision = score_version(event, version)
            elapsed = (perf_counter() - start) * 1000
            conn.execute("INSERT INTO scoring VALUES (?,?,?)", (key, datetime.now(UTC).isoformat(), elapsed))
            conn.execute("INSERT INTO decisions VALUES (?, ?, ?)",
                         (key, payload, decision.model_dump_json()))
            response.status_code = 201
            return decision

    @app.get("/decisions", response_model=list[Decision])
    def recent(limit: int = Query(50, ge=1, le=200)):
        if store is not None:
            return [Decision.model_validate(d) for d in store.recent_decisions(limit)]
        with closing(connect()) as conn:
            rows = conn.execute("SELECT decision FROM decisions ORDER BY rowid DESC LIMIT ?", (limit,))
            return [Decision.model_validate_json(row[0]) for row in rows]

    @app.get("/decisions/{event_id}/replay")
    def replay(event_id: UUID):
        if store is not None:
            row = store.get_decision_pair(str(event_id))
        else:
            with closing(connect()) as conn:
                row = conn.execute(
                    "SELECT payload, decision FROM decisions WHERE event_id=?", (str(event_id),)
                ).fetchone()
        if row is None:
            raise HTTPException(404, "Decision not found")
        original = Decision.model_validate_json(row[1])
        if original.rule_version not in rule_registry.LIMITS:
            raise HTTPException(409, "Historical rule version is unavailable")
        reproduced = score_version(Transaction.model_validate_json(row[0]), original.rule_version)
        return {"original": original, "reproduced": reproduced, "matches": original == reproduced}

    @app.get("/decisions/{event_id}/counterfactual")
    def counterfactual(event_id: UUID, threshold_minor: int = Query(ge=1, le=10**12)):
        if store is not None:
            row = store.get_decision_pair(str(event_id))
        else:
            with closing(connect()) as conn:
                row = conn.execute(
                    "SELECT payload, decision FROM decisions WHERE event_id=?", (str(event_id),)
                ).fetchone()
        if row is None:
            raise HTTPException(404, "Decision not found")
        payment = Transaction.model_validate_json(row[0])
        original = Decision.model_validate_json(row[1])
        action = "review" if payment.amount_minor >= threshold_minor else "allow"
        return {"original": original, "hypothetical_action": action,
                "threshold_minor": threshold_minor, "changed": action != original.action}

    @app.get("/features/{account_id}")
    def account_features(account_id: str, as_of: datetime | None = None):
        if feature_store is None:
            return {"status": "disabled", "account_id": account_id, "fallback_used": True}
        stamp = as_of.astimezone(UTC) if as_of is not None else datetime.now(UTC)
        return feature_store.read_features(account_id, stamp).to_dict()

    install_history(app, connect, store=store)
    from console_api import install_console
    install_console(app, connect, score_usd_amount_v1, store=store, feature_store=feature_store)

    dashboard = Path(__file__).parent / "dashboard" / "dist"
    if dashboard.is_dir():
        app.mount("/", StaticFiles(directory=dashboard, html=True), name="dashboard")
    return app


app = create_app(os.getenv("AEGIS_DB_URL") or os.getenv("AEGIS_DB", "aegis.sqlite3"))
