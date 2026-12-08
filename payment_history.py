"""Persist scoring measurements and point-in-time payment outcomes."""
from contextlib import closing
from datetime import UTC, datetime
from uuid import UUID
from rule_registry import LIMITS

from fastapi import HTTPException
from pydantic import AwareDatetime, BaseModel, StrictBool


class Confirmation(BaseModel):
    fraud: StrictBool
    confirmed_at: AwareDatetime


def initialize(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS scoring (
        event_id TEXT PRIMARY KEY, recorded TEXT NOT NULL, elapsed_ms REAL NOT NULL)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS confirmations (
        event_id TEXT PRIMARY KEY, confirmed TEXT NOT NULL, fraud INTEGER NOT NULL)""")


def install_history(app, connect, store=None):
    @app.put("/decisions/{event_id}/confirmation")
    def confirm(event_id: UUID, outcome: Confirmation):
        key = str(event_id)
        if store is not None:
            store.record_confirmation(key, outcome.fraud, outcome.confirmed_at)
            return outcome
        stamp = outcome.confirmed_at.astimezone(UTC).isoformat()
        with closing(connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT json_extract(payload,'$.occurred_at') FROM decisions WHERE event_id=?", (key,)).fetchone()
            if row is None:
                raise HTTPException(404, "Unknown payment")
            if outcome.confirmed_at < datetime.fromisoformat(row[0]) or outcome.confirmed_at > datetime.now(UTC):
                raise HTTPException(422, "Confirmation must fall between payment time and now")
            previous = conn.execute("SELECT confirmed,fraud FROM confirmations WHERE event_id=?", (key,)).fetchone()
            if previous and previous != (stamp, outcome.fraud):
                raise HTTPException(409, "A different confirmation already exists")
            conn.execute("INSERT OR IGNORE INTO confirmations VALUES (?,?,?)", (key,stamp,outcome.fraud))
        return outcome

    @app.get("/history/{event_id}")
    def history(event_id: UUID, as_of: AwareDatetime | None = None):
        cutoff = (as_of or datetime.now(UTC)).astimezone(UTC)
        key = str(event_id)
        if store is not None:
            result = store.get_history(key, cutoff)
            if result is None:
                raise HTTPException(404, "Payment outside replay window")
            return result
        with closing(connect()) as conn:
            row = conn.execute("""SELECT json_extract(payload,'$.account_id'),json_extract(payload,'$.occurred_at'),
                json_extract(payload,'$.amount_minor'), recorded,json_extract(decision,'$.rule_version') FROM decisions LEFT JOIN scoring USING(event_id)
                WHERE event_id=?""", (key,)).fetchone()
            if not row or datetime.fromisoformat(row[1]) > cutoff:
                raise HTTPException(404, "Payment outside replay window")
            account, occurred, amount, recorded, version = row
            count, average = conn.execute("""SELECT COUNT(*), AVG(json_extract(payload,'$.amount_minor')) FROM decisions
                WHERE json_extract(payload,'$.account_id')=? AND julianday(json_extract(payload,'$.occurred_at'))<julianday(?)""",
                (account,occurred)).fetchone()
            outcome = conn.execute("""SELECT confirmed,fraud FROM confirmations WHERE event_id=? AND confirmed<=?""",
                (key,cutoff.isoformat())).fetchone()
        timeline = [[occurred,"Payment occurred"]]
        if recorded and recorded <= cutoff.isoformat():
            timeline.append([recorded,"Decision recorded"])
        if outcome:
            timeline.append([outcome[0],"Confirmed fraud" if outcome[1] else "Confirmed legitimate"])
        return dict(timeline=sorted(timeline),prior_count=count,prior_average_minor=average,
                    feature_version="payment-amount-v1",reason_code="AMOUNT_AT_OR_ABOVE_LIMIT" if amount>=LIMITS.get(version,100000) else "BELOW_LIMIT",
                    comparison={v:"review" if amount>=limit else "allow" for v,limit in
                                LIMITS.items()})
