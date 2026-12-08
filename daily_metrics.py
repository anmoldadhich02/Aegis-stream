"""Rebuild daily USD decision metrics from the local canonical event store."""
import argparse
import sqlite3
from contextlib import closing
from datetime import date


def rebuild(database, start: date, end: date):
    """Replace the inclusive UTC date range atomically, including late arrivals."""
    if start > end:
        raise ValueError("start must be on or before end")
    if isinstance(database, str) and database.startswith(("postgresql", "sqlite+")):
        from db.store import SQLAlchemyStore
        return SQLAlchemyStore(database).rebuild_daily_metrics(start, end)
    with closing(sqlite3.connect(database, timeout=10)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("""CREATE TABLE IF NOT EXISTS daily_metrics (
            day TEXT PRIMARY KEY, payments INTEGER NOT NULL,
            amount_minor INTEGER NOT NULL, reviews INTEGER NOT NULL
        )""")
        bounds = (start.isoformat(), end.isoformat())
        conn.execute("DELETE FROM daily_metrics WHERE day BETWEEN ? AND ?", bounds)
        conn.execute("""
            INSERT INTO daily_metrics (day, payments, amount_minor, reviews)
            SELECT date(json_extract(payload, '$.occurred_at')) AS event_day,
                   COUNT(*), SUM(json_extract(payload, '$.amount_minor')),
                   SUM(json_extract(decision, '$.action') = 'review')
            FROM decisions
            WHERE date(json_extract(payload, '$.occurred_at')) BETWEEN ? AND ?
            GROUP BY event_day
        """, bounds)
        conn.execute("CREATE TABLE IF NOT EXISTS backfills (start TEXT,end TEXT,finished TEXT)")
        conn.execute("INSERT INTO backfills VALUES (?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now'))",bounds)
        return conn.execute("""
            SELECT day, payments, amount_minor, reviews FROM daily_metrics
            WHERE day BETWEEN ? AND ? ORDER BY day
        """, bounds).fetchall()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database")
    parser.add_argument("start", type=date.fromisoformat)
    parser.add_argument("end", type=date.fromisoformat)
    args = parser.parse_args()
    for row in rebuild(args.database, args.start, args.end):
        print(*row, sep="\t")
