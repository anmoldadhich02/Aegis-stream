"""Record local serving rule promotions and rollbacks transactionally."""
import argparse
import sqlite3
from contextlib import closing
from datetime import UTC, datetime

LIMITS = {"usd-amount-v1":100000,"usd-amount-v2":150000}


def initialize(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS rule_changes (
        version TEXT NOT NULL, previous TEXT NOT NULL, operation TEXT NOT NULL, at TEXT NOT NULL)""")


def active(conn):
    row = conn.execute("SELECT version FROM rule_changes ORDER BY rowid DESC LIMIT 1").fetchone()
    return row[0] if row else "usd-amount-v1"


def change(database, version):
    if database.startswith(("postgresql", "sqlite+")):
        from db.store import SQLAlchemyStore
        SQLAlchemyStore(database).change_rule(version)
        return
    with closing(sqlite3.connect(database,timeout=10)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        initialize(conn)
        current = active(conn)
        operation = "Promotion"
        if version == "rollback":
            row = conn.execute("SELECT previous FROM rule_changes ORDER BY rowid DESC LIMIT 1").fetchone()
            if not row:
                raise ValueError("No previous version")
            version, operation = row[0], "Rollback"
        if version not in LIMITS or version == current:
            raise ValueError("Choose a different registered version")
        conn.execute("INSERT INTO rule_changes VALUES (?,?,?,?)",
                     (version,current,operation,datetime.now(UTC).isoformat()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database")
    parser.add_argument("version",choices=[*LIMITS,"rollback"])
    args = parser.parse_args()
    change(args.database,args.version)
