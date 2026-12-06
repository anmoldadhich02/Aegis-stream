"""Import a landed scenario into local SQLite with atomic per-file checkpoints."""
import argparse
import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import UTC
from pathlib import Path

from pydantic import ValidationError

from events import Transaction


def ingest(source: Path, database: Path):
    with source.open("rb") as raw, closing(sqlite3.connect(database, timeout=30)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("CREATE TABLE IF NOT EXISTS imports (digest TEXT PRIMARY KEY)")
        conn.execute("""CREATE TABLE IF NOT EXISTS payments
                     (event_id TEXT PRIMARY KEY, payload TEXT NOT NULL, digest TEXT, line INTEGER)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS rejected
                     (digest TEXT, line INTEGER, reason TEXT, PRIMARY KEY(digest,line))""")
        digest = source.stem
        if conn.execute("SELECT 1 FROM imports WHERE digest=?", (digest,)).fetchone():
            if hashlib.file_digest(raw, "sha256").hexdigest() != digest:
                raise ValueError("Source checksum mismatch")
            return
        checksum = hashlib.sha256()
        for number, line in enumerate(raw, 1):
            checksum.update(line)
            try:
                row = json.loads(line)
                if not isinstance(row, dict) or row.get("synthetic") is not True:
                    raise ValueError("invalid envelope")
                if row.get("kind") == "confirmation":
                    continue
                if row.get("kind") != "payment":
                    raise ValueError("unknown kind")
                event = Transaction.model_validate_json(row["data"])
                payload = event.model_copy(update={"occurred_at": event.occurred_at.astimezone(UTC)}).model_dump_json()
                key = str(event.event_id)
                inserted = conn.execute("INSERT OR IGNORE INTO payments VALUES (?,?,?,?)",
                                        (key, payload, digest, number))
                if not inserted.rowcount:
                    existing = conn.execute("SELECT payload FROM payments WHERE event_id=?", (key,)).fetchone()
                    if existing[0] != payload:
                        raise ValueError("conflicting event ID")
            except (ValueError, KeyError, TypeError) as exc:
                reason = "invalid payment" if isinstance(exc, ValidationError) else type(exc).__name__ + ": " + str(exc)[:120]
                conn.execute("INSERT INTO rejected VALUES (?,?,?)", (digest, number, reason))
        if checksum.hexdigest() != digest:
            raise ValueError("Source checksum mismatch")
        conn.execute("INSERT INTO imports VALUES (?)", (digest,))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("database", type=Path)
    args = parser.parse_args()
    ingest(args.source, args.database)
