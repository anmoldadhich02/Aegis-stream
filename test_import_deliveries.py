import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from events import sample_event
from import_deliveries import ingest
from land_raw import land


class ImportTest(TestCase):
    def test_replay_conflict_and_failed_batch(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            db = base / "silver.db"
            source = base / "input"
            event = sample_event(1, datetime(2026, 1, 1, tzinfo=UTC))
            def envelope(payment):
                return json.dumps(dict(synthetic=True, kind="payment", data=payment.model_dump_json()))
            source.write_text("\n".join([envelope(event), envelope(event), "{",
                                        envelope(event.model_copy(update={"amount_minor": 1}))]))
            raw = land(source, base / "raw")
            ingest(raw, db)
            ingest(raw, db)
            bad = base / "wrong.jsonl"
            bad.write_text(envelope(sample_event(2, event.occurred_at)))
            with self.assertRaisesRegex(ValueError, "checksum"):
                ingest(bad, db)
            with sqlite3.connect(db) as conn:
                self.assertEqual(conn.execute("SELECT digest,line FROM payments").fetchall(), [(raw.stem, 1)])
                self.assertEqual(conn.execute("SELECT line FROM rejected ORDER BY line").fetchall(), [(3,), (4,)])
                self.assertEqual(conn.execute("SELECT digest FROM imports").fetchall(), [(raw.stem,)])
