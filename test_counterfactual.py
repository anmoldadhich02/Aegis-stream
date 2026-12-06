from datetime import UTC, datetime
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest import TestCase

from fastapi.testclient import TestClient

from api import create_app
from events import sample_event


class ThresholdTest(TestCase):
    def test_hypothetical_boundary_and_history(self):
        with TemporaryDirectory() as directory:
            client = TestClient(create_app(str(Path(directory) / "db")))
            event = sample_event(0, datetime(2026, 1, 1, tzinfo=UTC))
            url = f"/decisions/{event.event_id}/counterfactual"
            self.assertEqual(client.get(url, params={"threshold_minor": 100}).status_code, 404)
            original = client.post("/transactions", json=event.model_dump(mode="json")).json()
            for threshold, action in [(99, "review"), (100, "review"), (101, "allow")]:
                result = client.get(url, params={"threshold_minor": threshold}).json()
                self.assertEqual(result["hypothetical_action"], action)
                self.assertEqual(result["changed"], action != original["action"])
                self.assertEqual(result["original"], original)
            self.assertEqual(client.get(url, params={"threshold_minor": 0}).status_code, 422)
            self.assertEqual(client.get("/decisions").json(), [original])
