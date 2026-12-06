from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from events import Transaction, sample_event


def test_reproducible_wire_round_trip():
    moment = datetime(2026, 1, 1, tzinfo=UTC)
    event = sample_event(7, moment)
    assert event == sample_event(7, moment)
    assert event != sample_event(8, moment)
    assert Transaction.model_validate_json(event.model_dump_json()) == event


@pytest.mark.parametrize("change", [
    {"amount_minor": 0}, {"amount_minor": True}, {"amount_minor": 1.5},
    {"occurred_at": "2026-01-01T00:00:00"}, {"currency": "XYZ"},
    {"account_id": " "}, {"unexpected": 1},
])
def test_invalid_input(change):
    event = sample_event(0, datetime(2026, 1, 1, tzinfo=UTC))
    with pytest.raises(ValidationError):
        Transaction.model_validate(event.model_dump() | change)
