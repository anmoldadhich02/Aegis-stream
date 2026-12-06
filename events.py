"""Canonical synthetic payment event used by the local ingestion adapter."""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field


class Transaction(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: UUID
    account_id: Annotated[str, Field(min_length=1, max_length=128, pattern=r"^\S+$")]
    occurred_at: AwareDatetime
    amount_minor: Annotated[int, Field(strict=True, gt=0, le=10**12)]
    currency: Literal["USD"]


def sample_event(sequence: int, occurred_at: datetime) -> Transaction:
    """Generate a reproducible synthetic payment without wall-clock or RNG state."""
    return Transaction(
        event_id=UUID(int=sequence + 1),
        account_id=f"synthetic-{sequence % 17}",
        occurred_at=occurred_at,
        amount_minor=100 + (sequence * 7919) % 250000,
        currency="USD",
    )
