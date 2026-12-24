"""Validated v1 events and at-least-once delivery policy."""

import asyncio
import json
import logging
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

import httpx
from pydantic import BaseModel, Field, StrictInt

from .currency import Currency

GROUP = "ps.search.v1"
TOPICS = ("ps.booking.v1",)


class Booking(BaseModel):
    booking_id: UUID
    property_unit_id: UUID
    customer_user_id: UUID
    revision: StrictInt
    payment_id: UUID | None = None
    amount_minor: StrictInt | None = Field(default=None, gt=0, le=9007199254740991)
    currency: Currency | None = None
    expires_at: str | None = Field(
        default=None, pattern=r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z$"
    )

    def validate_transition(self, kind: str) -> None:
        # Legacy creation and cancellation had no payment context.
        saga_fields = {"amount_minor", "currency", "expires_at", "payment_id"}
        present = self.model_fields_set & saga_fields
        if not present and (kind, self.revision) in {
            ("booking.created", 1),
            ("booking.cancelled", 2),
        }:
            return
        if self.payment_id is None:
            raise ValueError("missing saga payment ID")
        if kind == "booking.created":
            if (
                self.revision != 1
                or self.amount_minor is None
                or self.currency is None
                or self.expires_at is None
            ):
                raise ValueError("incomplete booking creation")
            datetime.fromisoformat(self.expires_at)
            return
        revisions = {
            "booking.confirmed": (2,),
            "booking.expired": (2,),
            "booking.cancelled": (2, 3),
        }
        if self.revision not in revisions.get(kind, ()):
            raise ValueError("invalid booking transition")


class Event(BaseModel):
    event_id: UUID
    event_type: str
    event_version: StrictInt
    occurred_at: str = Field(pattern=r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|\+00:00)$")
    producer: str
    aggregate_type: str
    aggregate_id: UUID
    correlation_id: UUID
    causation_id: UUID | None = None
    payload: Booking


@dataclass(frozen=True)
class Message:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None


def decode(message: Message) -> Event:
    event = Event.model_validate_json(message.value or b"")
    datetime.fromisoformat(event.occurred_at)
    payload = event.payload
    domain = "booking"
    identifier = payload.booking_id
    payload.validate_transition(event.event_type)
    if (
        event.event_version != 1
        or event.aggregate_type != domain
        or event.producer != f"{domain}-service"
        or event.aggregate_id != identifier
        or event.correlation_id != payload.booking_id
        or message.topic != f"ps.{domain}.v1"
        or message.key != str(identifier).encode()
    ):
        raise ValueError("invalid envelope")
    return event


type Project = Callable[[Event], Awaitable[None]]
type Publish = Callable[[bytes, bytes], Awaitable[None]]


async def deliver(message: Message, project: Project, publish: Publish) -> None:
    """Return only after a durable projection or broker-confirmed dead letter."""
    reason = "invalid_event"
    try:
        event = decode(message)
    except ValueError:
        pass
    else:
        reason = "store_unavailable"
        for attempt in range(3):
            try:
                async with asyncio.timeout(8):
                    await project(event)
                return
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code < 500 and exc.response.status_code not in (408, 429):
                    reason = "store_rejected"
                    break
            except (TimeoutError, httpx.TransportError):
                pass
            if attempt < 2:
                logging.warning(
                    "retry topic=%s offset=%d attempt=%d",
                    message.topic,
                    message.offset,
                    attempt + 1,
                )
                await asyncio.sleep(random.uniform(0.1, 0.2) * 2**attempt)
    source = f"{message.topic}:{message.partition}:{message.offset}"
    logging.error("dead-letter source=%s reason=%s", source, reason)
    async with asyncio.timeout(15):
        await publish(source.encode(), json.dumps({"source": source, "reason": reason}).encode())
