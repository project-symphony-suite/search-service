import asyncio
import json
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import httpx
import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from search_service import worker
from search_service.events import GROUP, TOPICS, Message, decode, deliver

BOOKING = str(uuid4())
PAYMENT = str(uuid4())


def sample(kind: str = "booking.created") -> Message:
    domain = kind.split(".")[0]
    identifier = BOOKING if domain == "booking" else PAYMENT
    payload: dict[str, object] = {"booking_id": BOOKING, "customer_user_id": str(uuid4())}
    if domain == "booking":
        payload.update(
            property_unit_id=str(uuid4()), revision=2 if kind == "booking.cancelled" else 1
        )
    else:
        payload.update(payment_id=PAYMENT, amount_minor=100, currency="USD")
    body = {
        "event_id": str(uuid4()),
        "event_version": 1,
        "event_type": kind,
        "occurred_at": "2026-12-22T00:00:00Z",
        "producer": domain + "-service",
        "aggregate_id": identifier,
        "aggregate_type": domain,
        "correlation_id": BOOKING,
        "payload": payload,
        "extra": True,
    }
    return Message(f"ps.{domain}.v1", 0, 0, identifier.encode(), json.dumps(body).encode())


def test_retries() -> None:
    project = AsyncMock(side_effect=[httpx.ReadTimeout("test"), None])
    publish = AsyncMock()
    asyncio.run(deliver(sample(), project, publish))
    assert project.await_count == 2
    publish.assert_not_awaited()
    project = AsyncMock(side_effect=httpx.ConnectError("test"))
    asyncio.run(deliver(sample(), project, publish))
    assert project.await_count == 3
    publish.assert_awaited_once()
    assert publish.await_args is not None
    assert b"store_unavailable" in publish.await_args.args[1]


def test_invalid_message() -> None:
    with pytest.raises(ValueError):
        decode(sample("booking.unknown"))
    valid = sample()
    with pytest.raises(ValueError):
        decode(Message(valid.topic, 0, 0, b"wrong", valid.value))
    project = AsyncMock()
    publish = AsyncMock()
    asyncio.run(deliver(Message(valid.topic, 0, 0, None, b"malformed"), project, publish))
    project.assert_not_awaited()
    publish.assert_awaited_once()


@pytest.mark.parametrize("failed", [True, False])
def test_dead_letter_commit(failed: bool) -> None:
    consumer = AsyncMock()
    producer = AsyncMock()
    consumer.getone.return_value = SimpleNamespace(
        topic=TOPICS[0], partition=1, offset=12, key=None, value=None
    )
    with (
        patch.object(worker, "AIOKafkaConsumer", return_value=consumer),
        patch.object(worker, "AIOKafkaProducer", return_value=producer),
    ):
        if failed:
            producer.send_and_wait.side_effect = TimeoutError
            with pytest.raises(TimeoutError):
                asyncio.run(worker.consume(AsyncMock(), "fake", limit=1))
            consumer.commit.assert_not_awaited()
        else:
            asyncio.run(worker.consume(AsyncMock(), "fake", limit=1))
            consumer.commit.assert_awaited_once_with({TopicPartition(TOPICS[0], 1): 13})
        producer.send_and_wait.assert_awaited_once()
        consumer.stop.assert_awaited_once()


def test_projection() -> None:
    async def exercise() -> None:
        def handle(request: httpx.Request) -> httpx.Response:
            if request.method == "PUT":
                assert b"customer_user_id" not in request.content
                assert request.url.params["version"] == "2"
                return httpx.Response(
                    409, json={"error": {"type": "version_conflict_engine_exception"}}
                )
            return httpx.Response(200)

        async with httpx.AsyncClient(
            base_url="http://store", transport=httpx.MockTransport(handle)
        ) as client:
            project = await worker.projection(client)
            await project(decode(sample("booking.cancelled")))

    asyncio.run(exercise())


@pytest.mark.integration
def test_kafka() -> None:
    asyncio.run(live())


async def live() -> None:
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    prefix = "test." + uuid4().hex + "."
    topics = [prefix + t for t in (*TOPICS, GROUP + ".dlq")]
    admin = AIOKafkaAdminClient(bootstrap_servers=servers)
    producer = AIOKafkaProducer(bootstrap_servers=servers, enable_idempotence=True)
    reader = AIOKafkaConsumer(
        topics[-1],
        bootstrap_servers=servers,
        group_id=None,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    async with asyncio.timeout(90), worker.client_for_store() as client:
        index = "test_" + uuid4().hex
        await admin.start()
        try:
            await admin.create_topics([NewTopic(t, 1, 1) for t in topics])
            await producer.start()
            project = await worker.projection(client, index)
            valid = sample("booking.cancelled")
            events = [valid, valid, sample()]
            for event in events:
                assert event.value and event.key
                await producer.send_and_wait(prefix + event.topic, event.value, key=event.key)
            await producer.send_and_wait(topics[0], b"poison", key=b"bad")
            await worker.consume(project, servers, prefix, limit=4)
            await reader.start()
            dlq = await reader.getone()
            assert dlq.value and json.loads(dlq.value)["reason"] == "invalid_event"
            response = await client.get(f"/{index}/_doc/{BOOKING}")
            assert response.json()["_source"]["status"] == "CANCELLED"
        finally:
            await reader.stop()
            await producer.stop()
            await admin.delete_topics(topics)
            await admin.close()
            await client.delete(f"/{index}")
