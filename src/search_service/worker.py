"""Run independently from the HTTP service with python -m search_service.worker."""

import asyncio
import os
from contextlib import AsyncExitStack

import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

from .events import GROUP, TOPICS, Event, Message, Project, deliver

BOOKING_STATUS = {
    "booking.created": "PENDING_PAYMENT",
    "booking.confirmed": "CONFIRMED",
    "booking.cancelled": "CANCELLED",
    "booking.expired": "EXPIRED",
}


async def projection(client: httpx.AsyncClient, index: str = "booking_state_v1") -> Project:
    path = f"/{index}"
    if (await client.head(path)).status_code == 404:
        properties = {
            key: {"type": "keyword"} for key in ("booking_id", "property_unit_id", "status")
        }
        properties["revision"] = {"type": "integer"}
        created = await client.put(
            path, json={"mappings": {"dynamic": "strict", "properties": properties}}
        )
        if (
            created.status_code != 400
            or created.json()["error"]["type"] != "resource_already_exists_exception"
        ):
            created.raise_for_status()
    (await client.head(path)).raise_for_status()

    async def upsert(event: Event) -> None:
        data = event.payload.model_dump(
            mode="json", include={"booking_id", "property_unit_id", "revision"}
        )
        data["status"] = BOOKING_STATUS[event.event_type]
        response = await client.put(
            f"{path}/_doc/{event.aggregate_id}",
            params={"version_type": "external", "version": event.payload.revision},
            json=data,
        )
        if (
            response.status_code == 409
            and response.json()["error"]["type"] == "version_conflict_engine_exception"
        ):
            return
        response.raise_for_status()

    return upsert


def client_for_store() -> httpx.AsyncClient:
    return httpx.AsyncClient(base_url=os.environ["OPENSEARCH_URL"], timeout=4)


async def consume(
    project: Project, servers: str, prefix: str = "", limit: int | None = None
) -> None:
    consumer = AIOKafkaConsumer(
        *(prefix + t for t in TOPICS),
        bootstrap_servers=servers,
        group_id=prefix + GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        isolation_level="read_committed",
    )
    producer = AIOKafkaProducer(bootstrap_servers=servers, enable_idempotence=True)

    async def publish(key: bytes, value: bytes) -> None:
        await producer.send_and_wait(prefix + GROUP + ".dlq", value, key=key)

    async with AsyncExitStack() as stack:
        stack.push_async_callback(producer.stop)
        stack.push_async_callback(consumer.stop)
        async with asyncio.timeout(30):
            await producer.start()
            await consumer.start()
        processed = 0
        while limit is None or processed < limit:
            record = await consumer.getone()
            message = Message(
                record.topic.removeprefix(prefix),
                record.partition,
                record.offset,
                record.key,
                record.value,
            )
            await deliver(message, project, publish)
            async with asyncio.timeout(10):
                await consumer.commit(
                    {TopicPartition(record.topic, record.partition): record.offset + 1}
                )
            processed += 1


async def main() -> None:
    async with client_for_store() as client:
        await consume(await projection(client), os.environ["KAFKA_BOOTSTRAP_SERVERS"])


if __name__ == "__main__":
    asyncio.run(main())
