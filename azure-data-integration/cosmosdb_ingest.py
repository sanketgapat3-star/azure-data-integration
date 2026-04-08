"""
cosmosdb_ingest.py
Event-driven ingestion pipeline → Azure Cosmos DB
Reads events from Azure Service Bus and upserts into Cosmos DB (Core API).
Author: Sanket Gapat
"""

import json
import logging
import asyncio
from azure.servicebus.aio import ServiceBusClient
from azure.cosmos.aio import CosmosClient
from azure.identity.aio import DefaultAzureCredential

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
SERVICE_BUS_NAMESPACE  = "sb-sanket-integration.servicebus.windows.net"
SERVICE_BUS_QUEUE      = "events-queue"

COSMOS_ENDPOINT        = "https://cosmos-sanket-integration.documents.azure.com:443/"
COSMOS_DATABASE        = "EventsDB"
COSMOS_CONTAINER       = "RawEvents"

BATCH_SIZE             = 100
MAX_WAIT_TIME_SEC      = 5
# ─────────────────────────────────────────────────────────────────────────────


def transform_event(raw_message: dict) -> dict:
    """Normalize and enrich event before upsert."""
    return {
        "id":           raw_message.get("event_id", raw_message.get("id")),
        "partitionKey": raw_message.get("source", "unknown"),
        "eventType":    raw_message.get("event_type", "unknown"),
        "payload":      raw_message.get("payload", {}),
        "timestamp":    raw_message.get("timestamp"),
        "source":       raw_message.get("source"),
        "version":      raw_message.get("version", "1.0"),
        "processed":    True,
    }


async def upsert_batch(container, events: list):
    """Upsert a batch of events into Cosmos DB concurrently."""
    tasks = [container.upsert_item(e) for e in events]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    success = sum(1 for r in results if not isinstance(r, Exception))
    errors  = [r for r in results if isinstance(r, Exception)]

    logger.info(f"Upserted {success}/{len(events)} events.")
    for err in errors:
        logger.error(f"Cosmos upsert error: {err}")

    return success, errors


async def process_messages():
    credential = DefaultAzureCredential()

    async with ServiceBusClient(SERVICE_BUS_NAMESPACE, credential) as sb_client, \
               CosmosClient(COSMOS_ENDPOINT, credential) as cosmos_client:

        container = cosmos_client \
            .get_database_client(COSMOS_DATABASE) \
            .get_container_client(COSMOS_CONTAINER)

        receiver = sb_client.get_queue_receiver(
            queue_name=SERVICE_BUS_QUEUE,
            max_wait_time=MAX_WAIT_TIME_SEC,
        )

        total_processed = 0
        total_errors    = 0

        async with receiver:
            while True:
                messages = await receiver.receive_messages(
                    max_message_count=BATCH_SIZE,
                    max_wait_time=MAX_WAIT_TIME_SEC,
                )
                if not messages:
                    logger.info("No messages received. Queue may be empty.")
                    break

                events = []
                for msg in messages:
                    try:
                        raw = json.loads(str(msg))
                        events.append(transform_event(raw))
                    except json.JSONDecodeError as exc:
                        logger.warning(f"Skipping malformed message: {exc}")

                success, errors = await upsert_batch(container, events)
                total_processed += success
                total_errors    += len(errors)

                # Complete successfully processed messages
                for msg in messages[:success]:
                    await receiver.complete_message(msg)

                # Dead-letter failed messages
                for msg in messages[success:]:
                    await receiver.dead_letter_message(
                        msg, reason="UpsertFailed",
                        error_description="Cosmos DB upsert failed after retry"
                    )

        logger.info(f"Pipeline complete. Processed: {total_processed}, Errors: {total_errors}")
        return total_processed, total_errors


if __name__ == "__main__":
    asyncio.run(process_messages())
