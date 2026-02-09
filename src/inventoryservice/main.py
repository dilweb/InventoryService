from __future__ import annotations

import asyncio
import logging
import signal
from contextlib import suppress

from inventoryservice.config import kafka_settings, service_settings
from inventoryservice.kafka.consumer import InventoryCommandConsumer
from inventoryservice.kafka.producer import OrderEventsProducer
from inventoryservice.service import InventoryReservationService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)


async def main() -> None:
    consumer = InventoryCommandConsumer(
        bootstrap_servers=kafka_settings.bootstrap_servers,
        topic=kafka_settings.inventory_commands_topic,
        group_id=kafka_settings.inventory_consumer_group,
    )
    producer = OrderEventsProducer(
        bootstrap_servers=kafka_settings.bootstrap_servers,
        topic=kafka_settings.orders_topic,
        client_id="inventory-service",
    )
    service = InventoryReservationService(
        consumer=consumer,
        producer=producer,
        success_rate=service_settings.reservation_success_rate,
    )

    await service.start()
    logger.info(
        "Inventory Service ready (success_rate=%.0f%%)",
        service_settings.reservation_success_rate * 100,
    )

    stop_event = asyncio.Event()

    def _stop(*_: object) -> None:
        logger.info("Shutdown signal received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _stop)

    run_task = asyncio.create_task(service.run())
    await stop_event.wait()

    run_task.cancel()
    with suppress(asyncio.CancelledError):
        await run_task

    await service.stop()
    logger.info("Inventory Service stopped")


if __name__ == "__main__":
    asyncio.run(main())
