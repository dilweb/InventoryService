from __future__ import annotations

import logging
import random
from typing import Any
from uuid import uuid4

from inventoryservice.kafka.consumer import InventoryCommandConsumer
from inventoryservice.kafka.producer import OrderEventsProducer
from inventoryservice.models import (
    InventoryReleaseCommand,
    InventoryReserveCommand,
    InventoryReserveFailed,
    InventoryReserved,
)

logger = logging.getLogger(__name__)


class InventoryReservationService:
    def __init__(
        self,
        *,
        consumer: InventoryCommandConsumer,
        producer: OrderEventsProducer,
        success_rate: float = 0.8,
    ) -> None:
        self._consumer = consumer
        self._producer = producer
        self._success_rate = success_rate
        self._rng = random.Random()

    async def start(self) -> None:
        await self._producer.start()
        await self._consumer.start()
        logger.info("Inventory reservation service started")

    async def stop(self) -> None:
        await self._consumer.stop()
        await self._producer.stop()
        logger.info("Inventory reservation service stopped")

    async def run(self) -> None:
        await self._consumer.consume(self._handle_command)

    async def _handle_command(self, payload: dict[str, Any]) -> None:
        event_type = payload.get("event_type")
        if event_type == "inventory.reserve":
            command = InventoryReserveCommand.model_validate(payload)
            await self._process_reservation(command)
        elif event_type == "inventory.reservation-cancelled":
            release = InventoryReleaseCommand.model_validate(payload)
            self._process_release(release)
        else:
            logger.debug("Unsupported inventory command %s", event_type)

    async def _process_reservation(self, command: InventoryReserveCommand) -> None:
        correlation_id = command.message_id
        if self._reserve_succeeds():
            event = InventoryReserved(
                order_id=command.order_id,
                saga_id=command.saga_id,
                message_id=uuid4(),
                correlation_id=correlation_id,
            )
            published = await self._producer.publish_event(event.model_dump(mode="json"))
            if published:
                logger.info("Inventory reserved for order %s", command.order_id)
            return

        reason = "not_enough_stock"
        event = InventoryReserveFailed(
            order_id=command.order_id,
            saga_id=command.saga_id,
            message_id=uuid4(),
            correlation_id=correlation_id,
            reason=reason,
        )
        published = await self._producer.publish_event(event.model_dump(mode="json"))
        if published:
            logger.info(
                "Inventory reservation failed for order %s: %s",
                command.order_id,
                reason,
            )

    def _process_release(self, command: InventoryReleaseCommand) -> None:
        logger.info(
            "Dropping reservation for order %s (reason=%s)",
            command.order_id,
            command.reason,
        )

    def _reserve_succeeds(self) -> bool:
        if self._success_rate <= 0:
            return False
        if self._success_rate >= 1:
            return True
        return self._rng.random() < self._success_rate
