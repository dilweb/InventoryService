from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

logger = logging.getLogger(__name__)


class OrderEventsProducer:
    def __init__(
        self,
        *,
        bootstrap_servers: str,
        topic: str,
        client_id: str = "inventory-service",
    ) -> None:
        self._topic = topic
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            client_id=client_id,
            enable_idempotence=True,
            acks="all",
        )
        self._started = False
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._lock:
            if self._started:
                return
            await self._producer.start()
            self._started = True
            logger.info("Order events producer started (topic=%s)", self._topic)

    async def stop(self) -> None:
        async with self._lock:
            if not self._started:
                return
            await self._producer.stop()
            self._started = False
            logger.info("Order events producer stopped")

    async def publish_event(self, event: dict[str, Any]) -> bool:
        if not self._started:
            raise RuntimeError("Order events producer is not started")
        try:
            await self._producer.send_and_wait(
                topic=self._topic,
                key=str(event.get("order_id", "")).encode("utf-8"),
                value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
            )
            logger.debug(
                "Published inventory event order_id=%s message_id=%s",
                event.get("order_id"),
                event.get("message_id"),
            )
            return True
        except KafkaError:
            logger.exception(
                "Kafka publish failed for inventory event order_id=%s",
                event.get("order_id"),
            )
            return False
        except Exception:
            logger.exception(
                "Unexpected error while publishing inventory event order_id=%s",
                event.get("order_id"),
            )
            return False
