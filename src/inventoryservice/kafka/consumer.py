from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError

logger = logging.getLogger(__name__)

CommandHandler = Callable[[dict[str, Any]], Awaitable[None]]


class InventoryCommandConsumer:
    def __init__(
        self,
        *,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
    ) -> None:
        self._topic = topic
        self._group_id = group_id
        self._consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            enable_auto_commit=True,
            auto_offset_reset="earliest",
        )
        self._started = False
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._lock:
            if self._started:
                return
            await self._consumer.start()
            self._started = True
            logger.info(
                "Inventory consumer started (topic=%s, group=%s)",
                self._topic,
                self._group_id,
            )

    async def stop(self) -> None:
        async with self._lock:
            if not self._started:
                return
            await self._consumer.stop()
            self._started = False
            logger.info("Inventory consumer stopped")

    async def consume(self, handler: CommandHandler) -> None:
        if not self._started:
            raise RuntimeError("Inventory consumer is not started")
        try:
            async for message in self._consumer:
                payload = self._deserialize(message.value)
                try:
                    await handler(payload)
                except Exception:
                    logger.exception(
                        "Inventory command handler failed for order_id=%s",
                        payload.get("order_id"),
                    )
        except asyncio.CancelledError:
            raise
        except KafkaError:
            logger.exception("Kafka error while consuming inventory commands")
        except Exception:
            logger.exception("Unexpected inventory consumer failure")

    @staticmethod
    def _deserialize(value: bytes | None) -> dict[str, Any]:
        if not value:
            return {}
        return json.loads(value.decode("utf-8"))
