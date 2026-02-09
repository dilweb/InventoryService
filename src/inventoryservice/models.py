from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field


class MessageBase(BaseModel):
    order_id: UUID
    saga_id: UUID
    message_id: UUID
    correlation_id: UUID | None = None


class OrderItem(BaseModel):
    product_id: int
    name: str
    price: Decimal = Field(..., gt=0)
    quantity: int = Field(..., gt=0)


class InventoryReserveCommand(MessageBase):
    event_type: Literal["inventory.reserve"] = "inventory.reserve"
    items: list[OrderItem] = Field(default_factory=list)


class InventoryReleaseCommand(MessageBase):
    event_type: Literal["inventory.reservation-cancelled"] = "inventory.reservation-cancelled"
    reason: str | None = None


class InventoryReserved(MessageBase):
    event_type: Literal["inventory.reserved"] = "inventory.reserved"
    reserved_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class InventoryReserveFailed(MessageBase):
    event_type: Literal["inventory.reserve-failed"] = "inventory.reserve-failed"
    reason: str
