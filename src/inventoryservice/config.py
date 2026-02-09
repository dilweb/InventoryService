from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class KafkaSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="KAFKA_")

    bootstrap_servers: str = "kafka:29092"
    orders_topic: str = "order.events"
    inventory_commands_topic: str = "inventory.commands"
    inventory_consumer_group: str = "inventory-service"


class ServiceSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="INVENTORY_")

    reservation_success_rate: float = Field(default=0.8, ge=0.0, le=1.0)


kafka_settings = KafkaSettings()
service_settings = ServiceSettings()
