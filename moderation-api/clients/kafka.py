"""Kafka clients shared by the relay and moderation worker."""

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from settings import kafka_bootstrap_servers


def create_producer() -> AIOKafkaProducer:
    return AIOKafkaProducer(bootstrap_servers=kafka_bootstrap_servers())


def create_moderation_consumer(topic: str) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        topic, bootstrap_servers=kafka_bootstrap_servers(),
        group_id="moderation-worker", enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
