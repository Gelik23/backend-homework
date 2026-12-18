from unittest.mock import Mock

from clients import kafka


def test_kafka_clients_share_configured_broker_and_worker_group(monkeypatch):
    producer = Mock()
    consumer = Mock()
    producer_factory = Mock(return_value=producer)
    consumer_factory = Mock(return_value=consumer)
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:29092")
    monkeypatch.setattr(kafka, "AIOKafkaProducer", producer_factory)
    monkeypatch.setattr(kafka, "AIOKafkaConsumer", consumer_factory)

    assert kafka.create_producer() is producer
    assert kafka.create_moderation_consumer("moderation.requests") is consumer

    producer_factory.assert_called_once_with(bootstrap_servers="broker:29092")
    consumer_factory.assert_called_once_with(
        "moderation.requests", bootstrap_servers="broker:29092",
        group_id="moderation-worker", enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
