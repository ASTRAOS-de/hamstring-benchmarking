import os

from confluent_kafka import Producer

from src.base.logging_config import get_logger
from src.base.setup_config import setup_config

LOGGER = get_logger()
KAFKA_BROKERS = setup_config()["environment"]["kafka_brokers"]


def kafka_bootstrap_servers() -> str:
    brokers = ",".join(
        f"{broker['hostname']}:{broker['port']}" for broker in KAFKA_BROKERS
    )
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", brokers)


class SimpleKafkaProduceHandler:
    """Queue records asynchronously and count delivery acknowledgements."""

    def __init__(self):
        self.producer = Producer(
            {
                "bootstrap.servers": kafka_bootstrap_servers(),
                "enable.idempotence": True,
                "allow.auto.create.topics": False,
                "compression.type": "zstd",
                "linger.ms": 5,
                "delivery.timeout.ms": 30000,
            }
        )
        self.acknowledged = 0
        self.failed = 0
        self.attempted = 0

    def check_topic(self, topic: str) -> None:
        metadata = self.producer.list_topics(topic=topic, timeout=10).topics.get(topic)
        if metadata is None or metadata.error or not metadata.partitions:
            raise RuntimeError(
                f"Kafka input topic {topic!r} is unavailable. Check the target stack and benchmark profile."
            )

    def _on_delivery(self, error, _message) -> None:
        if error is None:
            self.acknowledged += 1
        else:
            self.failed += 1
            if self.failed == 1:
                LOGGER.error("Kafka delivery failed: %s", error)

    def produce(self, topic: str, data: str, key: str | None = None) -> None:
        self.attempted += 1
        self.producer.poll(0)
        try:
            self.producer.produce(
                topic, value=data.encode(), key=key, on_delivery=self._on_delivery
            )
        except BufferError as error:
            # Preserve the offered load and record backpressure instead of stalling all intervals.
            self._on_delivery(error, None)

    def finish(self) -> None:
        if self.producer.flush(35):
            self.producer.purge()
            self.producer.flush(5)
