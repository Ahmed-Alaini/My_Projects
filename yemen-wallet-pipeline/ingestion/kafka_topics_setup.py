"""
Create wallet Kafka topics on the existing 3-broker cluster.
Run from Windows host or inside the python-producer container.
"""
from confluent_kafka.admin import AdminClient, NewTopic
from loguru import logger
import os
from dotenv import load_dotenv

load_dotenv()

BROKERS = os.getenv("KAFKA_BROKERS_EXTERNAL", "localhost:9092,localhost:9093,localhost:9094")

TOPICS = [
    NewTopic("wallet.transactions",     num_partitions=6, replication_factor=3),
    NewTopic("wallet.agent_events",     num_partitions=3, replication_factor=3),
    NewTopic("wallet.liquidity_alerts", num_partitions=1, replication_factor=3),
]


def create_topics():
    admin = AdminClient({"bootstrap.servers": BROKERS})
    result = admin.create_topics(TOPICS)
    for topic, future in result.items():
        try:
            future.result()
            logger.success(f"Created topic: {topic}")
        except Exception as e:
            logger.warning(f"{topic}: {e}")


def list_topics():
    admin  = AdminClient({"bootstrap.servers": BROKERS})
    meta   = admin.list_topics(timeout=10)
    topics = sorted(meta.topics.keys())
    logger.info(f"All topics ({len(topics)}):")
    for t in topics:
        logger.info(f"  • {t}")


if __name__ == "__main__":
    create_topics()
    list_topics()
