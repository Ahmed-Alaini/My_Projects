"""
Kafka Producer for Yemen Wallet Platform
Adapted from: ../Kafka/kafka-scripts/producer.py
Uses same kafka-python library and same broker pattern
"""
import json
import time
import os
import sys
import random
import pandas as pd
from kafka import KafkaProducer
from loguru import logger
from dotenv import load_dotenv

load_dotenv()
sys.path.insert(0, os.path.dirname(__file__))

# Use external brokers when running from Windows host
BROKERS = os.getenv("KAFKA_BROKERS_EXTERNAL", "localhost:9092,localhost:9093,localhost:9094").split(",")
TOPIC_TRANSACTIONS    = os.getenv("KAFKA_TOPIC_TRANSACTIONS",    "wallet.transactions")
TOPIC_AGENT_EVENTS    = os.getenv("KAFKA_TOPIC_AGENT_EVENTS",    "wallet.agent_events")
TOPIC_LIQUIDITY_ALERTS = os.getenv("KAFKA_TOPIC_LIQUIDITY_ALERTS", "wallet.liquidity_alerts")


def get_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BROKERS,
        value_serializer=lambda v: json.dumps(v, default=str).encode(),
        key_serializer=str.encode
    )


def stream_transactions(df: pd.DataFrame, tps: int = 50):
    """Stream transactions to Kafka. tps = transactions per second."""
    producer = get_producer()
    interval = 1.0 / tps
    logger.info(f"Streaming {len(df):,} transactions to '{TOPIC_TRANSACTIONS}' @ {tps} TPS...")

    for _, row in df.iterrows():
        msg = row.to_dict()
        msg["amount"]           = float(msg["amount"])
        msg["peak_season_flag"] = bool(msg["peak_season_flag"])
        if "agent_id" in msg and pd.notna(msg["agent_id"]):
            msg["agent_id"] = int(msg["agent_id"])
        else:
            msg["agent_id"] = None

        producer.send(topic=TOPIC_TRANSACTIONS, key=msg["transaction_id"], value=msg)
        time.sleep(interval)

    producer.flush()
    logger.success("All transactions sent to Kafka.")


def stream_agent_events(agents_df: pd.DataFrame):
    """Simulate agent balance update events."""
    producer = get_producer()
    logger.info(f"Sending {len(agents_df):,} agent events to '{TOPIC_AGENT_EVENTS}'...")

    for _, agent in agents_df.iterrows():
        change = random.randint(-50_000, 50_000)
        event = {
            "agent_id":         int(agent["agent_id"]),
            "city":             agent["city"],
            "cash_balance":     max(0, int(agent["cash_balance"]) + change),
            "previous_balance": int(agent["cash_balance"]),
            "timestamp":        pd.Timestamp.now().isoformat()
        }
        producer.send(topic=TOPIC_AGENT_EVENTS, key=str(event["agent_id"]), value=event)

    producer.flush()
    logger.success("Agent events sent.")


if __name__ == "__main__":
    users  = pd.read_csv("data/raw/users/users.csv")
    agents = pd.read_csv("data/raw/agents/agents.csv")

    from generate_transactions import generate_transactions
    txns = generate_transactions(users, agents, n=1_000)
    stream_transactions(txns, tps=50)
    stream_agent_events(agents)
