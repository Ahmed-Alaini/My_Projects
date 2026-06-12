"""
Kafka Consumer → PostgreSQL Sink
Reads from wallet.transactions topic and stores to PostgreSQL.
"""
import json
import os
import psycopg2
from kafka import KafkaConsumer
from loguru import logger
from dotenv import load_dotenv

load_dotenv()

BROKERS = os.getenv("KAFKA_BROKERS_EXTERNAL", "localhost:9092,localhost:9093,localhost:9094").split(",")
TOPIC   = os.getenv("KAFKA_TOPIC_TRANSACTIONS", "wallet.transactions")

DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST",     "localhost"),
    "port":     os.getenv("POSTGRES_PORT",     6432),
    "dbname":   os.getenv("POSTGRES_DB",       "wallet_db"),
    "user":     os.getenv("POSTGRES_USER",     "itversity"),
    "password": os.getenv("POSTGRES_PASSWORD", "itversity"),
}

INSERT_SQL = """
INSERT INTO transactions (
    transaction_id, sender_id, receiver_id, agent_id,
    amount, transaction_type, city, event_time,
    processing_delay_minutes, peak_season_flag, status
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (transaction_id) DO NOTHING;
"""


def run_consumer():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BROKERS,
        group_id="pg-sink-group",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode()),
        key_deserializer=lambda k: k.decode() if k else None,
    )

    conn   = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()
    logger.info(f"Consumer started. Listening on topic: {TOPIC}")

    count = 0
    try:
        for msg in consumer:
            r = msg.value
            cursor.execute(INSERT_SQL, (
                r["transaction_id"],
                r["sender_id"],
                r["receiver_id"],
                r.get("agent_id"),
                int(r["amount"]),
                r["transaction_type"],
                r["city"],
                r["event_time"],
                r.get("processing_delay_minutes", 0),
                bool(r.get("peak_season_flag", False)),
                r.get("status", "SUCCESS")
            ))
            conn.commit()
            count += 1
            if count % 1000 == 0:
                logger.info(f"  Inserted {count:,} records into PostgreSQL...")
    except KeyboardInterrupt:
        logger.info(f"Stopped. Total inserted: {count:,}")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    run_consumer()
