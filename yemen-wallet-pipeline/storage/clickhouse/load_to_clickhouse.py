"""Load Gold Parquet data into ClickHouse fact_transactions table."""
import clickhouse_connect
import pandas as pd
import glob
import os
from loguru import logger
from dotenv import load_dotenv

load_dotenv()


def get_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", 8123)),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=os.getenv("CLICKHOUSE_DB", "wallet_analytics")
    )


def load_silver_to_clickhouse(silver_path: str = "data/silver/transactions"):
    """Load silver-layer Parquet files directly into fact_transactions."""
    files = glob.glob(f"{silver_path}/**/*.parquet", recursive=True)
    if not files:
        logger.error(f"No parquet files found in {silver_path}")
        return

    client = get_client()
    total = 0

    for f in files:
        df = pd.read_parquet(f)

        # Map silver columns to fact_transactions schema
        df["date_id"]           = pd.to_datetime(df["event_time"]).dt.strftime("%Y%m%d").astype(int)
        df["transaction_hour"]  = pd.to_datetime(df["event_time"]).dt.hour
        df["peak_season_flag"]  = df["peak_season_flag"].astype(int)

        # Select only the columns ClickHouse expects
        ch_cols = [
            "transaction_id", "sender_id", "receiver_id", "agent_id",
            "city", "date_id", "amount", "transaction_type", "event_time",
            "peak_season_flag", "status", "transaction_hour",
            "amount_band", "processing_delay_minutes"
        ]
        df = df[[c for c in ch_cols if c in df.columns]]
        df["amount"] = df["amount"].astype("int64")

        client.insert_df("fact_transactions", df)
        total += len(df)
        logger.info(f"Loaded {len(df):,} rows from {os.path.basename(f)}")

    logger.success(f"Total loaded into ClickHouse: {total:,} rows")


def load_users_to_clickhouse(users_path: str = "data/raw/users/users.csv"):
    """Load users into dim_user."""
    client = get_client()
    df = pd.read_csv(users_path)
    df = df.rename(columns={"user_id": "user_id", "name": "name", "city": "city", "created_at": "created_at"})
    df["created_at"] = pd.to_datetime(df["created_at"]).dt.date
    client.insert_df("dim_user", df[["user_id", "name", "city", "created_at"]])
    logger.success(f"Loaded {len(df):,} users into dim_user")


def load_agents_to_clickhouse(agents_path: str = "data/raw/agents/agents.csv"):
    """Load agents into dim_agent."""
    client = get_client()
    df = pd.read_csv(agents_path)
    client.insert_df("dim_agent", df[["agent_id", "name", "city", "cash_balance"]])
    logger.success(f"Loaded {len(df):,} agents into dim_agent")


if __name__ == "__main__":
    load_users_to_clickhouse()
    load_agents_to_clickhouse()
    load_silver_to_clickhouse()
