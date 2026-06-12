import pandas as pd
import random
import os
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(__file__))
from config import config, PEAK_SEASONS
from loguru import logger


def get_peak_multiplier(dt: datetime) -> float:
    for season in PEAK_SEASONS:
        start = datetime(dt.year, season["month_start"], season["day_start"])
        end   = datetime(dt.year, season["month_end"],   season["day_end"])
        if start <= dt <= end:
            return season["multiplier"]
    if dt.day >= 25 or dt.day <= 5:
        return 2.5
    return 1.0


def generate_transactions(
    users_df: pd.DataFrame,
    agents_df: pd.DataFrame,
    n: int = config.total_transactions,
    start_date: str = "2026-01-01",
    end_date: str   = "2026-06-30"
) -> pd.DataFrame:
    logger.info(f"Generating {n:,} transactions...")

    user_ids  = users_df["user_id"].tolist()
    agent_ids = agents_df["agent_id"].tolist()
    start_dt  = datetime.fromisoformat(start_date)
    total_sec = int((datetime.fromisoformat(end_date) - start_dt).total_seconds())

    amount_ranges = {
        "P2P":              (500,    100_000),
        "CASH_IN":          (5_000,  500_000),
        "CASH_OUT":         (5_000,  300_000),
        "MERCHANT_PAYMENT": (500,    50_000),
        "BILL_PAYMENT":     (1_000,  30_000),
    }

    rows = []
    for i in range(n):
        event_time = start_dt + timedelta(seconds=random.randint(0, total_sec))
        tx_type    = random.choices(config.transaction_types, weights=config.type_weights)[0]
        sender_id  = random.choice(user_ids)
        receiver_id = random.choice(user_ids)
        while receiver_id == sender_id:
            receiver_id = random.choice(user_ids)

        lo, hi = amount_ranges[tx_type]
        amount = round(random.randint(lo, hi) / 500) * 500

        delay = random.randint(5, 60) if random.random() < 0.05 else 0

        rows.append({
            "transaction_id":           f"TX{100001 + i}",
            "sender_id":                sender_id,
            "receiver_id":              receiver_id,
            "agent_id":                 random.choice(agent_ids) if tx_type in ["CASH_IN", "CASH_OUT"] else None,
            "amount":                   amount,
            "transaction_type":         tx_type,
            "city":                     random.choices(config.cities, weights=config.city_weights)[0],
            "event_time":               event_time.isoformat(),
            "processing_delay_minutes": delay,
            "peak_season_flag":         get_peak_multiplier(event_time) > 1.0,
            "status":                   random.choices(["SUCCESS", "FAILED", "PENDING"], weights=[0.92, 0.05, 0.03])[0]
        })

        if (i + 1) % 200_000 == 0:
            logger.info(f"  Progress: {i + 1:,} / {n:,}")

    df = pd.DataFrame(rows)
    logger.success(f"Transactions complete. Shape: {df.shape}")
    return df


def save_hourly_batches(df: pd.DataFrame, output_dir: str = "data/raw/transactions"):
    os.makedirs(output_dir, exist_ok=True)
    df = df.copy()
    df["event_time"]  = pd.to_datetime(df["event_time"])
    df["hour_bucket"] = df["event_time"].dt.strftime("%Y_%m_%d_%H")
    count = 0
    for bucket, group in df.groupby("hour_bucket"):
        path = f"{output_dir}/transactions_{bucket}.csv"
        group.drop(columns=["hour_bucket"]).to_csv(path, index=False)
        count += 1
    logger.success(f"Saved {count} hourly CSV files to {output_dir}/")


if __name__ == "__main__":
    users  = pd.read_csv("data/raw/users/users.csv")
    agents = pd.read_csv("data/raw/agents/agents.csv")
    txns   = generate_transactions(users, agents)
    save_hourly_batches(txns)
