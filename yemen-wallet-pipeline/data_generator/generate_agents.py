import pandas as pd
import random
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from config import config
from loguru import logger


def generate_agents(n: int = config.total_agents) -> pd.DataFrame:
    logger.info(f"Generating {n:,} agents...")
    rows = []
    agent_id = 101
    for city, weight in zip(config.cities, config.city_weights):
        count = max(1, int(n * weight))
        for _ in range(count):
            rows.append({
                "agent_id":     agent_id,
                "name":         f"Agent-{agent_id}",
                "city":         city,
                "cash_balance": random.randint(200_000, 2_000_000),
                "is_active":    random.choices([True, False], weights=[0.95, 0.05])[0],
                "created_at":   "2025-01-01"
            })
            agent_id += 1
    df = pd.DataFrame(rows)
    logger.success(f"Agents generated: {len(df):,}")
    return df


if __name__ == "__main__":
    os.makedirs("data/raw/agents", exist_ok=True)
    df = generate_agents()
    df.to_csv("data/raw/agents/agents.csv", index=False)
    logger.success("Saved → data/raw/agents/agents.csv")
