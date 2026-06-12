import pandas as pd
import random
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from config import config
from loguru import logger
from faker import Faker

fake = Faker("en_US")

FIRST_NAMES = [
    "Ahmed", "Mohammed", "Ibrahim", "Abdullah", "Ali", "Omar", "Hassan",
    "Hussein", "Khalid", "Yusuf", "Fatima", "Aisha", "Maryam", "Zainab",
    "Sara", "Nour", "Hana", "Rana", "Layla", "Sana", "Tariq", "Walid",
    "Majid", "Nabil", "Samir", "Hind", "Reem", "Dina", "Amira", "Lujain"
]
LAST_NAMES = [
    "Al-Sanaani", "Al-Adani", "Al-Taizi", "Al-Hadrami", "Al-Yemeni",
    "Qasem", "Saleh", "Al-Hamdi", "Noman", "Al-Zubairi", "Muthana",
    "Al-Shami", "Al-Wazir", "Haidarah", "Al-Ansi", "Al-Basha",
    "Maktari", "Al-Kibsi", "Al-Jaradi", "Al-Ahdal"
]


def generate_users(n: int = config.total_users) -> pd.DataFrame:
    logger.info(f"Generating {n:,} users...")
    rows = []
    for i in range(1001, 1001 + n):
        city = random.choices(config.cities, weights=config.city_weights)[0]
        rows.append({
            "user_id":    i,
            "name":       f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}",
            "city":       city,
            "phone":      f"+967 7{random.randint(10, 79)} {random.randint(100, 999)} {random.randint(1000, 9999)}",
            "created_at": fake.date_between(start_date="-3y", end_date="today").isoformat(),
            "is_active":  random.choices([True, False], weights=[0.92, 0.08])[0]
        })
    df = pd.DataFrame(rows)
    logger.success(f"Users generated: {len(df):,} across {df['city'].nunique()} cities.")
    return df


if __name__ == "__main__":
    os.makedirs("data/raw/users", exist_ok=True)
    df = generate_users()
    df.to_csv("data/raw/users/users.csv", index=False)
    logger.success("Saved → data/raw/users/users.csv")
