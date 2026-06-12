from dataclasses import dataclass, field
from typing import List


@dataclass
class GeneratorConfig:
    total_users: int        = 100_000
    total_agents: int       = 500
    total_transactions: int = 2_000_000

    cities: List[str] = field(default_factory=lambda: [
        "Sanaa", "Aden", "Taiz", "Hudaydah", "Mukalla",
        "Ibb", "Dhamar", "Sayun", "Zinjibar", "Al-Bayda",
        "Marib", "Sadah", "Hajjah", "Lahij", "Abyan"
    ])
    city_weights: List[float] = field(default_factory=lambda: [
        0.25, 0.20, 0.15, 0.10, 0.08,
        0.05, 0.04, 0.03, 0.02, 0.02,
        0.02, 0.01, 0.01, 0.01, 0.01
    ])
    transaction_types: List[str] = field(default_factory=lambda: [
        "P2P", "CASH_IN", "CASH_OUT", "MERCHANT_PAYMENT", "BILL_PAYMENT"
    ])
    type_weights: List[float] = field(default_factory=lambda: [
        0.40, 0.15, 0.25, 0.12, 0.08
    ])

    normal_tps: int  = 500
    peak_tps: int    = 5_000
    output_dir: str  = "data/raw"
    batch_size: int  = 10_000


PEAK_SEASONS = [
    {"name": "Ramadan",      "month_start": 3, "day_start": 1,  "month_end": 3, "day_end": 30, "multiplier": 3.0},
    {"name": "Eid_Al_Fitr",  "month_start": 4, "day_start": 1,  "month_end": 4, "day_end": 5,  "multiplier": 10.0},
    {"name": "Eid_Al_Adha",  "month_start": 6, "day_start": 15, "month_end": 6, "day_end": 20, "multiplier": 10.0},
    {"name": "Remittance",   "month_start": 12, "day_start": 20, "month_end": 1, "day_end": 10, "multiplier": 2.0},
]

config = GeneratorConfig()
