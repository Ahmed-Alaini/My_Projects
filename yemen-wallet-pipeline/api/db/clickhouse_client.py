import clickhouse_connect
import os
from functools import lru_cache


@lru_cache(maxsize=1)
def get_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", 8123)),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=os.getenv("CLICKHOUSE_DB", "wallet_analytics")
    )


def query(sql: str) -> list[dict]:
    client = get_client()
    result = client.query(sql)
    return [
        dict(zip(result.column_names, row))
        for row in result.result_rows
    ]
