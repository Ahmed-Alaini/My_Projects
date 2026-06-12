from fastapi import APIRouter, Query
from api.db.clickhouse_client import query

router = APIRouter()


@router.get("/top", summary="Top cities by transaction volume")
def top_cities(limit: int = Query(10, ge=1, le=50)):
    return query(f"""
        SELECT
            city,
            count()               AS tx_count,
            sum(amount)           AS total_amount,
            round(avg(amount), 2) AS avg_amount,
            max(amount)           AS max_amount
        FROM wallet_analytics.fact_transactions
        GROUP BY city
        ORDER BY tx_count DESC
        LIMIT {limit}
    """)


@router.get("/hourly", summary="Hourly activity per city")
def city_hourly(city: str = Query(..., description="City name e.g. Sanaa")):
    return query(f"""
        SELECT
            toHour(event_time) AS hour,
            count()            AS tx_count,
            sum(amount)        AS total_amount
        FROM wallet_analytics.fact_transactions
        WHERE city = '{city}'
        GROUP BY hour
        ORDER BY hour
    """)
