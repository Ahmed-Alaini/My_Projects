from fastapi import APIRouter, Query
from api.db.clickhouse_client import query

router = APIRouter()


@router.get("/top", summary="Top agents by transaction volume")
def top_agents(limit: int = Query(10, ge=1, le=100)):
    return query(f"""
        SELECT
            agent_id,
            city,
            count()     AS tx_count,
            sum(amount) AS total_volume
        FROM wallet_analytics.fact_transactions
        WHERE agent_id IS NOT NULL
        GROUP BY agent_id, city
        ORDER BY total_volume DESC
        LIMIT {limit}
    """)


@router.get("/performance", summary="Agent performance summary")
def agent_performance():
    return query("""
        SELECT
            city,
            count(DISTINCT agent_id) AS agent_count,
            count()                  AS total_transactions,
            sum(amount)              AS total_volume,
            round(avg(amount), 2)    AS avg_transaction
        FROM wallet_analytics.fact_transactions
        WHERE agent_id IS NOT NULL
        GROUP BY city
        ORDER BY total_volume DESC
    """)
