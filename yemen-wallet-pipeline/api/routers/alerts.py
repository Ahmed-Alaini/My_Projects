from fastapi import APIRouter
from api.db.clickhouse_client import query

router = APIRouter()


@router.get("/liquidity", summary="Agents currently below liquidity threshold")
def liquidity_alerts():
    return query("""
        SELECT
            agent_id,
            city,
            cash_balance,
            CASE
                WHEN cash_balance < 100000 THEN 'LOW_LIQUIDITY'
                WHEN cash_balance < 200000 THEN 'WARNING'
                ELSE 'OK'
            END AS alert_type
        FROM wallet_analytics.dim_agent
        WHERE cash_balance < 200000
        ORDER BY cash_balance ASC
    """)


@router.get("/liquidity/summary", summary="Count of agents by liquidity status")
def liquidity_summary():
    return query("""
        SELECT
            CASE
                WHEN cash_balance < 100000 THEN 'LOW_LIQUIDITY'
                WHEN cash_balance < 200000 THEN 'WARNING'
                ELSE 'OK'
            END AS alert_type,
            count() AS agent_count
        FROM wallet_analytics.dim_agent
        GROUP BY alert_type
        ORDER BY agent_count DESC
    """)
