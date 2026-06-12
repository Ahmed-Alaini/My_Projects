from fastapi import APIRouter, Query
from api.db.clickhouse_client import query

router = APIRouter()


@router.get("/transactions", summary="Overall transaction statistics")
def get_metrics(date: str = Query(None, description="Filter by date YYYY-MM-DD")):
    where = f"WHERE toDate(event_time) = '{date}'" if date else ""
    return query(f"""
        SELECT
            count()                       AS total_transactions,
            sum(amount)                   AS total_amount,
            round(avg(amount), 2)         AS avg_amount,
            max(amount)                   AS max_amount,
            min(amount)                   AS min_amount,
            countIf(status = 'FAILED')    AS failed_count,
            countIf(status = 'PENDING')   AS pending_count,
            countIf(peak_season_flag = 1) AS peak_count
        FROM wallet_analytics.fact_transactions {where}
    """)[0]


@router.get("/transactions/hourly", summary="Transaction volume by hour of day")
def hourly_breakdown():
    return query("""
        SELECT
            toHour(event_time)  AS hour,
            count()             AS tx_count,
            sum(amount)         AS total_amount,
            round(avg(amount), 2) AS avg_amount
        FROM wallet_analytics.fact_transactions
        GROUP BY hour
        ORDER BY hour
    """)


@router.get("/transactions/daily", summary="Daily transaction trend")
def daily_trend():
    return query("""
        SELECT
            toDate(event_time)    AS date,
            count()               AS tx_count,
            sum(amount)           AS total_amount,
            countIf(peak_season_flag = 1) AS peak_count
        FROM wallet_analytics.fact_transactions
        GROUP BY date
        ORDER BY date
    """)


@router.get("/transactions/by-type", summary="Breakdown by transaction type")
def by_type():
    return query("""
        SELECT
            transaction_type,
            count()             AS tx_count,
            sum(amount)         AS total_amount,
            round(avg(amount), 2) AS avg_amount
        FROM wallet_analytics.fact_transactions
        GROUP BY transaction_type
        ORDER BY tx_count DESC
    """)


@router.get("/transactions/peak-vs-normal", summary="Peak season vs normal comparison")
def peak_vs_normal():
    return query("""
        SELECT
            if(peak_season_flag = 1, 'Peak Season', 'Normal')  AS period_type,
            count()             AS tx_count,
            sum(amount)         AS total_amount,
            round(avg(amount), 2) AS avg_amount
        FROM wallet_analytics.fact_transactions
        GROUP BY peak_season_flag
    """)
