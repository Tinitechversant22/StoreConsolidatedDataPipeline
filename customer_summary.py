from fastapi import FastAPI, HTTPException
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
import logging
from config import get_engine


engine = get_engine()
async_session = sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)

app = FastAPI()
logging.basicConfig(level=logging.INFO)

store_tables = [
    "store_transaction_XAH",
    "store_transaction_XDB",
    "store_transaction_XDF",
    "store_transaction_XDG",
    "store_transaction_XDJ",
    "store_transaction_XDK",
    "store_transaction_XDM",
    "store_transaction_XDS",
    "store_transaction_XDT",
    "store_transaction_XDX",
    "store_transaction_XSL",
    "store_transaction_XSR",
    "store_transaction_ENCIRCLE",
    "store_transaction_ECOM"
]

union_sql = " UNION ALL SELECT * FROM ".join(store_tables)

# Base select query (common for both insert and upsert)
select_aggregated_query = f"""
SELECT
    cardno,
    MAX(firstname) AS firstname,
    MAX(lastname) AS lastname,
    MAX(tiername) AS tiername,
    MAX(dob) AS dob,
    MAX(anniversary) AS anniversary,
    MAX(pointbalance) AS pointbalance,
    MAX(enrollmentdate) AS enrollmentdate,
    MAX(enrollmentstorecode) AS enrollmentstorecode,
    BOOL_OR(contactablecustomer) AS contactablecustomer,

    COUNT(DISTINCT transaction_id) AS total_transactions,
    COALESCE(SUM(shopping_amount), 0) AS total_shopping_amount,
    COALESCE(SUM(eligible_amount), 0) AS total_eligible_amount,
    COALESCE(SUM(net_sales), 0) AS total_net_sales,
    COALESCE(AVG(shopping_amount), 0) AS avg_bill_value,

    MIN(invoice_date)::date AS first_purchase_date,
    MAX(invoice_date)::date AS last_purchase_date,

    COALESCE(SUM(CASE WHEN invoice_date::date >= (CURRENT_DATE - INTERVAL '12 months') THEN shopping_amount ELSE 0 END), 0) AS last_12m_shopping_amount,
    COALESCE(SUM(CASE WHEN invoice_date::date >= (CURRENT_DATE - INTERVAL '6 months') THEN shopping_amount ELSE 0 END), 0) AS last_6m_shopping_amount,
    COALESCE(SUM(CASE WHEN invoice_date::date >= (CURRENT_DATE - INTERVAL '3 months') THEN shopping_amount ELSE 0 END), 0) AS last_3m_shopping_amount,

    COUNT(DISTINCT storecode) AS total_stores_visited,
    MODE() WITHIN GROUP (ORDER BY storecode) AS storecode,
    MODE() WITHIN GROUP (ORDER BY category) AS favorite_category,
    MODE() WITHIN GROUP (ORDER BY brand) AS favorite_brand,

    SUM(CASE WHEN is_birthday_purchase THEN 1 ELSE 0 END) AS birthday_purchases_count,
    SUM(CASE WHEN is_anniversary_purchase THEN 1 ELSE 0 END) AS anniversary_purchases_count,
    SUM(CASE WHEN is_campaign_transaction THEN 1 ELSE 0 END) AS campaign_transactions_count,

    (CURRENT_DATE - MAX(invoice_date)::date) AS recency_days,
    COUNT(DISTINCT transaction_id) AS frequency_score,
    COALESCE(SUM(shopping_amount), 0) AS monetary_score,

    CASE
        WHEN (CURRENT_DATE - MAX(invoice_date)::date) <= 30 AND COUNT(DISTINCT transaction_id) >= 10 AND COALESCE(SUM(shopping_amount), 0) >= 50000 THEN 'VIP'
        WHEN (CURRENT_DATE - MAX(invoice_date)::date) <= 60 AND COUNT(DISTINCT transaction_id) >= 5 THEN 'LOYAL'
        WHEN (CURRENT_DATE - MAX(invoice_date)::date) <= 90 THEN 'ACTIVE'
        WHEN (CURRENT_DATE - MAX(invoice_date)::date) <= 180 THEN 'AT_RISK'
        ELSE 'CHURNED'
    END AS rfm_segment,

    CURRENT_TIMESTAMP AS last_updated_timestamp
FROM (
    SELECT * FROM {union_sql}
) all_transactions
WHERE cardno IS NOT NULL
GROUP BY cardno
"""

@app.post("/populate_customer_summary")
async def populate_customer_summary():
    try:
        async with async_session() as session:
            # Check if table is empty
            result = await session.execute("SELECT COUNT(*) FROM customer_master_summary_nov6")
            count = result.scalar()

            if count == 0:
                # Table is empty → insert fresh
                query = f"INSERT INTO customer_master_summary_nov6 {select_aggregated_query};"
            else:
                # Table has data → upsert
                query = f"""
                INSERT INTO customer_master_summary_nov6
                {select_aggregated_query}
                ON CONFLICT (cardno)
                DO UPDATE SET
                    firstname = EXCLUDED.firstname,
                    lastname = EXCLUDED.lastname,
                    tiername = EXCLUDED.tiername,
                    dob = EXCLUDED.dob,
                    anniversary = EXCLUDED.anniversary,
                    pointbalance = EXCLUDED.pointbalance,
                    enrollmentdate = EXCLUDED.enrollmentdate,
                    enrollmentstorecode = EXCLUDED.enrollmentstorecode,
                    contactablecustomer = EXCLUDED.contactablecustomer,
                    total_transactions = EXCLUDED.total_transactions,
                    total_shopping_amount = EXCLUDED.total_shopping_amount,
                    total_eligible_amount = EXCLUDED.total_eligible_amount,
                    total_net_sales = EXCLUDED.total_net_sales,
                    avg_bill_value = EXCLUDED.avg_bill_value,
                    first_purchase_date = EXCLUDED.first_purchase_date,
                    last_purchase_date = EXCLUDED.last_purchase_date,
                    last_12m_shopping_amount = EXCLUDED.last_12m_shopping_amount,
                    last_6m_shopping_amount = EXCLUDED.last_6m_shopping_amount,
                    last_3m_shopping_amount = EXCLUDED.last_3m_shopping_amount,
                    total_stores_visited = EXCLUDED.total_stores_visited,
                    storecode = EXCLUDED.storecode,
                    favorite_category = EXCLUDED.favorite_category,
                    favorite_brand = EXCLUDED.favorite_brand,
                    birthday_purchases_count = EXCLUDED.birthday_purchases_count,
                    anniversary_purchases_count = EXCLUDED.anniversary_purchases_count,
                    campaign_transactions_count = EXCLUDED.campaign_transactions_count,
                    recency_days = EXCLUDED.recency_days,
                    frequency_score = EXCLUDED.frequency_score,
                    monetary_score = EXCLUDED.monetary_score,
                    rfm_segment = EXCLUDED.rfm_segment,
                    last_updated_timestamp = EXCLUDED.last_updated_timestamp;
                """

            await session.execute(query)
            await session.commit()

        return {"status": "success", "message": "customer_master_summary_nov6 populated successfully"}
    except Exception as e:
        logging.exception("Error populating customer summary")
        raise HTTPException(status_code=500, detail=str(e))
