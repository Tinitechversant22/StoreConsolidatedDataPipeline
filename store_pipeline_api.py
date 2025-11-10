"""
FastAPI single-endpoint service to build or incrementally update
store_consolidated_data in Postgres from source tables.

✅ Fixes applied:
- Replaced `BASE_TRANSACTIONS_WHERE` → `BASE_TRANSACTIONS_FILTER` to prevent duplicate WHERE issue.
- Channel filtering: only 'all', 'encirclewebsite', 'tanishq'.
- Region column inserted as the first column.
- Incremental update logic preserved.
- No deduplication step.
"""

from fastapi import FastAPI, HTTPException
from pydantic_settings import BaseSettings
from typing import Optional
import logging
import sqlalchemy
from sqlalchemy import text
import pandas as pd
from functools import reduce

# -------------------------
# Settings and Config
# -------------------------
class Settings(BaseSettings):
    DATABASE_USER: str
    DATABASE_PASSWORD: str
    DATABASE_HOST: str
    DATABASE_PORT: int = 5432
    DATABASE_NAME: str
    REGION: str = "UAE"

    @property
    def database_url(self):
        return (
            f"postgresql://{self.DATABASE_USER}:{self.DATABASE_PASSWORD}@"
            f"{self.DATABASE_HOST}:{self.DATABASE_PORT}/{self.DATABASE_NAME}"
        )

    class Config:
        env_file = ".env"

settings = Settings()
DATABASE_URL = settings.database_url
engine = sqlalchemy.create_engine(DATABASE_URL)

# -------------------------
# Logging
# -------------------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("store_pipeline_api")

# -------------------------
# Constants
# -------------------------
CHANNEL_WHITELIST = ("all", "encirclewebsite", "tanishq")
BASE_TRANSACTIONS_FILTER = " AND LOWER(channel) IN ('all','encirclewebsite','tanishq') "
assert BASE_TRANSACTIONS_FILTER.strip().startswith("AND")

# -------------------------
# Helper DB functions
# -------------------------
def table_exists(conn: sqlalchemy.engine.Engine, table_name: str) -> bool:
    with conn.connect() as c:
        res = c.execute(text("SELECT to_regclass(:t)"), {"t": f"public.{table_name}"}).scalar()
        return res is not None

def get_latest_invoice_date(conn: sqlalchemy.engine.Engine, table_name: str) -> Optional[pd.Timestamp]:
    with conn.connect() as c:
        q = text(f"SELECT MAX(invoice_date) FROM public.\"{table_name}\";")
        val = c.execute(q).scalar()
        return pd.to_datetime(val) if val else None

# -------------------------
# SQL Data Extraction
# -------------------------
def load_transactions(conn, start_date: Optional[str] = None, end_date: Optional[str] = None, chunksize: int = 100000):
    """Loads transactions filtered by allowed channels and optional date range."""
    date_cond = ""
    params = {}
    if start_date and end_date:
        date_cond = " AND invoice_date BETWEEN :start AND :end "
        params = {"start": start_date, "end": end_date}
    elif start_date:
        date_cond = " AND invoice_date > :start "
        params = {"start": start_date}

    sql = f"""
        SELECT * FROM public."transactionsdata"
        WHERE 1=1
        {BASE_TRANSACTIONS_FILTER}
        {date_cond}
        ORDER BY invoice_date;
    """

    frames = []
    with conn.connect() as c:
        for chunk in pd.read_sql(text(sql), c, params=params, chunksize=chunksize):
            frames.append(chunk)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

def load_memberdata(conn):
    sql = 'SELECT * FROM public."memberdata";'
    with conn.connect() as c:
        return pd.read_sql(text(sql), c)

# -------------------------
# Transformations
# -------------------------
def create_daily_store_summary(transactions: pd.DataFrame) -> pd.DataFrame:
    if transactions.empty:
        return pd.DataFrame(columns=["storecode","invoice_date","TotalMembersPurchased","TotalSales"])
    transactions['invoice_date'] = pd.to_datetime(transactions['invoice_date'], errors='coerce')
    df = transactions[transactions['eligible_amount'].fillna(0) != 0].copy()
    grouped = df.groupby(['invoice_date','storecode']).agg(
        total_customers_purchased=('cardno', 'nunique'),
        total_sales=('eligible_amount', 'sum')
    ).reset_index()
    grouped.rename(columns={
        'total_customers_purchased':'TotalMembersPurchased',
        'total_sales':'TotalSales'
    }, inplace=True)
    return grouped

def create_new_customers(conn, start_date=None, end_date=None):
    date_clause, params = "", {}
    if start_date and end_date:
        date_clause, params = " AND invoice_date BETWEEN :start AND :end ", {"start": start_date, "end": end_date}
    elif start_date:
        date_clause, params = " AND invoice_date > :start ", {"start": start_date}

    sql = f"""
    SELECT
        t.storecode, t.invoice_date::date AS invoice_date,
        COUNT(DISTINCT t.cardno) AS new_customercount
    FROM (
        SELECT storecode, cardno, MIN(invoice_date) AS first_transaction_date
        FROM public."transactionsdata"
        WHERE 1=1 {BASE_TRANSACTIONS_FILTER} {date_clause}
        GROUP BY storecode, cardno
    ) first_txns
    JOIN public."transactionsdata" t
        ON t.cardno = first_txns.cardno
        AND t.storecode = first_txns.storecode
        AND t.invoice_date = first_txns.first_transaction_date
    WHERE 1=1 {date_clause}
    GROUP BY t.storecode, t.invoice_date
    ORDER BY t.storecode, t.invoice_date;
    """
    with conn.connect() as c:
        return pd.read_sql(text(sql), c, params=params)

def create_repeat_customers(conn, start_date=None, end_date=None):
    date_clause, params = "", {}
    if start_date and end_date:
        date_clause, params = " AND invoice_date BETWEEN :start AND :end ", {"start": start_date, "end": end_date}
    elif start_date:
        date_clause, params = " AND invoice_date > :start ", {"start": start_date}

    sql = f"""
    SELECT
        t.storecode, t.invoice_date::date AS invoice_date,
        COUNT(DISTINCT t.cardno) AS repeat_customercount
    FROM public."transactionsdata" t
    JOIN (
        SELECT storecode, cardno, MIN(invoice_date) AS first_transaction_date
        FROM public."transactionsdata"
        WHERE 1=1 {BASE_TRANSACTIONS_FILTER} {date_clause}
        GROUP BY storecode, cardno
    ) first_txns
      ON t.cardno = first_txns.cardno
      AND t.storecode = first_txns.storecode
    WHERE 1=1 {date_clause}
      AND t.invoice_date > first_txns.first_transaction_date
    GROUP BY t.storecode, t.invoice_date
    ORDER BY t.storecode, t.invoice_date;
    """
    with conn.connect() as c:
        return pd.read_sql(text(sql), c, params=params)

def create_total_transactions(conn, start_date=None, end_date=None):
    date_clause, params = "", {}
    if start_date and end_date:
        date_clause, params = " AND invoice_date BETWEEN :start AND :end ", {"start": start_date, "end": end_date}
    elif start_date:
        date_clause, params = " AND invoice_date > :start ", {"start": start_date}

    sql = f"""
    SELECT
        storecode, invoice_date::date as invoice_date,
        COUNT(DISTINCT invoice_no) AS total_transactions
    FROM public."transactionsdata"
    WHERE 1=1 {BASE_TRANSACTIONS_FILTER} {date_clause}
    GROUP BY storecode, invoice_date::date
    ORDER BY storecode, invoice_date::date;
    """
    with conn.connect() as c:
        return pd.read_sql(text(sql), c, params=params)

def create_top_product(conn, start_date=None, end_date=None):
    date_clause, params = "", {}
    if start_date and end_date:
        date_clause, params = " AND invoice_date BETWEEN :start AND :end ", {"start": start_date, "end": end_date}
    elif start_date:
        date_clause, params = " AND invoice_date > :start ", {"start": start_date}

    sql = f"""
    WITH product_sales AS (
        SELECT
            storecode, invoice_date::date AS invoice_date,
            category AS product, SUM(eligible_amount) AS total_revenue
        FROM public."transactionsdata"
        WHERE 1=1 {BASE_TRANSACTIONS_FILTER} {date_clause}
        GROUP BY storecode, invoice_date::date, category
    )
    SELECT DISTINCT ON (storecode, invoice_date)
        storecode, invoice_date,
        product AS topproduct, total_revenue AS topproductrevenue
    FROM product_sales
    ORDER BY storecode, invoice_date, total_revenue DESC;
    """
    with conn.connect() as c:
        return pd.read_sql(text(sql), c, params=params)

# -------------------------
# Consolidation
# -------------------------
def build_consolidated_dataframe(conn, start_date: Optional[str]=None, end_date: Optional[str]=None):
    logger.info("Loading transactions...")
    transactions = load_transactions(conn, start_date, end_date)
    logger.info(f"Transactions loaded: {len(transactions)}")

    daily_store_summary = create_daily_store_summary(transactions)
    df_new_customers = create_new_customers(conn, start_date, end_date)
    df_repeat_customers = create_repeat_customers(conn, start_date, end_date)
    df_total_transactions = create_total_transactions(conn, start_date, end_date)
    df_top_product = create_top_product(conn, start_date, end_date)

    dfs = [daily_store_summary, df_new_customers, df_repeat_customers, df_total_transactions, df_top_product]

    standardized = []
    for df in dfs:
        df = df.copy()
        if "StoreCode" in df.columns:
            df.rename(columns={"StoreCode": "storecode"}, inplace=True)
        for col in ["invoice_date", "txn_date", "Date", "cal_date"]:
            if col in df.columns and col != "invoice_date":
                df.rename(columns={col: "invoice_date"}, inplace=True)
        if "invoice_date" in df.columns:
            df["invoice_date"] = pd.to_datetime(df["invoice_date"], errors="coerce")
        standardized.append(df)

    df_merged = reduce(lambda l, r: pd.merge(l, r, on=["storecode", "invoice_date"], how="outer"), standardized)
    numeric_cols = df_merged.select_dtypes(include="number").columns
    df_merged[numeric_cols] = df_merged[numeric_cols].fillna(0)
    df_merged.insert(0, "region", settings.REGION)

    return df_merged

# -------------------------
# FastAPI Endpoint
# -------------------------
app = FastAPI(title="Store Consolidation API")

@app.post("/api/consolidate-store-data")
def consolidate_store_data():
    try:
        conn = engine
        table_name = "store_consolidated_data"
        exists = table_exists(conn, table_name)

        if not exists:
            mode = "full_rebuild"
            logger.info("Table not found → full rebuild")
            df_final = build_consolidated_dataframe(conn)
            with conn.begin() as c:
                df_final.to_sql(table_name, c, if_exists="replace", index=False)
            rows_written = len(df_final)
        else:
            mode = "incremental"
            latest = get_latest_invoice_date(conn, table_name)
            logger.info(f"Latest invoice_date in consolidated table: {latest}")
            if latest is None:
                df_final = build_consolidated_dataframe(conn)
                with conn.begin() as c:
                    df_final.to_sql(table_name, c, if_exists="replace", index=False)
                rows_written = len(df_final)
            else:
                start_date = latest.strftime("%Y-%m-%d")
                logger.info(f"Running incremental pipeline for invoice_date > {start_date}")
                df_new = build_consolidated_dataframe(conn, start_date=start_date)
                if not df_new.empty:
                    with conn.begin() as c:
                        df_new.to_sql(table_name, c, if_exists="append", index=False)
                    rows_written = len(df_new)
                else:
                    rows_written = 0

        with engine.connect() as c:
            total_rows = c.execute(text(f'SELECT COUNT(*) FROM public."{table_name}";')).scalar()

        return {
            "status": "success",
            "mode": mode,
            "rows_written": rows_written,
            "total_rows": total_rows,
            "region": settings.REGION,
            "channel_filter": list(CHANNEL_WHITELIST),
        }

    except Exception as e:
        logger.exception("Error during consolidation")
        raise HTTPException(status_code=500, detail=str(e))

# -------------------------
# Run Locally
# -------------------------
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
