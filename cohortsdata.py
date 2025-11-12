# app.py
from fastapi import FastAPI, HTTPException
import pandas as pd
from datetime import date, datetime
from sqlalchemy import create_engine, text
from config import get_engine

# ---------------------------
# 1️⃣ FastAPI app and DB setup
# ---------------------------
app = FastAPI(title="Cohorts Pipeline API")

engine = get_engine()

# ---------------------------
# 2️⃣ Helper: Run SQL query
# ---------------------------
def run_query(query: str) -> pd.DataFrame:
    """Execute SQL and return a DataFrame"""
    with engine.connect() as conn:
        return pd.read_sql(query, conn)


# ---------------------------
# 3️⃣ Cohort update function
# ---------------------------
def update_cohort(df_customers: pd.DataFrame, cohort_name: str, campaign_format: str = '') -> dict:
    """Compute metrics for a cohort"""
    cardnos_list = df_customers['cardno'].dropna().unique().tolist()
    if not cardnos_list:
        return None

    cardnos = str(tuple(cardnos_list)) if len(cardnos_list) > 1 else f"('{cardnos_list[0]}')"

    # Aggregate revenue and qty per card
    query = f"""
        SELECT cardno, SUM(eligible_amount) AS revenue, SUM(qty) AS qty
        FROM transactionsdata
        WHERE cardno IN {cardnos} AND eligible_amount IS NOT NULL
        GROUP BY cardno;
    """
    df_metrics = run_query(query)
    if df_metrics.empty:
        return None

    usercount = len(df_metrics)
    revenue = df_metrics['revenue'].sum()
    qty = df_metrics['qty'].sum()
    average_revenue = revenue / usercount if usercount else 0
    average_qty = qty / usercount if usercount else 0

    total_df = run_query("SELECT SUM(eligible_amount) AS total_revenue FROM transactionsdata WHERE eligible_amount IS NOT NULL;")
    total_revenue = total_df['total_revenue'][0] if not total_df.empty else 1

    contribution_percentage = (revenue / total_revenue) * 100
    avg_contribution_percentage = contribution_percentage / usercount if usercount else 0

    return {
        'cohort': cohort_name,
        'usercount': usercount,
        'revenue': round(revenue, 2),
        'averagerevenue': round(average_revenue, 2),
        'qty': round(qty, 2),
        'averageqty': round(average_qty, 2),
        'percentageofcontribution': round(contribution_percentage, 2),
        'averagetransactioncontribution': round(avg_contribution_percentage, 2),
        'campaignformat': campaign_format,
        'forecast_month': date.today()
    }


# ---------------------------
# 4️⃣ Helper functions: Birthday & Anniversary buyers
# ---------------------------
def safe_replace_year(dt, year):
    try:
        return dt.replace(year=year)
    except ValueError:
        if dt.month == 2 and dt.day == 29:
            return datetime(year, 2, 28)
        else:
            return pd.NaT


def get_birthday_buyers_fy() -> pd.DataFrame:
    today = date.today()
    fy_start = date(today.year, 4, 1)
    if today.month < 4:
        fy_start = date(today.year - 1, 4, 1)

    query = f"""
        SELECT t.cardno, t.invoice_date, m.dob, t.eligible_amount, t.qty
        FROM transactionsdata t
        JOIN memberdata m ON t.cardno = m.card_no
        WHERE t.invoice_date BETWEEN DATE '{fy_start}' AND DATE '{today}'
          AND m.dob IS NOT NULL
          AND t.eligible_amount > 0
          AND t.channel = 'tanishq'
          AND m.enrollmentchannelcode IN ('tanishq','encircle','encirclewebsite');
    """
    df = run_query(query)
    if df.empty:
        return pd.DataFrame(columns=['cardno'])

    df['invoice_date'] = pd.to_datetime(df['invoice_date'], errors='coerce')
    df['dob'] = pd.to_datetime(df['dob'], errors='coerce')
    df['adjusted_dob'] = df.apply(lambda r: safe_replace_year(r['dob'], r['invoice_date'].year), axis=1)
    df['days_diff'] = (df['invoice_date'] - df['adjusted_dob']).dt.days.abs()
    df_birthday_buyers = df[df['days_diff'] <= 15]
    return pd.DataFrame({'cardno': df_birthday_buyers['cardno'].unique()})


def get_anniversary_buyers_fy() -> pd.DataFrame:
    today = date.today()
    fy_start = date(today.year, 4, 1)
    if today.month < 4:
        fy_start = date(today.year - 1, 4, 1)

    query = f"""
        SELECT t.cardno, t.invoice_date, m.anniversary, t.eligible_amount, t.qty
        FROM transactionsdata t
        JOIN memberdata m ON t.cardno = m.card_no
        WHERE t.invoice_date BETWEEN DATE '{fy_start}' AND DATE '{today}'
          AND m.anniversary IS NOT NULL
          AND t.eligible_amount > 0
          AND t.channel = 'tanishq'
          AND m.enrollmentchannelcode IN ('tanishq','encircle','encirclewebsite');
    """
    df = run_query(query)
    if df.empty:
        return pd.DataFrame(columns=['cardno'])

    df['invoice_date'] = pd.to_datetime(df['invoice_date'], errors='coerce')
    df['anniversary'] = pd.to_datetime(df['anniversary'], errors='coerce')
    df['adjusted_anniversary'] = df.apply(lambda r: safe_replace_year(r['anniversary'], r['invoice_date'].year), axis=1)
    df['days_diff'] = (df['invoice_date'] - df['adjusted_anniversary']).dt.days.abs()
    df_anniversary_buyers = df[df['days_diff'] <= 15]
    return pd.DataFrame({'cardno': df_anniversary_buyers['cardno'].unique()})

# ---------------------------
# 5️⃣ Endpoint to populate cohorts
# ---------------------------
@app.post("/populate_cohorts")
def populate_cohorts():
    try:
        results = []

        # Birthday buyers
        df_bday = get_birthday_buyers_fy()
        row = update_cohort(df_bday, cohort_name="Birthday Buyers")
        if row:
            results.append(row)

        # Anniversary buyers
        df_anniv = get_anniversary_buyers_fy()
        row = update_cohort(df_anniv, cohort_name="Anniversary Buyers")
        if row:
            results.append(row)

        # Save to Postgres (append)
        if results:
            df_to_insert = pd.DataFrame(results)
            df_to_insert.to_sql('cohortsdata', engine, if_exists='append', index=False)

        return {"status": "success", "inserted_rows": len(results)}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
