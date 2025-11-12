from fastapi import FastAPI, HTTPException
import pandas as pd
from sqlalchemy import text
from datetime import datetime, timedelta
from config import get_engine
import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================
# Setup logging
# =========================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)

app = FastAPI(title="Tanishq Data Processing API")

# =========================
# Decorator
# =========================
def log_time(func):
    def wrapper(*args, **kwargs):
        start = time.time()
        result = func(*args, **kwargs)
        end = time.time()
        logging.info(f"⏱ {func.__name__} executed in {end - start:.2f} seconds")
        return result
    return wrapper

# =========================
# Helper functions
# =========================
@log_time
def get_store_codes(engine):
    df_stores = pd.read_sql("SELECT storecode FROM store_master", engine)
    store_codes = df_stores['storecode'].dropna().unique().tolist()
    logging.info(f"Fetched {len(store_codes)} store codes")
    return store_codes

@log_time
def load_base_data(engine):
    # Transactions
    tx_query = """
        SELECT 
            transactionid, invoice_no, invoice_date, cardno, storecode,
            tiername, category, brand, qty, shopping_amount, eligible_amount, discountheader
        FROM transactionsdata
        WHERE LOWER(channel) = 'tanishq'
    """
    logging.info("Loading Tanishq transactions...")
    df_tx = pd.read_sql(tx_query, engine)
    logging.info(f"Loaded {len(df_tx)} transactions")
    if df_tx.empty:
        raise HTTPException(status_code=404, detail="No 'Tanishq' transactions found")

    # Member data
    member_query = """
        SELECT 
            card_no, dob, anniversary, pointbalance, enrollmentdate,
            enrollmentstorecode, firstname, lastname, mobilenumber, email, EnrollmentChannelCode
        FROM memberdata
        WHERE LOWER(EnrollmentChannelCode) IN ('tanishq','encircle','encirclewebsite')
    """
    logging.info("Loading member data...")
    df_members = pd.read_sql(member_query, engine)
    logging.info(f"Loaded {len(df_members)} member records")

    # Convert dates
    df_tx['invoice_date'] = pd.to_datetime(df_tx['invoice_date'], errors='coerce')
    df_members['dob'] = pd.to_datetime(df_members['dob'], errors='coerce')
    df_members['anniversary'] = pd.to_datetime(df_members['anniversary'], errors='coerce')

    # Lowercase columns
    df_tx.columns = df_tx.columns.str.lower()
    df_members.columns = df_members.columns.str.lower()
    return df_tx, df_members

@log_time
def preprocess_data(df_tx, df_members, store_codes_master):
    df_tx['storecode'] = df_tx['storecode'].fillna('')
    df_tx['storecode_lower'] = df_tx['storecode'].str.lower()
    valid_codes = [c.lower() for c in store_codes_master]
    df_tx_valid = df_tx[df_tx['storecode_lower'].isin(valid_codes) | df_tx['storecode_lower'].isin(['encircle','encirclewebsite'])].copy()

    df_all = df_tx_valid.merge(
        df_members[['card_no','dob','anniversary','pointbalance','enrollmentdate',
                    'enrollmentstorecode','firstname','lastname','mobilenumber','email']],
        left_on='cardno', right_on='card_no', how='left'
    )

    # Add basic columns
    df_all['net_sales'] = df_all['eligible_amount'].fillna(0)
    df_all['month'] = df_all['invoice_date'].dt.month
    df_all['year'] = df_all['invoice_date'].dt.year

    # Ensure all target columns exist
    target_cols = [
        'storecode','transactionid','invoice_no','invoice_date','cardno','tiername',
        'category','brand','qty','shopping_amount','eligible_amount','discountheader',
        'campaignname','dob','anniversary','pointbalance','enrollmentdate','enrollmentstorecode',
        'net_sales','month','year','firstname','lastname','mobilenumber','email','card_no'
    ]
    for col in target_cols:
        if col not in df_all.columns:
            df_all[col] = None
    df_all = df_all[target_cols]
    logging.info(f"Preprocessed data: {len(df_all)} rows")
    return df_all

@log_time
def fill_missing_firstnames(df_all):
    default_names = ['Aiden','Bella','Caleb','Diana','Ethan','Fiona','Gavin','Hannah',
                     'Ian','Jade','Liam','Mia','Noah','Olivia','Ryan','Sophia']
    mask = df_all['firstname'].isna() | (df_all['firstname'].str.strip() == '')
    df_all.loc[mask, 'firstname'] = pd.Series([default_names[i % len(default_names)] for i in range(mask.sum())], index=df_all.index[mask])
    logging.info(f"Filled missing firstnames: {mask.sum()} rows updated")
    return df_all

@log_time
def mask_lastnames_and_contactable(df_all):
    df_all['lastname'] = '**********'
    df_all['contactablecustomer'] = df_all['card_no'].notna() & (df_all['mobilenumber'].notna() | df_all['email'].notna())
    logging.info("Masked lastnames and updated contactablecustomer flag")
    return df_all

@log_time
def assign_campaigns(df_all):
    campaigns = ['FOD','FOD (Drops of Gold)','Pongal','Complementary Servicing JWL',
                 'Chinese New Year','Mia x FOD','Valentines Day - SG','EID Campaign - UAE',
                 "Women's Day - Qatar",'Gudi Padwa Campaign','Ugadi Campaign','Holi']
    start_date = datetime(2021, 1, 1)
    end_date = df_all['invoice_date'].max() if not df_all.empty else datetime.today()

    months = pd.date_range(start=start_date, end=end_date, freq='MS')
    campaign_schedule = { (month_start + timedelta(days=i)).date(): campaigns[j % len(campaigns)]
                         for j, month_start in enumerate(months) for i in range(7)}

    df_all['campaignname'] = df_all['invoice_date'].dt.date.map(campaign_schedule)
    df_all['is_campaign_transaction'] = df_all['campaignname'].notna()
    logging.info("Assigned campaigns based on invoice_date")
    return df_all

# =========================
# Store-wise insertion
# =========================

@log_time
def split_and_insert_by_store_parallel_optimized(df_tx, df_members, engine, store_codes_master, max_workers=4, chunksize=10000):
    import pandas as pd
    import logging
    from concurrent.futures import ThreadPoolExecutor, as_completed

    summary = []

    # Standardize column names
    df_tx.columns = df_tx.columns.str.strip().str.lower()
    df_members.columns = df_members.columns.str.strip().str.lower()

    # Rename card_no to cardno in members for merge consistency
    if 'card_no' in df_members.columns:
        df_members = df_members.rename(columns={'card_no': 'cardno'})

    store_codes = store_codes_master + ['encircle']  # include encircle

    target_cols = [
        'storecode','transactionid','invoice_no','invoice_date','cardno','tiername',
        'category','brand','qty','shopping_amount','eligible_amount','discountheader',
        'campaignname','dob','anniversary','pointbalance','enrollmentdate','enrollmentstorecode',
        'net_sales','is_birthday_purchase','is_anniversary_purchase','is_campaign_transaction',
        'month','year','avg_bill_value','firstname','lastname','contactablecustomer','mobilenumber','email'
    ]

    # Ensure datetime columns in source DataFrames
    for col in ['invoice_date', 'dob', 'anniversary', 'enrollmentdate']:
        if col in df_tx.columns:
            df_tx[col] = pd.to_datetime(df_tx[col], errors='coerce')
        if col in df_members.columns:
            df_members[col] = pd.to_datetime(df_members[col], errors='coerce')

    def process_store(store_code):
        try:
            # Filter transactions
            if store_code.lower() == 'encircle':
                df_store_tx = df_tx[df_tx['storecode'].str.lower().isin(['encircle','encirclewebsite'])].copy()
            else:
                df_store_tx = df_tx[df_tx['storecode'].str.lower() == store_code.lower()].copy()

            logging.info(f"Columns in df_store_tx before merge ({store_code}): {list(df_store_tx.columns)}")

            if df_store_tx.empty or 'cardno' not in df_store_tx.columns:
                logging.warning(f"No transactions or 'cardno' missing for {store_code}. Creating empty table.")
                df_store_all = pd.DataFrame(columns=target_cols)
            else:
                # Merge member data
                cardnos = df_store_tx['cardno'].unique()
                if 'cardno' in df_members.columns:
                    df_store_members = df_members[df_members['cardno'].isin(cardnos)].copy()
                else:
                    df_store_members = pd.DataFrame(columns=df_members.columns)

                logging.info(f"Columns in df_store_members before merge ({store_code}): {list(df_store_members.columns)}")

                merge_cols = [c for c in ['cardno','dob','anniversary','pointbalance','enrollmentdate',
                                          'enrollmentstorecode','firstname','lastname','mobilenumber','email']
                              if c in df_store_members.columns]
                df_store_all = df_store_tx.merge(df_store_members[merge_cols], on='cardno', how='left')

                # Fix duplicate _x/_y columns
                rename_map = {c: c.rstrip('_y') for c in df_store_all.columns if c.endswith('_y')}
                df_store_all = df_store_all.rename(columns=rename_map)
                df_store_all = df_store_all[[c for c in df_store_all.columns if not c.endswith('_x')]]

                logging.info(f"Columns in df_store_all after merge ({store_code}): {list(df_store_all.columns)}")

                # Ensure datetime columns exist
                for col in ['invoice_date', 'dob', 'anniversary', 'enrollmentdate']:
                    if col not in df_store_all.columns:
                        df_store_all[col] = pd.NaT
                    else:
                        df_store_all[col] = pd.to_datetime(df_store_all[col], errors='coerce')

                # Calculated columns
                df_store_all['net_sales'] = df_store_all.get('eligible_amount', 0).fillna(0)
                df_store_all['month'] = df_store_all['invoice_date'].dt.month
                df_store_all['year'] = df_store_all['invoice_date'].dt.year
                df_store_all['lastname'] = '**********'
                df_store_all['contactablecustomer'] = df_store_all['cardno'].notna() & \
                    (df_store_all.get('mobilenumber', pd.Series(False)).notna() |
                     df_store_all.get('email', pd.Series(False)).notna())

                inv_dayofyear = df_store_all['invoice_date'].dt.dayofyear
                df_store_all['is_birthday_purchase'] = (
                    df_store_all['dob'].notna() &
                    inv_dayofyear.notna() &
                    (abs(inv_dayofyear - df_store_all['dob'].dt.dayofyear) <= 15)
                )
                df_store_all['is_anniversary_purchase'] = (
                    df_store_all['anniversary'].notna() &
                    inv_dayofyear.notna() &
                    (abs(inv_dayofyear - df_store_all['anniversary'].dt.dayofyear) <= 15)
                )

                df_store_all['avg_bill_value'] = df_store_all.get('eligible_amount', 0)

                # Ensure all target columns exist
                for col in target_cols:
                    if col not in df_store_all.columns:
                        df_store_all[col] = None
                df_store_all = df_store_all[target_cols]

            # Insert into DB in smaller chunks sequentially
            table_name = f'store_transaction_{store_code}'
            with engine.connect() as conn:
                for start in range(0, len(df_store_all), chunksize):
                    df_store_all.iloc[start:start+chunksize].to_sql(
                        table_name, conn, if_exists='append' if start > 0 else 'replace',
                        index=False, method='multi'
                    )

            logging.info(f"Completed insertion for {store_code} ({len(df_store_all)} rows)")
            return {"store": store_code, "rows": len(df_store_all), "status": "Processed"}

        except Exception as e:
            logging.error(f"Error processing store {store_code}: {e}")
            return {"store": store_code, "rows": 0, "status": f"Error: {e}"}

    # Parallel execution
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {executor.submit(process_store, sc): sc for sc in store_codes}
        for future in as_completed(futures):
            summary.append(future.result())

    return summary

# =========================
# Main Process Endpoint
# =========================
@app.post("/process-tanishq-data/")
def process_tanishq_data():
    try:
        engine = get_engine()
        logging.info("Database engine created successfully")

        store_codes_master = get_store_codes(engine)
        df_tx, df_members = load_base_data(engine)

        df_all = preprocess_data(df_tx, df_members, store_codes_master)
        df_all = fill_missing_firstnames(df_all)
        df_all = mask_lastnames_and_contactable(df_all)
        df_all = assign_campaigns(df_all)
        summary = split_and_insert_by_store_parallel_optimized(df_all, df_members, engine, store_codes_master, max_workers=4)

        logging.info("All stores processed successfully")
        return {"status": "success", "message": "Full Tanishq data process completed", "summary": summary}

    except Exception as e:
        logging.error(f"Error: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
