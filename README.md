#  Store Consolidation API

FastAPI-based service to **build or incrementally update** the `store_consolidated_data` table in PostgreSQL.  
This API replicates your original Colab data pipeline — now production-ready, scalable, and automatable.

---

##  Features

-  Single endpoint: `/api/consolidate-store-data`
-  Supports **full rebuild** and **incremental updates**
-  Filters transactions by allowed channels only:
  - `all`
  - `encirclewebsite`
  - `tanishq`
-  Adds **region** as the first column (from `.env`)
-  Updates only **new data** (does not reprocess entire dataset)
-  Writes directly to PostgreSQL as `store_consolidated_data`
-  Uses chunked loading for performance
-  Built with:
  - FastAPI
  - SQLAlchemy
  - Pandas
  - Psycopg2

---

##  Folder Structure

├── store_pipeline_api.py # Main FastAPI service
├── requirements.txt # Python dependencies
├── .env # Environment configuration
└── README.md # Documentation


##  Setup Instructions

### 1️ Create & Activate Virtual Environment
```bash
python3 -m venv .venv
source .venv/bin/activate    # Linux / Mac
# or
.venv\Scripts\activate       # Windows


##  Run command

### uvicorn store_pipeline_api:app --reload --port 8000
