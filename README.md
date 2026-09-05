# 🌾 Indian Crop & Environment Analytics Platform

An end-to-end data engineering pipeline that integrates historical Indian crop production data (1997–2020), weather observations, and Air Quality Index (AQI) metrics into a PostgreSQL Data Warehouse. The pipeline is orchestrated by **Apache Airflow**, transformed via **dbt**, and served through an interactive **Streamlit** dashboard for policy and investment analysis.

---

## 🎯 Architectural Problem & Solution

A common challenge in data engineering is combining mismatched temporal and geographical grains (e.g., daily city-level weather vs. yearly state-level crop yields). 

This project solves temporal and geographical mismatch by:
1. **Geospatial Mapping**: Using dbt seeds to map 26 distinct monitoring cities to their corresponding Indian states.
2. **Grain Alignment (`state × year`)**: Aggregating daily weather and daily AQI data into yearly state-level metrics in the dbt intermediate layer to allow for 1:1 joins with crop data.
3. **Data Integrity & Imputation**: Implementing strict mathematical evaluation (Percentile Ranking) to prevent extreme environmental outliers from distorting state-to-state comparisons, and deliberately disqualifying states with missing data rather than artificially redistributing weights.

---

## 🏗️ System Architecture

```text
┌────────────────────────────────────────────────────────────────────────┐
│  Data Sources                                                          │
│  - Historical Crop Production CSV (1997-2020, state x crop x year)      │
│  - CPCB AQI Dataset (2015-2020, city x day)                            │
│  - Meteostat Weather API (Historical, state x day)                     │
│  - OpenWeatherMap API (Live Real-time Feed)                            │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
    ┌───────────────────────────────┼───────────────────────────────┐
    │ PySpark Batch Ingestion       │ PySpark Enrichment Load       │ Python Client
    ▼                               ▼                               ▼
┌────────────────────────────────────────────────────────────────────────┐
│  PostgreSQL Data Warehouse — Raw Staging Layer                         │
│  ├── public_staging.stg_crop_production                                │
│  ├── public_staging.stg_aqi_daily                                      │
│  └── public_staging.stg_weather_daily                                  │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │ Airflow DAG Orchestration
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│  dbt Core — Transformations & Dimensional Modeling                     │
│                                                                        │
│  Intermediate (Grain Alignment)                                        │
│  ├── int_weather_yearly     ← Daily -> Yearly state aggregation        │
│  ├── int_aqi_yearly         ← Daily -> Yearly state aggregation        │
│  └── int_crop_yearly        ← State x Year crop metrics summary        │
│                                                                        │
│  Analytical Marts (Business Logic)                                     │
│  ├── mart_crop_diversity    ← Herfindahl-Hirschman Index (HHI) logic   │
│  ├── mart_pollution_trend   ← Pre-COVID (2015-2019) AQI trajectories   │
│  └── mart_investment_hotspot ← Composite multi-factor percentile score │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼
┌────────────────────────────────────────────────────────────────────────┐
│  Interactive Streamlit Dashboard (streamlit_app.py)                    │
│  - Investment View: Dynamic weight sliders recalculating scores live.  │
│  - Policy View: Identifies Monoculture risk and Infrastructure gaps.   │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 🛠️ Core Technologies

| Component | Technology | Engineering Features Highlighted |
|---|---|---|
| **Data Ingestion** | PySpark 3.5, Python 3.12 | Explicit `StructType` schemas, safe numeric casting, `is_valid` quality flags, `_loaded_at` metadata. |
| **Orchestration** | Apache Airflow 2.5 | Dockerized deployment, parallel task execution, custom `PostgresOperator` validation, automated dbt execution. |
| **Data Warehouse** | PostgreSQL 15 | Star Schema design, strict data typing, robust query execution. |
| **Transformations** | dbt Core 1.8 | Modular 4-tier architecture (Staging → Intermediate → Facts → Marts). |
| **Data Quality** | dbt tests | `unique`, `not_null`, referential integrity `relationships` tests executed on every run. |
| **Presentation** | Streamlit, Plotly | Interactive UI, dynamic Pandas recalculation, custom CSS styling. |

---

## 📊 Analytical Highlights & Business Logic

1. **`mart_crop_diversity` (Monoculture Risk)**: Calculates the economic diversity of each state's agricultural portfolio using the Herfindahl-Hirschman Index (HHI). High HHI indicates dangerous reliance on a single crop (e.g., Sugarcane in Maharashtra).
2. **`mart_pollution_trend` (Policy Accountability)**: Calculates year-over-year changes in AQI. **Crucially, this logic explicitly excludes 2020 lockdown data** to expose the true trajectory of pre-COVID air quality governance.
3. **`mart_investment_hotspot` (Dynamic Scoring)**: Ranks states based on Yield, Diversity, Rainfall, and AQI using Percentile Ranking (`PERCENT_RANK()`) rather than Min-Max normalization to prevent outlier distortion.

---

## 🚀 How to Run Locally

### 1. Prerequisites
- Docker Desktop
- Python 3.12+

### 2. Launch the Infrastructure (Airflow + Postgres)
```bash
docker compose up -d
```
Access the Airflow UI at `http://localhost:8080` (login: `airflow` / `airflow`).

### 3. Execute the Ingestion Scripts (Inside Airflow Worker)
```bash
docker exec -it de-airflow-worker-1 bash
python /opt/airflow/scripts/spark_load_crop.py
python /opt/airflow/scripts/spark_load_aqi.py
python /opt/airflow/scripts/load_weather.py
```

### 4. Run dbt Transformations & Tests
```bash
cd /opt/airflow/Dbt_practice
dbt seed --profiles-dir .
dbt run --profiles-dir .
dbt test --profiles-dir .
```

### 5. Launch the Streamlit Dashboard
Open a new terminal on your host machine:
```bash
pip install streamlit plotly pandas psycopg2-binary
streamlit run streamlit_app.py
```

### 6. View dbt Documentation & Lineage
To view the automatically generated interactive dbt documentation and DAG lineage graph:
```bash
docker exec -it de-airflow-worker-1 bash -c "cd /opt/airflow/Dbt_practice && dbt docs generate --profiles-dir ."
docker exec -it de-airflow-worker-1 bash -c "cd /opt/airflow/Dbt_practice && dbt docs serve --profiles-dir . --port 8081"
```
Then navigate your browser to `http://localhost:8081`.

---

## 🛣️ Future Roadmap: Overcoming Historical Data Gaps

Currently, the pipeline flags states like Maharashtra and West Bengal as having "Historical Data Gaps" because the underlying static Kaggle dataset did not begin tracking those sensors until 2018. 

**Next Steps to resolve this:**
*   Develop a custom Python ingestor utilizing `BeautifulSoup4` or the `OpenAQ API` to scrape historical AQI data directly from the Indian Central Pollution Control Board (CPCB) portal.
*   Deploy an Airflow Backfill DAG to extract data from 2015-2017 for missing cities, load it into `public_staging.stg_aqi_daily`, and trigger a `dbt run` to automatically recalculate and backfill the dashboard history.
