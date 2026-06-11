# Supply Chain Intelligence Platform - Technical Documentation

An enterprise-grade, end-to-end Data Engineering and Analytics platform utilizing PySpark, Parquet Data Lake, a PostgreSQL Star Schema Data Warehouse, and a Streamlit Executive Dashboard.

---

## 1. Architectural Architecture Overview

The platform uses a layered modern data stack architecture running on local resources without requiring administrative privileges:

```mermaid
graph TD
    A[Raw Data: DataCoSupplyChainDataset.csv 95MB] --> B[PySpark Ingestion Engine]
    B --> C[Data Governance & Quality Analyzer]
    C --> D[Standardization & Cleaning Layer]
    D --> E[Star Schema Modelling Layer]
    E --> F[Parquet Data Lake Zone: Partitioned by Year]
    E --> G[PostgreSQL Data Warehouse: Port 5433]
    G --> H[SQL KPI Analytical Validation]
    G --> I[Streamlit Interactive Dashboard]
    F --> I
```

1. **Ingestion & Data Governance:** The 95MB raw dataset is read by PySpark (leveraging the local JRE and Hadoop Windows binaries). The data is audited through a comprehensive **Data Governance Analyzer** to generate a data quality report before transformation.
2. **Transformation & Processing (Silver Layer):** Columns are cleaned, dates standardized, and logical supply chain metrics synthesized.
3. **Data Lake (Parquet Zone):** The clean, dimensional tables are written as Parquet files. The fact table is partitioned by `year` to optimize big data query execution.
4. **Data Warehouse (Gold Layer):** Data is loaded into a local portable PostgreSQL server (running on port `5433`). 
5. **Dashboard Visualizations (Presentation Layer):** A dark-themed, glassmorphic Streamlit web application connects directly to the PostgreSQL instance to serve interactive KPIs, geo-maps, trend lines, and governance logs.

---

## 2. Directory Structure

The workspace is organized logically to separate raw/processed data, configuration binaries, execution scripts, and frontend assets:

```text
Delloite Project/
├── app/
│   ├── dashboard.py         # Streamlit Application logic
│   └── styles.css           # Custom dark mode glassmorphism CSS
├── data/
│   ├── raw/
│   │   └── DataCoSupplyChainDataset.csv  # Raw dataset (95MB)
│   └── processed/           # Parquet Data Lake zone
│       ├── customer/
│       ├── date/
│       ├── market/
│       ├── orders/          # Partitioned by year
│       ├── product/
│       └── shipping/
├── hadoop/
│   └── bin/                 # winutils.exe and hadoop.dll for Windows Spark compatibility
├── postgres/                # Portable PostgreSQL binaries and active cluster
│   ├── bin/                 # pg_ctl.exe, postgres.exe, createdb.exe
│   ├── data/                # Active PostgreSQL database storage
│   └── server.log           # PostgreSQL runtime logging
├── reports/
│   ├── data_quality_report.json  # Structured quality check logs
│   └── data_quality_report.md    # Formatted markdown executive report
├── requirements.txt         # Required Python packages
└── scripts/
    ├── data_governance.py   # Data Quality rules and scoring system
    ├── db_setup.sql         # DDL Star Schema script (tables, primary/foreign keys, indexes)
    ├── download_postgres.py # Downloads & configures the database cluster
    ├── download_winutils.py # Downloads Hadoop binaries for Spark compatibility
    ├── etl_pipeline.py      # Core PySpark extraction, modeling, lake/warehouse loading
    └── run_sql_kpis.py      # Validation script executing raw SQL analytical queries
```

---

## 3. Detailed File Roles & Logic

### 1. Infrastructure & Utility Scripts

*   **[download_winutils.py](file:///c:/Users/agraw/Desktop/Delloite%20Project/scripts/download_winutils.py)**
    *   **Role:** Resolves PySpark shell compatibility warnings on Windows.
    *   **Logic:** Downloads `winutils.exe` and `hadoop.dll` (Hadoop v3.0.0 binary builds) from a trusted repository and structures them inside `hadoop/bin/`. It sets the `HADOOP_HOME` environment variable programmatically inside Python.
*   **[download_postgres.py](file:///c:/Users/agraw/Desktop/Delloite%20Project/scripts/download_postgres.py)**
    *   **Role:** Sets up the zero-install PostgreSQL instance.
    *   **Logic:** Downloads the EnterpriseDB PostgreSQL 16.2 binaries ZIP, extracts them into `postgres/`, and runs `initdb.exe` to configure a clean, passwordless database cluster inside `postgres/data/`. It specifies a local connection interface listening strictly on port `5433` (preventing clashes with standard system postgres installations).

### 2. Schema Definition & Setup

*   **[db_setup.sql](file:///c:/Users/agraw/Desktop/Delloite%20Project/scripts/db_setup.sql)**
    *   **Role:** Defines the target Star Schema relational model.
    *   **Logic:** Creates five dimension tables and one central fact table:
        *   `DimCustomer`: Stores customer profile attributes (segments, address, country).
        *   `DimProduct`: Stores product pricing, categories, and department categories.
        *   `DimMarket`: Stores unique geographical order region combinations.
        *   `DimShipping`: Stores shipping methods, delivery statuses, and late delivery risks.
        *   `DimDate`: Pre-calculates integer `date_key` (YYYYMMDD), months, quarters, and days.
        *   `FactOrders`: Stores order transactional measures (sales, net revenue, quantity, profit, shipping costs, days of transit) referencing the dimension keys.
    *   **Indexes:** Includes B-Tree performance indexes on primary/foreign keys and high-cardinality filters (`idx_fact_orders_revenue`, `idx_dim_customer_city`, `idx_dim_product_category`) to optimize join latency.

### 3. Data Ingestion & Governance Modules

*   **[data_governance.py](file:///c:/Users/agraw/Desktop/Delloite%20Project/scripts/data_governance.py)**
    *   **Role:** Executes data quality checks and computes an overall Data Quality (DQ) Score.
    *   **Logic:** Defines a `DataGovernanceAnalyzer` class that executes five core checks:
        *   **Null Checks:** Scans every column for missing records and calculates rates.
        *   **Duplicate Checks:** Evaluates uniqueness of the Primary Key (`Order Item Id`).
        *   **Chronology check:** Ensures that shipping timestamp is greater than or equal to order timestamp.
        *   **Logical constraints:** Verifies that quantities are greater than zero, and gross/net sales values are positive.
        *   **Key Field Null checks:** Validates that core ID keys contain no nulls.
    *   **Scoring Matrix:** Computes a score out of 100 applying penalties:
        *   Null values: Max -25 points.
        *   Duplicates: Max -25 points.
        *   Data Integrity (chronology/logical limits): Max -50 points.
    *   **Reports:** Outputs structured reports in JSON and Markdown formats (`reports/data_quality_report.md`).
*   **[etl_pipeline.py](file:///c:/Users/agraw/Desktop/Delloite%20Project/scripts/etl_pipeline.py)**
    *   **Role:** The core PySpark engine coordinating extraction, processing, and ingestion.
    *   **Logic:**
        1.  **Schema Check (`check_and_setup_schema`):** Connects to PostgreSQL using `psycopg2`. Checks if `factorders` exists; if not, reads and executes `db_setup.sql` to initialize the database tables.
        2.  **Spark Session Init (`init_spark`):** Instantiates a local Spark Context dynamically pulling the PostgreSQL JDBC driver maven package (`org.postgresql:postgresql:42.7.2`).
        3.  **Extraction:** Reads `DataCoSupplyChainDataset.csv` using the `iso-8859-1` charset.
        4.  **Governance Auditing:** Passes the dataframe to `run_governance_checks` to generate the quality scores.
        5.  **Transformations (`clean_and_transform`):** Parses raw strings into standard Timestamps, synthesizes **Shipping Cost** (Same Day=$20, First Class=$15, Second Class=$10, Standard=$5 multiplied by quantity), fills null address/name fields with defaults, and casts numbers.
        6.  **Star Schema Building (`build_dimensions_and_fact`):** Extracts unique records to form Spark DataFrames for `DimCustomer`, `DimProduct`, `DimMarket` (generating keys), `DimShipping` (generating keys), and `DimDate`. Joins dimensions back to create the unified `FactOrders` matching foreign keys.
        7.  **Parquet Storage (`save_to_data_lake`):** Writes dimensions to Parquet, and writes `FactOrders` partitioned by the `year` column.
        8.  **Data Warehouse loading (`load_to_database`):** Executes `TRUNCATE TABLE ... CASCADE` via `psycopg2` to clear previous loads without dropping schema constraints, then appends the data frames into PostgreSQL using JDBC.

### 4. Verification & Validation Scripts

*   **[run_sql_kpis.py](file:///c:/Users/agraw/Desktop/Delloite%20Project/scripts/run_sql_kpis.py)**
    *   **Role:** Database validation runner.
    *   **Logic:** Connects to PostgreSQL, parses `sql_kpis.sql`, splits it into individual SQL queries, runs each, and prints query names, column headers, row counts, and the first 5 records of each result.

*   **[sql_kpis.sql](file:///c:/Users/agraw/Desktop/Delloite%20Project/scripts/sql_kpis.sql)**
    *   **Role:** Contains SQL analytical queries to audit warehouse numbers:
        *   `KPI: Executive Performance Overview`: Aggregates overall sales, revenue, profit, margin, and order count.
        *   `KPI: Revenue & Rank by Product Category`: Dense Rank by revenue to find top product categories.
        *   `KPI: Shipping Mode Efficiency`: Calculates total shipments, average actual shipping days vs scheduled shipping days, late deliveries, late delivery rates, and total shipping costs.
        *   `KPI: Region & Market Performance`: Aggregates order count, revenue, average shipping days, and scheduled buffer days.
        *   `KPI: Top 3 Customers per Segment`: Ranks customers within Consumer, Corporate, and Home Office segments by total spent using a window partition.
        *   `KPI: Top 10 Best-Selling Products`: Aggregates volume, revenue, profit, and margin.
        *   `KPI: Month-over-Month Revenue Growth`: Uses `LAG` to calculate monthly revenue differences and growth rates.
        *   `Query Execution Plan Analysis`: Runs `EXPLAIN ANALYZE` on a complex 4-way join to verify index utilization and filter execution times.

### 5. Frontend Analytics Application

*   **[app/dashboard.py](file:///c:/Users/agraw/Desktop/Delloite%20Project/app/dashboard.py)**
    *   **Role:** Streamlit dashboard web application.
    *   **Logic:**
        *   **DB Check:** Automatically displays a pending message if the ETL pipeline hasn't run or completed yet.
        *   **Filters:** Sidebar contains dropdown boxes for **Year**, **Market Name**, and **Order Region**, populated directly from the database. It constructs dynamic SQL `WHERE` clauses based on selections to filter all dashboard charts in real-time.
        *   **Tabs:**
            1.  *Executive View:* Shows Gross Sales, Net Revenue, Profit, Margin, and Orders. Displays a monthly revenue/profit trend chart, an order status donut chart, and a Global Sales Choropleth map.
            2.  *Supply Chain View:* Displays shipments, late delivery rates, average transit times, grouped bar chart comparing actual vs scheduled shipping days by mode, and a horizontal bar chart displaying late delivery risk percentages by market region.
            3.  *Product & Customer View:* Displays a horizontal bar chart of top-selling items colored by profit margins, segment distribution pie chart, and a combined dual-axis category volume vs margin chart.
            4.  *Data Governance View:* Renders the Data Quality Score and Grade. Shows penalty metrics (Null, duplicates, and integrity deductions), a details log table showing status (PASS/FAIL) of rules, and a bar chart showing column-level missing rates.

*   **[app/styles.css](file:///c:/Users/agraw/Desktop/Delloite%20Project/app/styles.css)**
    *   **Role:** Dashboard visual design stylesheet.
    *   **Logic:**
        *   Imports modern fonts: *Plus Jakarta Sans* (main UI text) and *Outfit* (headers, numeric KPIs).
        *   Applies a dark radial gradient background (`#0b0f19`).
        *   Uses **Glassmorphism** for containers and KPI metric cards (translucent dark panels with light borders: `backdrop-filter: blur(12px) saturate(180%)`).
        *   Configures premium transitions (hover shifts up `4px` and shows an indigo glow shadow `box-shadow: 0 12px 40px rgba(99, 102, 241, 0.15)`).

---

## 4. Run & Execution Guide

Follow these steps to initialize, load, and run the platform:

### Step 1: Start the PostgreSQL Database Server
Ensure the local database server is active:
```powershell
postgres\bin\postgres.exe -D postgres\data -p 5433
```
*(Leave this console process running in the background).*

### Step 2: Run the PySpark ETL Pipeline
Run the pipeline to process, validate, and load the data:
```powershell
python scripts/etl_pipeline.py
```
*   *Output:* Automatically runs data governance checks, saves Parquet data lake files under `data/processed/`, initializes table structures in `supply_chain_db`, and inserts all transformed records.

### Step 3: Run Database Analytical Queries (Optional Audit)
Verify table counts and view pre-computed business intelligence stats:
```powershell
python scripts/run_sql_kpis.py
```
*   *Output:* Prints formatted analytical results (M-o-M growth, shipping modes, customer ranks) and shows index usage metrics.

### Step 4: Start the Streamlit Analytics Dashboard
Launch the interactive dashboard portal:
```powershell
streamlit run app/dashboard.py
```
*   *Output:* Serves the dashboard on [http://localhost:8501](http://localhost:8501) and opens it in your default browser.

---

## 5. Verified Data Quality and Warehouse Metrics

The ETL pipeline successfully loaded the **65,752 unique orders** representing **180,519 order line items** into the database. Below are the verified metrics retrieved from the database queries:

### Data Quality Score Card
*   **Ingested Records:** 180,519
*   **Duplicate Records:** 0 (Primary Key uniqueness fully maintained)
*   **Chronological Date Violations:** 0 (All shipping dates are validated as after order dates)
*   **Overall Data Quality Score:** **96.52 / 100** (Grade: **A**, Status: **PASS**)
*   **Highest Column Null Rate:** `Product Description` and `Order Zipcode` (handled by down-stream defaults)

### Executive Financials
*   **Total Gross Sales:** **$36,784,734.31**
*   **Total Net Revenue:** **$33,054,402.04**
*   **Total Profit:** **$3,966,902.97**
*   **Overall Profit Margin:** **12.00%**
*   **Unique Orders Count:** **65,752**

### Top Product Categories by Revenue
1.  **Fishing:** $6,226,935.12 (Profit: $756,220.76)
2.  **Cleats:** $3,982,856.45 (Profit: $494,636.92)
3.  **Camping & Hiking:** $3,700,783.54 (Profit: $427,455.57)
4.  **Cardio Equipment:** $3,320,250.72 (Profit: $383,011.10)
5.  **Women's Apparel:** $2,828,708.50 (Profit: $350,421.03)

### Shipping Mode Efficiency and Late Deliveries
*   **Second Class:** 35,216 shipments, average actual shipping time: **3.99 days** (Scheduled: 2.00 days) | **Late delivery rate: 76.63%**
*   **First Class:** 27,814 shipments, average actual shipping time: **2.00 days** (Scheduled: 1.00 days) | **Late delivery rate: 95.32%** (Highest delay risk)
*   **Same Day:** 9,737 shipments, average actual shipping time: **0.48 days** (Scheduled: 0.00 days) | **Late delivery rate: 45.74%**
*   **Standard Class:** 107,752 shipments, average actual shipping time: **4.00 days** (Scheduled: 4.00 days) | **Late delivery rate: 38.07%** (Most efficient scheduled matching)
