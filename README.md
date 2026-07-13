# End-to-End eCommerce Data Pipeline: Multi-Source Ingestion & Medallion Architecture on Snowflake

## Project Overview
This project implements a comprehensive data engineering pipeline designed to handle fragmented data from multiple sources in a simulated eCommerce environment. The architecture utilizes the **Medallion Architecture** (Bronze, Silver, and Gold layers) within a **Snowflake Data Warehouse**. The pipeline automates the extraction, loading, and transformation (ELT) of data from three distinct technologies: REST APIs with live streaming simulation, hourly generated CSV files, and relational databases (MSSQL).

## System Architecture
The architecture is designed to handle large-scale data integration by connecting heterogeneous sources into a centralized cloud data warehouse, ensuring high availability and data consistency.

![System Architecture](docs/architecture_diagram.png)

1. **Data Sources**: Fragmented data including hourly CSV dumps for orders, a FastAPI-based payment stream, and dual Microsoft SQL Server instances for customer and inventory data.
2. **Orchestration**: Managed by Apache Airflow (via Astro CLI) to handle parallel task execution and complex dependencies.
3. **Data Warehouse**: Snowflake used for storage and compute across Bronze, Silver, and Gold schemas.
4. **Transformation Logic**: ELT approach using Snowflake SQL for data cleansing, JSON flattening, and business logic materialization.

## Data Pipeline Stages

### 1. Multi-Source Data Ingestion (Bronze Layer)

The ingestion process is orchestrated by Apache Airflow to ensure data integrity and lineage across diverse source systems.

**A. Hourly CSV Production (Orders)**

I developed a Python-based generator (`orders/generate_orders.py`) that simulates a legacy system by producing hourly CSV files. This script is designed to introduce real-world data quality challenges, such as schema drift and occasional missing values, to test the pipeline's robustness.
* **Mechanism**: Airflow utilizes a Snowflake Stage and the `COPY INTO` command for high-performance bulk loading.

**B. Watermark-Based API Ingestion (Payments)**
    
To simulate a modern payment gateway, I implemented a **Live Payment Stream** using FastAPI (`payments/payment_api.py`). 
* **Incremental Logic**: To optimize resources, the system implements a **Watermark** pattern. Each Airflow execution queries Snowflake for the latest transaction timestamp and requests only subsequent records from the API using a `?since=` parameter, ensuring exactly-once ingestion.

**C. Relational Database Integration (MSSQL)**

Two SQL Server instances store Customer master data and Product inventory. 
* **CDC (Change Data Capture)**: I developed a simulator (`simulate_updates.py`) to mimic live updates in the source databases. The ingestion pipeline performs incremental loads based on `updated_at` columns, ensuring that only modified customer profiles or stock movements are synchronized with Snowflake.

### 2. Data Standardization (Silver Layer)

Data in the Bronze layer is refined using Snowflake Views. This stage focuses on transforming raw data into a standardized format for analytical consumption.
* **JSON Flattening**: Semi-structured data from the API (stored in `VARIANT` columns) is parsed and flattened into relational attributes.
* **Data Cleansing**: Implemented logic to handle null values from CSV sources and standardized disparate timestamp formats into a unified UTC standard.
* **Deduplication**: Applied window functions (`ROW_NUMBER`) to the SQL Server data to ensure only the most recent record state is utilized.

### 3. Business Intelligence Modeling (Gold Layer)

The Gold Layer serves as the finalized analytical layer where disparate datasets are unified.
* **Unified Fact Table**: I engineered the `fact_sales` table which integrates Orders, Payments, Customers, and Inventory data.
* **Temporal Joining**: Implemented advanced join logic to correlate Orders with Payments based on a temporal window (fuzzy join), as the payment API lacks a direct foreign key reference to orders.

## Technical Stack

* **Orchestration**: Apache Airflow (Astro CLI)
* **Cloud Data Warehouse**: Snowflake
* **Databases**: Microsoft SQL Server (MSSQL)
* **Source Frameworks**: FastAPI (REST API), Python (CSV Generation)
* **Infrastructure**: Docker & Docker Compose
* **Languages**: Python, SQL

## Getting Started

Follow these instructions to set up the environment and run the pipeline locally.

### Prerequisites
- **Docker Desktop**: Required to run containerized services.
- **Astro CLI**: Necessary for managing the Airflow environment.
- **Python 3.9+**: For running local data simulators.
- **Snowflake Account**: A trial or enterprise account to host the data warehouse.

### 1. Environment Setup
1. Clone the repository:
   ```bash
   git clone https://github.com/nyy223/airflow-snowflake-medallion-pipeline.git
   cd airflow-snowflake-medallion-pipeline
   ```
2. Start the Airflow and SQL Server stack:
   ```bash 
   astro dev start
   ```
3. Initialize the source databases (MSSQL) with seed data:
   ```bash
   # Initialize Customers Database
    docker exec -i customers_db /opt/mssql-tools18/bin/sqlcmd -S 127.0.0.1 -U sa -P 'password' -C < sql_source/init_customers.sql

    # Initialize Inventory Database
    docker exec -i inventory_db /opt/mssql-tools18/bin/sqlcmd -S 127.0.0.1 -U sa -P 'password' -C < sql_source/init_inventory.sql
    ```
### 2. Snowflake Configuration
Log in to your Snowflake console and execute the DDL scripts provided in the documentation to create the database (`ECOM_RAW`), required schemas (`API_PAYMENTS`, `CSV_ORDERS`, `SQL_CUSTOMERS`, `MARTS`), and landing tables.

### 3. Airflow Connections
Access the Airflow UI at `http://localhost:8080` (default credentials: `admin/admin`) and configure the following connections:
- `snowflake_conn`: Snowflake connection using your account credentials.
- `mssql_customers`: Host: `host.docker.internal`, Port: `1433`, Schema: `CustomersDB`.
- `mssql_inventory`: Host: `host.docker.internal`, Port: `1434`, Schema: `InventoryDB`.
- `payment_api`: Host: `http://host.docker.internal`, Port: `8000`.

### 4. Running Simulators
To simulate live data streams, open three separate terminals and run:
1. Payment API: `uvicorn payments.payment_api:app --port 8000`
2. SQL Updates: `python sql_source/simulate_updates.py`
3. CSV Production: `python orders/generate_orders.py --backfill 24`

Once the simulators are active, trigger the `master_dag` from the Airflow UI to begin the end-to-end process.

## Repository Structure

```bash
.
├── dags/                       # Airflow DAGs for Ingestion and Orchestration
│   ├── ingest_api_payments.py  # Incremental API Ingestion logic
│   ├── ingest_csv_orders.py    # Bulk CSV Loading logic
│   ├── ingest_sql_databases.py # SQL Server CDC logic
│   └── master_dag.py           # Master Orchestrator DAG
├── include/                    # Data landing zone and shared resources
├── orders/                     
│   └── generate_orders.py      # Script for producing hourly CSV files
├── payments/                   
│   └── payment_api.py          # FastAPI live payment stream simulation
├── sql_source/                 
│   ├── init_customers.sql      # SQL Server initialization for customers
│   ├── init_inventory.sql      # SQL Server initialization for inventory
│   └── simulate_updates.py     # SQL Server live data update simulator
├── tests/                      # Unit tests for pipeline logic
├── Dockerfile                  # Airflow custom build configuration
├── docker-compose.override.yml # MSSQL services configuration
├── packages.txt                # OS-level dependencies
├── requirements.txt            # Python-level dependencies
```
## Implementation Details
For a detailed look at the orchestration logs, incremental loading evidence, and Snowflake environment screenshots, please refer to the [Project Implementation](implementation.md) document.