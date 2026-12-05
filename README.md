# StudioFlow Pipeline

An Apache Airflow-based data engineering project for ingesting, transforming, and validating revenue and capacity datasets using PostgreSQL.

## Tech Stack

- Apache Airflow 3.4.0
- PostgreSQL 16
- Redis 7.2
- CeleryExecutor
- Python
- Docker Compose

## Project Structure

```text
studioflow-pipeline/
├── config/
├── dags/
|   ├── lib/
│   |   └── studioflow_common.py
│   ├── studioflow_ingestion.py
│   ├── studioflow_revenue.py
│   └── studioflow_capacity.py
├── seeds/
│   ├── customers.csv
│   ├── application_transactions.csv
│   ├── manual_adjustments.csv
│   ├── fx_rates.csv
│   ├── finance_control_totals.csv
│   └── capacity_records.csv
├── docker-compose.yaml
└── README.md
```

## Pipeline Overview

The project consists of three independent Airflow DAGs:

| DAG | Description |
|---|---|
| `studioflow_ingestion` | Validates CSV files and loads source data into PostgreSQL raw schema. |
| `studioflow_revenue` | Cleans transaction data, builds revenue events, generates monthly revenue mart, and performs finance reconciliation. |
| `studioflow_capacity` | Builds a unified capacity mart using versioned metric definitions. |

### Data Flow

```text
CSV Source Files
       |
       v
   Raw Schema
       |
       v
    Staging
       |
       v
   Analytics
       |
       +----------------------+
       |                      |
       v                      v
 Monthly Revenue Mart   Unified Capacity Mart
       |
       v
 Finance Reconciliation
```

## Getting Started

This project uses the official Apache Airflow Docker Compose configuration.

### Prerequisites

- Docker Engine
- Docker Compose v2
- Git

### 1. Clone the repository

```bash
git clone https://github.com/ardfahriarr/studioflow-pipeline.git

cd studioflow-pipeline
```

### 2. Download the official Airflow Docker Compose file

```bash
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/3.4.0/docker-compose.yaml'
```

### 3. Prepare directories and environment

```bash
mkdir -p dags logs plugins config lib seeds

echo -e "AIRFLOW_UID=$(id -u)" > .env
```

### 4. Initialize Airflow

```bash
docker compose up airflow-init
```

### 5. Start services

```bash
docker compose up -d
```

Access the Airflow UI:

http://localhost:8080

Default credentials:

- Username: `airflow`
- Password: `airflow`

## Data Quality & Validation

The pipeline implements several data quality checks:

- Source file and CSV header validation.
- Invalid CSV rows quarantine.
- Transaction deduplication.
- Revenue event validation.
- Monthly finance reconciliation with a USD 0.01 tolerance.
- Capacity metric version handling.

## Notes

- DAGs are manually triggered (`schedule=None`).
- The ingestion process uses a full refresh strategy.
- PostgreSQL connection ID: `studioflow_postgres`.
- Seed CSV files must be available under `/opt/airflow/seeds`.
- This setup follows the official Apache Airflow Docker Compose quick-start and is intended for development and learning purposes.

## References

- [Apache Airflow Documentation](https://airflow.apache.org/docs/apache-airflow/3.4.0/)
- [Official Airflow Docker Compose Setup](https://airflow.apache.org/docs/apache-airflow/3.4.0/howto/docker-compose/index.html)

## Author

[ardfahriarr](https://github.com/ardfahriarr)