# Submission — StudioFlow Pipeline

**Active time spent:** 12 hours

**Recorded end-to-end demo:** 

**Technical response video (five questions):**

## 1. What I built

I built a PostgreSQL-based data pipeline orchestrated by Apache Airflow, using the official Apache Airflow 3.4.0 Docker Compose quick-start as the execution environment. The implementation is split into three manually triggered DAGs: `studioflow_ingestion` loads six supplied CSV datasets into the `raw` schema, `studioflow_revenue` cleans application transactions and builds revenue events and a monthly revenue mart, and `studioflow_capacity` creates a unified capacity mart that preserves owner type, metric unit, logic version, and source lineage. The pipeline includes source-file validation, malformed-row quarantine, source-version handling, monthly FX conversion, a timestamp-safe PostgreSQL function, and a Finance reconciliation gate.

## 2. How to reproduce the core result

### Prerequisites

- Docker Engine
- Docker Compose v2
- Git
- At least 4 GB RAM available to Docker
- The repository's six source CSV files under `seeds/`

### Setup

Clone the repository:

```bash
git clone https://github.com/ardfahriarr/studioflow-pipeline.git
cd studioflow-pipeline
```

Download the official Apache Airflow 3.4.0 Docker Compose file:

```bash
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/3.4.0/docker-compose.yaml'
```

Prepare the directories and Airflow UID:

```bash
mkdir -p dags logs plugins config seeds
echo -e "AIRFLOW_UID=$(id -u)" > .env
```

The project code expects the source files at `/opt/airflow/seeds` and imports `lib.studioflow_common`. Ensure the official Compose volume configuration makes `./seeds` available at `/opt/airflow/seeds` to the Airflow containers, and that `lib.studioflow_common` is on the Airflow Python path (for example, place `studioflow_common.py` in an importable `dags/lib/` package). Keep the official Compose configuration otherwise unchanged.

Initialize and start Airflow:

```bash
docker compose up airflow-init
docker compose up -d
docker compose ps
```

Create the Airflow connection required by the DAGs in **Admin → Connections**:

| Field | Value |
|---|---|
| Connection Id | `studioflow_postgres` |
| Connection Type | `Postgres` |
| Host | `postgres` |
| Database / Schema | `airflow` |
| Port | `5432` |
| Login / Password | Use the local values from the official Compose quick-start |

Do not commit credentials or `.env` files. The connection above is for the local development environment only.

### First end-to-end pipeline run

The DAGs are manually triggered (`schedule=None`). Run them in this order, waiting for each DAG to finish before starting the next:

```bash
docker compose exec airflow-scheduler airflow dags trigger studioflow_ingestion
docker compose exec airflow-scheduler airflow dags trigger studioflow_revenue
docker compose exec airflow-scheduler airflow dags trigger studioflow_capacity
```

`studioflow_revenue` builds its mart before running the final reconciliation task. With the latest observed dataset run, the reconciliation task fails because five monthly variances exceed the USD 0.01 tolerance; see Section 3.

### Second end-to-end pipeline run

Repeat the same sequence after the first run has completed:

```bash
docker compose exec airflow-scheduler airflow dags trigger studioflow_ingestion
docker compose exec airflow-scheduler airflow dags trigger studioflow_revenue
docker compose exec airflow-scheduler airflow dags trigger studioflow_capacity
```

The implementation uses full-refresh operations (`TRUNCATE`, `DROP TABLE IF EXISTS`, and table rebuilds) so that the same input can be reprocessed. A before/after comparison of accepted business facts should still be recorded to demonstrate the second-run contract; this comparison has not yet been documented as an automated test.

### Tests and data-quality checks

There is currently no separate pytest/dbt test suite. The available checks are implemented in the Airflow tasks and can be inspected with SQL.

Inspect malformed source rows:

```bash
docker compose exec postgres psql -U airflow -d airflow -c \
  "SELECT source_file, reason_code, COUNT(*) AS row_count
   FROM raw.quarantine_rows
   GROUP BY source_file, reason_code
   ORDER BY source_file, reason_code;"
```

Inspect revenue DQ issues:

```bash
docker compose exec postgres psql -U airflow -d airflow -c \
  "SELECT source_system, reason_code, severity, COUNT(*) AS issue_count
   FROM analytics.dq_revenue_issues
   GROUP BY source_system, reason_code, severity
   ORDER BY source_system, reason_code, severity;"
```

Inspect monthly reconciliation:

```bash
docker compose exec postgres psql -U airflow -d airflow -c \
  "SELECT month_start, application_net_revenue_usd,
          manual_net_revenue_usd, net_revenue_usd,
          finance_control_total_usd, variance_usd
   FROM analytics.mart_monthly_revenue
   ORDER BY month_start;"
```

Inspect capacity semantics:

```bash
docker compose exec postgres psql -U airflow -d airflow -c \
  "SELECT owner_type, metric_name, metric_unit, logic_version,
          COUNT(*) AS record_count
   FROM analytics.mart_capacity_unified
   GROUP BY owner_type, metric_name, metric_unit, logic_version
   ORDER BY logic_version;"
```

### How to inspect the completed PostgreSQL output

Connect with a PostgreSQL client to the Compose PostgreSQL service:

- Host: `localhost`
- Port: `5432`
- Database: `airflow`
- Username/password: the local values configured by the official Compose quick-start

The required relations are in schema `analytics`:

- `analytics.fct_revenue_events`
- `analytics.mart_monthly_revenue`
- `analytics.dq_revenue_issues`
- `analytics.mart_capacity_unified`

Additional pipeline relations include `raw.*`, `raw.quarantine_rows`, and `staging.application_transactions`.

## 3. Result summary

| Item | Result | Evidence/location |
|---|---|---|
| Monthly revenue reconciles with Finance | **Fail in the latest observed run** | `analytics.mart_monthly_revenue`; five months exceed USD 0.01 |
| Required PostgreSQL relations are available | Implemented in pipeline code; verify after DAG execution | `analytics.fct_revenue_events`, `analytics.mart_monthly_revenue`, `analytics.dq_revenue_issues`, `analytics.mart_capacity_unified` |
| Second run is safe | Full-refresh rerun strategy implemented; comparison evidence still required | `TRUNCATE`, `DROP TABLE IF EXISTS`, and rebuild logic in `lib.studioflow_common` |
| Capacity points and slides remain separate | Implemented | `analytics.mart_capacity_unified.metric_name`, `metric_unit`, and `logic_version` |

Latest observed reconciliation variances (model total minus Finance control):

| Month | Variance (USD) | Status |
|---|---:|---|
| 2026-01-01 | 0.02 | Outside tolerance |
| 2026-02-01 | Not reported as a failing row | Within tolerance in the observed check |
| 2026-03-01 | -18.00 | Outside tolerance |
| 2026-04-01 | -0.03 | Outside tolerance |
| 2026-05-01 | -43.48 | Outside tolerance |
| 2026-06-01 | -0.02 | Outside tolerance |

The revenue DAG's reconciliation gate correctly raises an exception when `finance_control_total_usd` is missing or the absolute variance is greater than USD 0.01. The current output is not yet a passing reconciliation.

## 4. Data-quality findings

The following counts are based on inspection of the supplied CSV files and the current implementation. They are not all persisted as DQ issues by the pipeline yet.

| Source/category | Count observed | Severity | Current handling / gap | Where to verify |
|---|---:|---|---|---|
| `application_transactions.csv` field-count mismatch | 1 row | Error | Quarantined by the ingestion code in `raw.quarantine_rows` with `field_count_mismatch` | `raw.quarantine_rows` |
| Repeated application transaction business keys | 10 keys with an additional delivery | Warning | Latest `ingested_at` wins; no dedicated DQ issue is currently written | `staging.application_transactions` |
| Blank manual adjustment stable keys | 2 rows | Error | Excluded from accepted events; no dedicated DQ issue is currently written | `raw.manual_adjustments` |
| Manual adjustment top-version ties | 3 keys / 6 source rows | Error | Written as `ambiguous_source_version`; currently includes two exact duplicate deliveries that should be collapsed, as well as a genuine conflicting correction | `analytics.dq_revenue_issues` |
| Invalid timestamps, numeric values, orphan customers, unsupported currencies, and other excluded categories | Not fully accounted | Error / warning | Additional reason-code accounting and visible issue records are still required | Follow-up DQ implementation |

**Lineage note:** the ingestion code currently calculates `source_line_number` as `reader.line_num + 1`. Python's CSV reader already counts the header as line 1, so this needs to be corrected to `reader.line_num` to preserve the contract's one-based physical line number accurately.

## 5. Key modelling decisions

| Decision | Why | Trade-off or assumption |
|---|---|---|
| Separate `raw`, `staging`, and `analytics` schemas | Keeps source ingestion, cleaning, and consumer-facing outputs distinct | The current staging layer is focused on application transactions |
| Use business keys for source-version resolution | Prevents replayed deliveries from multiplying accepted business facts | A deterministic tie-break is used for application transaction versions |
| Resolve source versions before contribution filters | Prevents an older eligible version from replacing a newer failed or revoked version | Manual adjustment conflicts at the latest timestamp are excluded for Finance review |
| Convert revenue using monthly FX rates | Aligns currency conversion to the transaction or adjustment month | Only records with a matching customer and monthly FX rate enter the accepted event fact |
| Store signed USD amounts as `NUMERIC(18,2)` | Preserves currency precision and represents refunds/chargebacks as negative values | Values are rounded to two decimal places during event creation |
| Use a unified capacity mart with owner, metric, unit, and logic version | Supports multiple capacity definitions without combining incompatible measures | Consumers must aggregate only compatible units and metric definitions |
| Use full refresh for repeatability | Makes reruns straightforward for this assessment dataset | Not an incremental production loading strategy |

A fourth capacity logic version can be added by extending the explicit `logic_version` mapping with its owner, source measure, metric name, and unit, while retaining the same unified output columns.

## 6. Components implemented

| Component | Status | How to verify |
|---|---|---|
| PostgreSQL pipeline | Partial | `lib/studioflow_common.py`; required relations and reconciliation query |
| dbt | Not attempted | Not included |
| Airflow | Implemented | Three DAGs: `studioflow_ingestion`, `studioflow_revenue`, `studioflow_capacity` |
| Docker Compose | Implemented using official Airflow quick-start | `docker-compose.yaml` downloaded from Apache Airflow 3.4.0 documentation |
| Google Sheets / dry-run export | Not attempted | Not included |
| CI/CD | Not attempted | Not included |
| Spark | Not attempted | Not required for this dataset size |
| Data governance | Partial | Source lineage and DQ structures exist; ownership, retention, classification, and SLA documentation remain |
| Database security | Not attempted | No least-privilege roles/grants demonstrated yet |
| PostgreSQL function | Implemented | `public.try_timestamptz(TEXT)` |
| External-data enrichment | Not attempted | Optional contract not used |

## 7. Recorded demos

### End-to-end pipeline demo

[Add the demo link or delivery method.]

The recording should show the supplied datasets, the Airflow DAGs and completed task runs, the revenue mart and current reconciliation result, at least one DQ finding, a second run, and the capacity mart's owner/unit/logic-version fields. The assessment brief allows a demo of up to 10 minutes and requires spoken English using the candidate's own voice.

### Technical response video

[Add one video link and timestamps / chapters.]

The separate technical response video must answer all five scenario questions in English, with 1–3 minutes per question (5–15 minutes total). Include timestamps or chapters for Q1–Q5 in the video description or submission.

## 8. Unfinished work and next steps

The core orchestration and analytical relations are implemented, but the current submission does not yet satisfy every data-contract requirement. The highest-priority follow-up work is:

1. Fix manual-adjustment deduplication so exact repeated deliveries collapse before conflicting top versions are identified.
2. Correct the CSV physical line-number calculation.
3. Add visible DQ accounting for blank stable keys, invalid timestamps/numeric values, orphan customers, unsupported currencies, excluded statuses, test accounts, and out-of-window events.
4. Investigate and resolve the five monthly Finance reconciliation variances before claiming a successful revenue result.
5. Add an automated second-run comparison proving accepted business facts remain unchanged.
6. Add tests for required relation schemas, uniqueness, nullability, accepted values, relationships, and reconciliation.
7. Add least-privilege PostgreSQL roles/grants and operational documentation if time permits.

The current implementation prioritizes the core Airflow/PostgreSQL workflow and capacity metric unification. Items above are disclosed rather than represented as completed.
