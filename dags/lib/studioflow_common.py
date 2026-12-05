import csv
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook

CONN_ID = "studioflow_postgres"

SEED_DIR = Path("/opt/airflow/seeds")

SOURCES = {
    "customers": ("customers.csv", [
        "customer_id", "customer_name", "country_code", "billing_currency",
        "signup_date", "is_test_account", "account_status",
    ]),
    "application_transactions": ("application_transactions.csv", [
        "transaction_id", "customer_id", "transaction_ts", "transaction_type",
        "status", "amount", "currency", "provider_reference", "ingested_at",
    ]),
    "manual_adjustments": ("manual_adjustments.csv", [
        "source_row_id", "spreadsheet_row", "occurred_at", "customer_id",
        "adjustment_type", "amount", "currency", "reason", "approval_status",
        "updated_at",
    ]),
    "fx_rates": ("fx_rates.csv", ["month_start", "currency", "usd_per_unit"]),
    "finance_control_totals": ("finance_control_totals.csv", [
        "month_start", "application_net_revenue_usd", "manual_net_revenue_usd",
        "expected_net_revenue_usd", "expected_application_record_count",
        "expected_manual_record_count",
    ]),
    "capacity_records": ("capacity_records.csv", [
        "record_id", "period_start", "team_id", "designer_id",
        "capacity_points", "slides_completed", "logic_version", "updated_at",
    ]),
}

def hook():
    return PostgresHook(postgres_conn_id=CONN_ID)

def validate_source_files():
    for filename, _ in SOURCES.values():
        path = SEED_DIR / filename
        if not path.exists():
            raise FileNotFoundError(f"Missing seed file: {path}")
    print(f"Found all {len(SOURCES)} source files in {SEED_DIR}")

def create_raw_tables():
    pg = hook()
    pg.run("CREATE SCHEMA IF NOT EXISTS raw")

    pg.run("""
        CREATE TABLE IF NOT EXISTS raw.quarantine_rows (
            source_file TEXT,
            source_line_number INTEGER,
            raw_context TEXT,
            reason_code TEXT,
            detected_at TIMESTAMPTZ DEFAULT NOW()
        )
    """)

    for table, (_, columns) in SOURCES.items():
        definitions = ", ".join(
            f'"{column}" ' + (
                "NUMERIC" if re.search(r"amount|price|usd_per_unit", column, re.I)
                else "TEXT"
            )
            for column in columns
        )
        pg.run(f"""
            CREATE TABLE IF NOT EXISTS raw."{table}" (
                {definitions},
                source_file TEXT,
                source_line_number INTEGER,
                loaded_at TIMESTAMPTZ
            )
        """)

def load_raw_data():
    pg = hook()

    # Full refresh keeps this beginner implementation safely repeatable.
    for table in SOURCES:
        pg.run(f'TRUNCATE TABLE raw."{table}"')
    pg.run("TRUNCATE TABLE raw.quarantine_rows")

    for table, (filename, expected_header) in SOURCES.items():
        path = SEED_DIR / filename
        loaded = 0
        quarantined = 0
        batch = []

        with path.open("r", encoding="utf-8-sig", newline="") as source:
            reader = csv.reader(source)
            header = next(reader, None)

            if header != expected_header:
                raise ValueError(
                    f"Header mismatch in {filename}: {header}; "
                    f"expected: {expected_header}"
                )

            for row in reader:
                # reader.line_num is the physical line reached by csv.reader.
                line_number = reader.line_num + 1  # header is line 1

                if len(row) != len(expected_header):
                    pg.run(
                        """
                        INSERT INTO raw.quarantine_rows
                        (source_file, source_line_number, raw_context, reason_code)
                        VALUES (%s, %s, %s, %s)
                        """,
                        parameters=(
                            filename, line_number, repr(row),
                            "field_count_mismatch",
                        ),
                    )
                    quarantined += 1
                    continue

                batch.append(
                    tuple(row) + (
                        filename, line_number, datetime.now(timezone.utc)
                    )
                )
                loaded += 1

        columns = expected_header + [
            "source_file", "source_line_number", "loaded_at"
        ]
        pg.insert_rows(
            table=f"raw.{table}",
            rows=batch,
            target_fields=columns,
            commit_every=500,
        )
        print(f"{filename}: loaded={loaded}, quarantined={quarantined}")

def check_raw_data():
    pg = hook()
    for table in SOURCES:
        count = pg.get_first(f'SELECT COUNT(*) FROM raw."{table}"')[0]
        print(f"raw.{table}: {count} rows")

    count = pg.get_first("SELECT COUNT(*) FROM raw.quarantine_rows")[0]
    print(f"raw.quarantine_rows: {count} rows")

def create_safe_timestamp_function(pg):
    pg.run("""
        CREATE OR REPLACE FUNCTION public.try_timestamptz(value TEXT)
        RETURNS TIMESTAMPTZ
        LANGUAGE plpgsql
        AS $$
        BEGIN
            RETURN NULLIF(TRIM(value), '')::TIMESTAMPTZ;
        EXCEPTION WHEN OTHERS THEN
            RETURN NULL;
        END;
        $$;
    """)

def clean_application_transactions():
    pg = hook()
    create_safe_timestamp_function(pg)

    pg.run("""
        CREATE SCHEMA IF NOT EXISTS staging;
        DROP TABLE IF EXISTS staging.application_transactions;

        CREATE TABLE staging.application_transactions AS
        WITH parsed AS (
            SELECT
                NULLIF(TRIM(transaction_id), '') AS transaction_id,
                TRIM(customer_id) AS customer_id,
                public.try_timestamptz(transaction_ts) AS transaction_ts,
                LOWER(TRIM(transaction_type)) AS transaction_type,
                LOWER(TRIM(status)) AS status,
                amount AS amount,
                UPPER(TRIM(currency)) AS currency,
                provider_reference,
                public.try_timestamptz(ingested_at) AS ingested_at,
                source_file,
                source_line_number
            FROM raw.application_transactions
        ),
        ranked AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY transaction_id
                    ORDER BY ingested_at DESC NULLS LAST,
                             source_line_number DESC
                ) AS row_num
            FROM parsed
            WHERE transaction_id IS NOT NULL
        )
        SELECT
            transaction_id, customer_id, transaction_ts,
            transaction_type, status, amount, currency,
            provider_reference, ingested_at,
            source_file, source_line_number
        FROM ranked
        WHERE row_num = 1;
    """)

    count = pg.get_first(
        "SELECT COUNT(*) FROM staging.application_transactions"
    )[0]
    print(f"Staging application transactions: {count}")

def build_revenue_events():
    pg = hook()
    create_safe_timestamp_function(pg)

    pg.run("""
        CREATE SCHEMA IF NOT EXISTS analytics;

        CREATE TABLE IF NOT EXISTS analytics.fct_revenue_events (
            revenue_event_key TEXT PRIMARY KEY,
            source_system TEXT NOT NULL,
            source_record_id TEXT NOT NULL,
            customer_id TEXT,
            occurred_at TIMESTAMPTZ,
            event_type TEXT,
            signed_amount_usd NUMERIC(18,2),
            source_updated_at TIMESTAMPTZ,
            source_file TEXT,
            source_line_number INTEGER
        );

        CREATE TABLE IF NOT EXISTS analytics.dq_revenue_issues (
            source_file TEXT,
            source_line_number INTEGER,
            source_system TEXT,
            source_record_id TEXT,
            reason_code TEXT,
            severity TEXT,
            detected_at TIMESTAMPTZ,
            context JSONB
        );

        TRUNCATE TABLE analytics.fct_revenue_events;
        DELETE FROM analytics.dq_revenue_issues
        WHERE source_system IN ('application', 'manual_adjustment');

        -- Application version was resolved in staging before status filtering.
        INSERT INTO analytics.fct_revenue_events
        SELECT
            'application:' || t.transaction_id,
            'application',
            t.transaction_id,
            t.customer_id,
            t.transaction_ts,
            t.transaction_type,
            ROUND(
                t.amount * fx.usd_per_unit *
                CASE
                    WHEN t.transaction_type IN ('refund', 'chargeback')
                    THEN -1 ELSE 1
                END,
                2
            ),
            t.ingested_at,
            t.source_file,
            t.source_line_number
        FROM staging.application_transactions t
        JOIN raw.customers c
          ON TRIM(c.customer_id) = t.customer_id
        JOIN raw.fx_rates fx
          ON UPPER(TRIM(fx.currency)) = t.currency
         AND public.try_timestamptz(fx.month_start)::DATE =
             DATE_TRUNC('month', t.transaction_ts)::DATE
        WHERE t.status = 'succeeded'
          AND LOWER(TRIM(c.is_test_account)) NOT IN ('true', '1', 'yes', 'y')
          AND t.transaction_ts >= TIMESTAMPTZ '2026-01-01 00:00:00+00'
          AND t.transaction_ts <  TIMESTAMPTZ '2026-07-01 00:00:00+00'
          AND t.amount IS NOT NULL;

        -- Manual adjustments: exact duplicate deliveries are collapsed.
        -- Distinct top versions at the same timestamp are quarantined.
        WITH parsed AS (
            SELECT DISTINCT
                NULLIF(TRIM(source_row_id), '') AS source_row_id,
                public.try_timestamptz(updated_at) AS updated_at_ts,
                public.try_timestamptz(occurred_at) AS occurred_at_ts,
                TRIM(customer_id) AS customer_id,
                LOWER(TRIM(adjustment_type)) AS adjustment_type,
                amount AS amount,
                UPPER(TRIM(currency)) AS currency,
                LOWER(TRIM(approval_status)) AS approval_status,
                reason,
                source_file,
                source_line_number
            FROM raw.manual_adjustments
            WHERE NULLIF(TRIM(source_row_id), '') IS NOT NULL
        ),
        latest AS (
            SELECT source_row_id, MAX(updated_at_ts) AS latest_updated_at
            FROM parsed
            WHERE updated_at_ts IS NOT NULL
            GROUP BY source_row_id
        ),
        top_versions AS (
            SELECT p.*
            FROM parsed p
            JOIN latest l
              ON p.source_row_id = l.source_row_id
             AND p.updated_at_ts = l.latest_updated_at
        ),
        conflicts AS (
            SELECT source_row_id
            FROM top_versions
            GROUP BY source_row_id
            HAVING COUNT(*) > 1
        ),
        accepted AS (
            SELECT t.*
            FROM top_versions t
            LEFT JOIN conflicts c USING (source_row_id)
            WHERE c.source_row_id IS NULL
        )
        INSERT INTO analytics.fct_revenue_events
        SELECT
            'manual_adjustment:' || m.source_row_id,
            'manual_adjustment',
            m.source_row_id,
            m.customer_id,
            m.occurred_at_ts,
            m.adjustment_type,
            ROUND(
                m.amount * fx.usd_per_unit *
                CASE WHEN m.adjustment_type = 'refund'
                     THEN -1 ELSE 1 END,
                2
            ),
            m.updated_at_ts,
            m.source_file,
            m.source_line_number
        FROM accepted m
        JOIN raw.customers c
          ON TRIM(c.customer_id) = m.customer_id
        JOIN raw.fx_rates fx
          ON UPPER(TRIM(fx.currency)) = m.currency
         AND public.try_timestamptz(fx.month_start)::DATE =
             DATE_TRUNC('month', m.occurred_at_ts)::DATE
        WHERE m.approval_status = 'approved'
          AND LOWER(TRIM(c.is_test_account)) NOT IN ('true', '1', 'yes', 'y')
          AND m.occurred_at_ts >= TIMESTAMPTZ '2026-01-01 00:00:00+00'
          AND m.occurred_at_ts <  TIMESTAMPTZ '2026-07-01 00:00:00+00'
          AND m.amount IS NOT NULL;

        -- Persist ambiguous top-version conflicts for Finance review.
        WITH parsed AS (
            SELECT DISTINCT
                NULLIF(TRIM(source_row_id), '') AS source_row_id,
                public.try_timestamptz(updated_at) AS updated_at_ts,
                source_file, source_line_number, reason,
                occurred_at, customer_id, adjustment_type,
                amount, currency, approval_status
            FROM raw.manual_adjustments
            WHERE NULLIF(TRIM(source_row_id), '') IS NOT NULL
        ),
        latest AS (
            SELECT source_row_id, MAX(updated_at_ts) AS latest_updated_at
            FROM parsed
            WHERE updated_at_ts IS NOT NULL
            GROUP BY source_row_id
        ),
        top_versions AS (
            SELECT p.*
            FROM parsed p
            JOIN latest l
              ON p.source_row_id = l.source_row_id
             AND p.updated_at_ts = l.latest_updated_at
        ),
        conflicts AS (
            SELECT source_row_id
            FROM top_versions
            GROUP BY source_row_id
            HAVING COUNT(*) > 1
        )
        INSERT INTO analytics.dq_revenue_issues
        SELECT
            t.source_file,
            t.source_line_number,
            'manual_adjustment',
            t.source_row_id,
            'ambiguous_source_version',
            'error',
            NOW(),
            jsonb_build_object(
                'decision_reference', 'Finance review required',
                'updated_at', t.updated_at_ts,
                'reason', t.reason,
                'adjustment_type', t.adjustment_type,
                'amount', t.amount,
                'currency', t.currency,
                'approval_status', t.approval_status
            )
        FROM top_versions t
        JOIN conflicts c USING (source_row_id);
    """)

    count = pg.get_first(
        "SELECT COUNT(*) FROM analytics.fct_revenue_events"
    )[0]
    print(f"Accepted revenue events: {count}")

def build_monthly_revenue_mart():
    pg = hook()

    pg.run("""
        CREATE TABLE IF NOT EXISTS analytics.mart_monthly_revenue (
            month_start DATE PRIMARY KEY,
            application_net_revenue_usd NUMERIC(18,2),
            manual_net_revenue_usd NUMERIC(18,2),
            net_revenue_usd NUMERIC(18,2),
            finance_control_total_usd NUMERIC(18,2),
            variance_usd NUMERIC(18,2),
            application_record_count INTEGER,
            manual_record_count INTEGER
        );

        TRUNCATE TABLE analytics.mart_monthly_revenue;

        INSERT INTO analytics.mart_monthly_revenue
        WITH months AS (
            SELECT generate_series(
                DATE '2026-01-01', DATE '2026-06-01', INTERVAL '1 month'
            )::DATE AS month_start
        ),
        totals AS (
            SELECT
                DATE_TRUNC('month', occurred_at)::DATE AS month_start,
                SUM(signed_amount_usd) FILTER (
                    WHERE source_system = 'application'
                ) AS app_total,
                SUM(signed_amount_usd) FILTER (
                    WHERE source_system = 'manual_adjustment'
                ) AS manual_total,
                COUNT(*) FILTER (
                    WHERE source_system = 'application'
                ) AS app_count,
                COUNT(*) FILTER (
                    WHERE source_system = 'manual_adjustment'
                ) AS manual_count
            FROM analytics.fct_revenue_events
            GROUP BY 1
        )
        SELECT
            m.month_start,
            COALESCE(t.app_total, 0),
            COALESCE(t.manual_total, 0),
            COALESCE(t.app_total, 0) + COALESCE(t.manual_total, 0),
            f.expected_net_revenue_usd::NUMERIC(18,2),
            COALESCE(t.app_total, 0) + COALESCE(t.manual_total, 0)
                - f.expected_net_revenue_usd::NUMERIC(18,2),
            COALESCE(t.app_count, 0),
            COALESCE(t.manual_count, 0)
        FROM months m
        LEFT JOIN totals t USING (month_start)
        LEFT JOIN raw.finance_control_totals f
          ON public.try_timestamptz(f.month_start)::DATE = m.month_start;
    """)

    rows = pg.get_records("""
        SELECT month_start, net_revenue_usd, finance_control_total_usd,
               variance_usd
        FROM analytics.mart_monthly_revenue
        ORDER BY month_start
    """)
    for row in rows:
        print(
            f"month={row[0]}, net={row[1]}, "
            f"control={row[2]}, variance={row[3]}"
        )

def check_revenue_reconciliation():
    pg = hook()

    differences = pg.get_records("""
        SELECT
            month_start,
            finance_control_total_usd,
            variance_usd
        FROM analytics.mart_monthly_revenue
        WHERE finance_control_total_usd IS NULL
           OR ABS(COALESCE(variance_usd, 999999999)) > 0.01
        ORDER BY month_start
    """)

    if differences:
        raise ValueError(
            f"Revenue reconciliation failed "
            f"for {len(differences)} months: {differences}"
        )

    print("All six months reconcile within USD 0.01.")

def build_capacity_mart():
    pg = hook()
    create_safe_timestamp_function(pg)

    pg.run("""
        CREATE TABLE IF NOT EXISTS analytics.mart_capacity_unified (
            period_start DATE,
            owner_type TEXT,
            owner_id TEXT,
            team_id TEXT,
            metric_name TEXT,
            metric_unit TEXT,
            metric_value NUMERIC(18,2),
            logic_version TEXT,
            source_record_id TEXT PRIMARY KEY,
            source_file TEXT,
            source_line_number INTEGER
        );

        TRUNCATE TABLE analytics.mart_capacity_unified;

        INSERT INTO analytics.mart_capacity_unified
        WITH parsed AS (
            SELECT
                TRIM(record_id) AS record_id,
                public.try_timestamptz(period_start)::DATE AS period_start,
                NULLIF(TRIM(team_id), '') AS team_id,
                NULLIF(TRIM(designer_id), '') AS designer_id,
                NULLIF(TRIM(capacity_points), '')::NUMERIC(18,2)
                    AS capacity_points,
                NULLIF(TRIM(slides_completed), '')::NUMERIC(18,2)
                    AS slides_completed,
                TRIM(logic_version) AS logic_version,
                public.try_timestamptz(updated_at) AS updated_at,
                source_file,
                source_line_number
            FROM raw.capacity_records
            WHERE NULLIF(TRIM(record_id), '') IS NOT NULL
        ),
        ranked AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY record_id
                    ORDER BY updated_at DESC NULLS LAST,
                             source_line_number DESC
                ) AS row_num
            FROM parsed
        )
        SELECT
            period_start,
            CASE
                WHEN logic_version = 'team_points_v1' THEN 'team'
                ELSE 'designer'
            END,
            CASE
                WHEN logic_version = 'team_points_v1' THEN team_id
                ELSE designer_id
            END,
            team_id,
            CASE
                WHEN logic_version = 'designer_slides_v3' THEN 'output'
                ELSE 'capacity'
            END,
            CASE
                WHEN logic_version = 'designer_slides_v3' THEN 'slides'
                ELSE 'points'
            END,
            CASE
                WHEN logic_version = 'designer_slides_v3'
                    THEN slides_completed
                ELSE capacity_points
            END,
            logic_version,
            record_id,
            source_file,
            source_line_number
        FROM ranked
        WHERE row_num = 1
          AND logic_version IN (
              'team_points_v1', 'designer_points_v2', 'designer_slides_v3'
          );
    """)

    count = pg.get_first(
        "SELECT COUNT(*) FROM analytics.mart_capacity_unified"
    )[0]
    print(f"Unified capacity records: {count}")