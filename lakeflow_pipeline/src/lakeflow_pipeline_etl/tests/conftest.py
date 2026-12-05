"""Shared fixtures for the d365_finance_etl pipeline unit tests.

Mock bronze inputs are written by their fully qualified table names: the
pipeline testing framework redirects name-based table writes to an isolated
temporary test schema, so these mocks never touch the real bronze tables.

Suite scope (see docs/pipeline-testing-framework.md):
  1. test_dim_currency.py         - FX rate source precedence in dim_currency
  2. test_currency_conversion.py  - USD conversion math in fact_project_transactions
  3. test_dim_date.py             - calendar/fiscal logic in dim_date
  4. (masks)                      - moved to L3 SQL checks: masked-MV datasets
     (silver.dim_customer, bronze_raw.cust_table) must NOT run in pipeline
     tests; see the framework limitation in the design doc
  5. test_expectations.py         - expect_or_fail vs expect_or_drop semantics
  6. test_kpis.py                 - gold.financial_kpis_monthly integration
"""

import pytest
from pyspark.pipelines.testing import TestPipeline, test_spark  # noqa: F401
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CATALOG = "solarafrica_finance"

# Column lists mirror exactly what the transformation under test reads from
# each bronze table - nothing more is needed by the silver logic.
D365_RATE_SCHEMA = StructType(
    [
        StructField("FROMCURRENCYCODE", StringType(), True),
        StructField("TOCURRENCYCODE", StringType(), True),
        StructField("EXCHANGERATE", DoubleType(), True),
        StructField("VALIDFROM", DateType(), True),
    ]
)

API_RATE_SCHEMA = StructType(
    [
        StructField("FROMCURRENCYCODE", StringType(), True),
        StructField("EXCHANGERATE", DoubleType(), True),
        StructField("VALIDFROM", DateType(), True),
    ]
)

PROJ_TRANS_SCHEMA = StructType(
    [
        StructField("RECID", LongType(), True),
        StructField("PROJID", StringType(), True),
        StructField("CATEGORYID", StringType(), True),
        StructField("WORKER", StringType(), True),
        StructField("TRANSTYPE", StringType(), True),
        StructField("TRANSDATE", DateType(), True),
        StructField("CURRENCYID", StringType(), True),
        StructField("COSTPRICE", DoubleType(), True),
        StructField("SALESPRICE", DoubleType(), True),
        StructField("QTY", DoubleType(), True),
        StructField("MODIFIEDDATETIME", TimestampType(), True),
        StructField("_ingestion_timestamp", TimestampType(), True),
        StructField("_ingestion_date", DateType(), True),
        StructField("_source_system", StringType(), True),
    ]
)

# --- Phase 2 schemas (suites 5-6) -------------------------------------------

# Input to gold.financial_kpis_monthly: gold.income_statement_monthly
INCOME_STMT_SCHEMA = StructType(
    [
        StructField("fiscal_year", IntegerType(), True),
        StructField("fiscal_month", IntegerType(), True),
        StructField("period_key", IntegerType(), True),
        StructField("total_revenue", DoubleType(), True),
        StructField("cost_of_sales", DoubleType(), True),
        StructField("total_expenses", DoubleType(), True),
        StructField("gross_profit", DoubleType(), True),
        StructField("gross_margin_pct", DoubleType(), True),
        StructField("operating_income", DoubleType(), True),
        StructField("operating_margin_pct", DoubleType(), True),
        StructField("net_income", DoubleType(), True),
        StructField("net_margin_pct", DoubleType(), True),
        StructField("revenue_growth_mom", DoubleType(), True),
        StructField("net_income_growth_mom", DoubleType(), True),
    ]
)

# Input to gold.financial_kpis_monthly: gold.balance_sheet_monthly
BALANCE_SHEET_SCHEMA = StructType(
    [
        StructField("fiscal_year", IntegerType(), True),
        StructField("fiscal_month", IntegerType(), True),
        StructField("total_assets", DoubleType(), True),
        StructField("total_liabilities", DoubleType(), True),
        StructField("total_equity", DoubleType(), True),
        StructField("debt_to_equity_ratio", DoubleType(), True),
        StructField("equity_ratio", DoubleType(), True),
        StructField("assets_change_mom", DoubleType(), True),
        StructField("liabilities_change_mom", DoubleType(), True),
    ]
)

# Input to gold.financial_kpis_monthly: gold.ar_aging_summary
AR_AGING_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("total_outstanding", DoubleType(), True),
        StructField("total_overdue", DoubleType(), True),
        StructField("weighted_avg_days_outstanding", DoubleType(), True),
        StructField("credit_risk_category", StringType(), True),
    ]
)

# Input to silver.fact_general_ledger: bronze_raw.general_journal_account_entry
GL_LINES_SCHEMA = StructType(
    [
        StructField("RECID", LongType(), True),
        StructField("JOURNALNUM", StringType(), True),
        StructField("LINENUMBER", DoubleType(), True),
        StructField("MAINACCOUNTID", StringType(), True),
        StructField("MODIFIEDDATETIME", TimestampType(), True),
        StructField("ACCOUNTINGCURRENCYAMOUNT", DoubleType(), True),
        StructField("ISCREDIT", IntegerType(), True),
        StructField("TRANSACTIONCURRENCYCODE", StringType(), True),
        StructField("TEXT", StringType(), True),
        StructField("COSTCENTER", StringType(), True),
        StructField("DEPARTMENT", StringType(), True),
        StructField("BUSINESSUNIT", StringType(), True),
        StructField("_ingestion_timestamp", TimestampType(), True),
        StructField("_ingestion_date", DateType(), True),
        StructField("_source_system", StringType(), True),
    ]
)

# Input to silver.fact_general_ledger: bronze_raw.general_journal_entry
GL_HEADER_SCHEMA = StructType(
    [
        StructField("JOURNALNUM", StringType(), True),
        StructField("ACCOUNTINGDATE", DateType(), True),
        StructField("POSTINGLAYER", StringType(), True),
        StructField("SUBLEDGERJOURNALDESCRIPTION", StringType(), True),
    ]
)


def _write_mock(session, table_name, rows, schema):
    """Writes mock rows to a fully qualified table name (redirected to the test schema)."""
    session.createDataFrame(rows, schema).write.mode("overwrite").saveAsTable(table_name)


@pytest.fixture
def mock_d365_rates(test_spark):
    """Factory fixture: mock rows for solarafrica_finance.bronze_raw.exchange_rate."""

    def _mock(rows):
        _write_mock(
            test_spark,
            f"{CATALOG}.bronze_raw.exchange_rate",
            rows,
            D365_RATE_SCHEMA,
        )

    return _mock


@pytest.fixture
def mock_api_rates(test_spark):
    """Factory fixture: mock rows for solarafrica_finance.bronze_raw.exchange_rate_api."""

    def _mock(rows):
        _write_mock(
            test_spark,
            f"{CATALOG}.bronze_raw.exchange_rate_api",
            rows,
            API_RATE_SCHEMA,
        )

    return _mock


@pytest.fixture
def mock_proj_trans(test_spark):
    """Factory fixture: mock rows for solarafrica_finance.bronze_raw.proj_trans_posting."""

    def _mock(rows):
        _write_mock(
            test_spark,
            f"{CATALOG}.bronze_raw.proj_trans_posting",
            rows,
            PROJ_TRANS_SCHEMA,
        )

    return _mock


# --- Phase 2 fixtures (suites 5-6) -------------------------------------------


@pytest.fixture
def mock_income_statement(test_spark):
    """Factory fixture: mock rows for solarafrica_finance.gold.income_statement_monthly."""

    def _mock(rows):
        _write_mock(
            test_spark,
            f"{CATALOG}.gold.income_statement_monthly",
            rows,
            INCOME_STMT_SCHEMA,
        )

    return _mock


@pytest.fixture
def mock_balance_sheet(test_spark):
    """Factory fixture: mock rows for solarafrica_finance.gold.balance_sheet_monthly."""

    def _mock(rows):
        _write_mock(
            test_spark,
            f"{CATALOG}.gold.balance_sheet_monthly",
            rows,
            BALANCE_SHEET_SCHEMA,
        )

    return _mock


@pytest.fixture
def mock_ar_aging(test_spark):
    """Factory fixture: mock rows for solarafrica_finance.gold.ar_aging_summary."""

    def _mock(rows):
        _write_mock(
            test_spark,
            f"{CATALOG}.gold.ar_aging_summary",
            rows,
            AR_AGING_SCHEMA,
        )

    return _mock


@pytest.fixture
def mock_journal_lines(test_spark):
    """Factory fixture: mock rows for solarafrica_finance.bronze_raw.general_journal_account_entry."""

    def _mock(rows):
        _write_mock(
            test_spark,
            f"{CATALOG}.bronze_raw.general_journal_account_entry",
            rows,
            GL_LINES_SCHEMA,
        )

    return _mock


@pytest.fixture
def mock_journal_headers(test_spark):
    """Factory fixture: mock rows for solarafrica_finance.bronze_raw.general_journal_entry."""

    def _mock(rows):
        _write_mock(
            test_spark,
            f"{CATALOG}.bronze_raw.general_journal_entry",
            rows,
            GL_HEADER_SCHEMA,
        )

    return _mock
