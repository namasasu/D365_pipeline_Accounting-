"""Suite 5 - expectation semantics: fail runs vs drop rows.

Covers the two enforcement semantics on datasets that are safe to run in
tests (see docs/pipeline-testing-framework.md):
  - expect_or_fail: an invalid currency code fails the whole dim_currency
    run (silver dims use expect_or_fail per the severity policy)
  - expect_or_drop: invalid GL lines are dropped, valid lines survive with
    their enrichment (posting-year/month derivation, date fallback)

The equivalent dim_customer expect_or_fail rule (valid_customer_id) is
covered by L3 SQL checks instead: masked-MV datasets (dim_customer, bronze
cust_table) must NOT run in pipeline tests - the Beta framework's isolation
redirects dataset names but not the engine's __materialization_mat_* backing
tables, so a failed masked-MV test run can delete the deployed table's
backing table (observed 2026-12-05 on silver.dim_customer).
"""

from datetime import date, datetime

from pyspark.pipelines.testing import TestPipeline, test_spark  # noqa: F401

test_pipeline = TestPipeline.active()

CATALOG = "solarafrica_finance"
DIM_CURRENCY = f"{CATALOG}.silver.dim_currency"
FACT_GL = f"{CATALOG}.silver.fact_general_ledger"

TS = datetime(2026, 12, 5, 6, 0, 0)


def test_expect_or_fail_fails_run_on_bad_currency(test_spark, mock_d365_rates, mock_api_rates):
    """A 2-character currency code violates valid_currency_code (FAIL) - run fails."""
    mock_d365_rates([("ZZ", "USD", 2.0, date(2026, 6, 1))])  # code length != 3
    mock_api_rates([])

    status = test_pipeline.run(test_spark, {DIM_CURRENCY})

    assert not status.is_success, "run must fail on an expect_or_fail violation"
    message = (getattr(status, "error_message", None) or "").lower()
    assert "valid_currency_code" in message, f"failure not attributed to the rule: {message}"


def test_expect_or_drop_drops_bad_gl_rows(test_spark, mock_journal_headers, mock_journal_lines):
    """Null journal_line_id / main_account_id rows are dropped from the GL fact.

    Uses fact_general_ledger (expect_or_drop on valid_line_key + valid_account)
    rather than fact_project_transactions so this suite does not create a temp
    MV for silver.fact_project_transactions, which the KPI suite (test_kpis)
    feeds via the bronze path. Keeping the names disjoint avoids a mock write
    colliding with a test-run-created MV (UC_REQUEST_URL error).
    """
    mock_journal_headers([])  # empty header: line dates are the fallback
    mock_journal_lines(
        [
            # (RECID, JOURNALNUM, LINENUMBER, MAINACCOUNTID, MODIFIEDDATETIME,
            #  ACCOUNTINGCURRENCYAMOUNT, ISCREDIT, TRANSACTIONCURRENCYCODE, TEXT,
            #  COSTCENTER, DEPARTMENT, BUSINESSUNIT, _ingestion_timestamp,
            #  _ingestion_date, _source_system)
            (101, "J0001", 1.0, "1100", TS, 500.0, 0, "usd ", "July posting",
             "CC-1", "DEPT-1", "BU-1", TS, date(2026, 12, 5), "synthetic"),
            (None, "J0001", 2.0, "1200", TS, 250.0, 1, "USD", "null recid",
             "CC-1", "DEPT-1", "BU-1", TS, date(2026, 12, 5), "synthetic"),  # dropped: null line id
            (103, "J0002", 1.0, None, TS, 100.0, 0, "USD", "null account",
             None, None, None, TS, date(2026, 12, 5), "synthetic"),  # dropped: null account
        ]
    )

    status = test_pipeline.run(test_spark, {FACT_GL})
    assert status.is_success, getattr(status, "error_message", None)

    out = test_spark.table(FACT_GL)
    assert out.count() == 1  # 3 input rows, 2 dropped
    kept = out.collect()[0]
    assert kept["journal_line_id"] == 101
    assert kept["journal_number"] == "J0001"
    assert kept["currency_code"] == "USD"  # trimmed + uppercased
    # header empty -> accounting_date falls back to the line's MODIFIEDDATETIME
    assert kept["accounting_date"] == date(2026, 12, 5)
    assert kept["posting_year"] == 2026
    assert kept["posting_month"] == 12
