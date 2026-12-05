"""Suite 2 - silver.fact_project_transactions: currency conversion math.

Logic under test (transformations/silver/facts/fact_project_transactions.py):
  - amounts are converted to USD with the latest D365 rate per currency pair
    (max VALIDFROM wins when a pair has several dated rates)
  - a transaction currency with no USD rate falls back to rate 1.0
  - null amounts coalesce to 0 in converted columns; margin_percentage is
    null when USD revenue is 0
  - currency codes are trimmed + uppercased
  - the expect_or_drop rule drops rows with a null transaction_id (RECID)
"""

from datetime import date, datetime

import pytest
from pyspark.pipelines.testing import TestPipeline, test_spark  # noqa: F401

test_pipeline = TestPipeline.active()

CATALOG = "solarafrica_finance"
FACT = f"{CATALOG}.silver.fact_project_transactions"

TS = datetime(2026, 12, 5, 6, 0, 0)
ING_DATE = date(2026, 12, 5)


def _d365_rates():
    """D365 bronze rows: (FROM, TO, rate, valid_from)."""
    return [
        # two dated ZAR->USD rates: the later one (0.06) must be used
        ("ZAR", "USD", 0.05, date(2026, 1, 1)),
        ("ZAR", "USD", 0.06, date(2026, 6, 1)),
        ("EUR", "USD", 1.10, date(2026, 6, 1)),
        # no BWP->USD rate on purpose: fallback rate 1.0
    ]


def _transactions():
    """bronze proj_trans_posting rows in the conftest PROJ_TRANS_SCHEMA order."""
    return [
        # (RECID, PROJID, CATEGORYID, WORKER, TRANSTYPE, TRANSDATE, CURRENCYID,
        #  COSTPRICE, SALESPRICE, QTY, MODIFIEDDATETIME, _ingestion_timestamp,
        #  _ingestion_date, _source_system)
        (1, "PRJ-001", "CAT1", "W1", "Cost", date(2026, 3, 15), "ZAR",
         1000.0, 2000.0, 4.0, TS, TS, ING_DATE, "synthetic"),
        (2, "PRJ-001", "CAT2", "W1", "Sale", date(2026, 3, 20), "EUR",
         100.0, None, None, TS, TS, ING_DATE, "synthetic"),
        (3, "PRJ-002", "CAT1", "W2", "Cost", date(2026, 4, 1), "bwp ",
         500.0, 500.0, 1.0, TS, TS, ING_DATE, "synthetic"),
        (None, "PRJ-002", "CAT1", "W2", "Cost", date(2026, 4, 2), "ZAR",
         10.0, 10.0, 1.0, TS, TS, ING_DATE, "synthetic"),
    ]


def _run_fact(test_spark, mock_d365_rates, mock_proj_trans):
    mock_d365_rates(_d365_rates())
    mock_proj_trans(_transactions())
    status = test_pipeline.run(test_spark, {FACT})
    assert status.is_success, getattr(status, "error_message", None)
    return test_spark.table(FACT)


def test_null_transaction_id_dropped(test_spark, mock_d365_rates, mock_proj_trans):
    """The expect_or_drop rule on transaction_id removes the RECID-less row."""
    out = _run_fact(test_spark, mock_d365_rates, mock_proj_trans)
    assert out.count() == 3  # 4 input rows, 1 dropped
    assert out.filter("transaction_id IS NULL").count() == 0


def test_converted_amounts_use_latest_rate(test_spark, mock_d365_rates, mock_proj_trans):
    """ZAR conversion uses the later VALIDFROM rate (0.06), not the older one."""
    out = _run_fact(test_spark, mock_d365_rates, mock_proj_trans)
    row = out.filter("transaction_id = 1").collect()[0]

    assert row["transaction_currency"] == "ZAR"
    assert row["exchange_rate_to_usd"] == 0.06
    assert row["exchange_rate_date"] == date(2026, 6, 1)
    assert row["cost_amount_usd"] == pytest.approx(60.0)  # 1000 * 0.06
    assert row["sales_amount_usd"] == pytest.approx(120.0)  # 2000 * 0.06
    assert row["gross_margin_usd"] == pytest.approx(60.0)  # 120 - 60
    assert row["margin_percentage"] == pytest.approx(50.0)  # 60 / 120 * 100


def test_null_sales_amount(test_spark, mock_d365_rates, mock_proj_trans):
    """Null sales coalesces to 0; margin percentage is null on zero revenue."""
    out = _run_fact(test_spark, mock_d365_rates, mock_proj_trans)
    row = out.filter("transaction_id = 2").collect()[0]

    assert row["exchange_rate_to_usd"] == 1.10
    assert row["sales_amount_usd"] == 0.0
    assert row["cost_amount_usd"] == pytest.approx(110.0)  # 100 * 1.10
    assert row["gross_margin_usd"] == pytest.approx(-110.0)
    assert row["margin_percentage"] is None  # zero sales -> null, not division by zero
    assert row["has_revenue"] is False
    assert row["has_cost"] is True


def test_missing_rate_falls_back_to_one(test_spark, mock_d365_rates, mock_proj_trans):
    """No BWP->USD rate exists: rate 1.0, amounts unchanged, code normalized."""
    out = _run_fact(test_spark, mock_d365_rates, mock_proj_trans)
    row = out.filter("transaction_id = 3").collect()[0]

    assert row["transaction_currency"] == "BWP"  # 'bwp ' trimmed + uppercased
    assert row["exchange_rate_to_usd"] == 1.0
    assert row["cost_amount_usd"] == pytest.approx(500.0)
    assert row["sales_amount_usd"] == pytest.approx(500.0)
    assert row["margin_percentage"] == 0.0  # zero margin on equal amounts
    assert row["has_quantity"] is True
