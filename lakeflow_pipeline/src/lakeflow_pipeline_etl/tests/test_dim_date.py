"""Suite 3 - silver.dim_date: calendar and fiscal-period logic.

Logic under test (transformations/silver/dimensions/dim_date.py):
  - one row per day from 2020-01-01 to 2030-12-31 (4018 days incl. 3 leap days)
  - fiscal year starts July 1: fiscal_year = calendar year + 1 from July on;
    fiscal_month 1-12 with July = 1; fiscal_quarter 1-4
  - calendar flags: weekend, month/quarter/year start & end
  - display formats: ISO, US, EU all describe the same date

dim_date reads no bronze tables, so no mocks are needed - only an isolated run.
"""

from pyspark.pipelines.testing import TestPipeline, test_spark  # noqa: F401
from pyspark.sql import functions as F


test_pipeline = TestPipeline.active()

CATALOG = "solarafrica_finance"
DIM_DATE = f"{CATALOG}.silver.dim_date"

EXPECTED_ROW_COUNT = 4018  # 11 years x 365 + leap days 2020/2024/2028


def _run_dim_date(test_spark):
    status = test_pipeline.run(test_spark, {DIM_DATE})
    assert status.is_success, getattr(status, "error_message", None)
    return test_spark.table(DIM_DATE)


def _by_iso(out, iso_dates):
    rows = out.filter("date_iso IN ({})".format(", ".join(f"'{d}'" for d in iso_dates))).collect()
    assert len(rows) == len(iso_dates), f"expected {len(iso_dates)} sampled rows, got {len(rows)}"
    return {r["date_iso"]: r for r in rows}


def test_coverage_and_uniqueness(test_spark):
    """One distinct date_key per day across the full 2020-2030 range."""
    out = _run_dim_date(test_spark)
    assert out.count() == EXPECTED_ROW_COUNT
    assert out.select("date_key").distinct().count() == EXPECTED_ROW_COUNT


def test_fiscal_calendar_boundaries(test_spark):
    """July-start fiscal year: labels roll over exactly on July 1 / Jan 1."""
    out = _run_dim_date(test_spark)
    rows = _by_iso(out, ["2026-01-01", "2026-01-15", "2026-06-30", "2026-07-01", "2026-12-31"])

    assert rows["2026-01-01"]["fiscal_year"] == 2026
    assert rows["2026-01-01"]["fiscal_quarter"] == 3  # Jan-Mar is fiscal Q3
    assert rows["2026-01-01"]["fiscal_month"] == 7  # January is fiscal month 7

    assert rows["2026-01-15"]["fiscal_year"] == 2026
    assert rows["2026-01-15"]["fiscal_quarter"] == 3

    assert rows["2026-06-30"]["fiscal_year"] == 2026
    assert rows["2026-06-30"]["fiscal_quarter"] == 4  # Apr-Jun is fiscal Q4
    assert rows["2026-06-30"]["fiscal_month"] == 12  # June is fiscal month 12

    assert rows["2026-07-01"]["fiscal_year"] == 2027  # fiscal year rolls over
    assert rows["2026-07-01"]["fiscal_quarter"] == 1  # July starts fiscal Q1
    assert rows["2026-07-01"]["fiscal_month"] == 1

    assert rows["2026-12-31"]["fiscal_year"] == 2027
    assert rows["2026-12-31"]["fiscal_quarter"] == 2  # Oct-Dec is fiscal Q2
    assert rows["2026-12-31"]["fiscal_month"] == 6  # December is fiscal month 6


def test_fiscal_month_invariant_all_rows(test_spark):
    """For every row: fiscal_month = month-6 from July, month+6 before July."""
    out = _run_dim_date(test_spark)
    month = F.col("month")
    fiscal_month = F.col("fiscal_month")
    bad = out.filter(
        ~(
            ((month >= 7) & (fiscal_month == month - 6))
            | ((month < 7) & (fiscal_month == month + 6))
        )
    ).count()
    assert bad == 0, f"{bad} rows violate the fiscal-month mapping"
    assert out.filter("fiscal_month < 1 OR fiscal_month > 12").count() == 0
    assert out.filter("fiscal_quarter < 1 OR fiscal_quarter > 4").count() == 0


def test_calendar_flags(test_spark):
    """Weekend, start/end-of-period flags on known dates incl. a leap day."""
    out = _run_dim_date(test_spark)
    rows = _by_iso(
        out,
        ["2024-02-29", "2025-01-01", "2026-01-03", "2026-01-04", "2026-06-30", "2026-12-31"],
    )

    leap = rows["2024-02-29"]
    assert leap["date_key"] == 20240229
    assert leap["day_of_year"] == 60
    assert leap["month"] == 2
    assert leap["is_weekend"] is False  # Thursday

    assert rows["2025-01-01"]["is_year_start"] is True
    assert rows["2025-01-01"]["is_quarter_start"] is True
    assert rows["2025-01-01"]["is_month_start"] is True

    assert rows["2026-01-03"]["day_of_week"] == 7  # Saturday
    assert rows["2026-01-03"]["is_weekend"] is True
    assert rows["2026-01-04"]["day_of_week"] == 1  # Sunday
    assert rows["2026-01-04"]["is_weekend"] is True

    assert rows["2026-06-30"]["is_month_end"] is True
    assert rows["2026-06-30"]["is_quarter_end"] is True
    assert rows["2026-12-31"]["is_year_end"] is True
    assert rows["2026-12-31"]["is_quarter_end"] is True


def test_display_formats_agree(test_spark):
    """date_iso, date_us, date_eu are three renderings of the same date."""
    out = _run_dim_date(test_spark)
    row = out.filter("date_iso = '2026-07-01'").collect()[0]

    assert row["date_iso"] == "2026-07-01"
    assert row["date_us"] == "07/01/2026"
    assert row["date_eu"] == "01/07/2026"
    assert row["year_month"] == "2026-07"
    assert row["year_quarter"] == "2026-Q3"
    assert row["quarter_name"] == "Q3 2026"
