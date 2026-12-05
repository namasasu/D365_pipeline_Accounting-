"""Suite 6 - gold.financial_kpis_monthly: hand-computed KPI values (integration).

The KPI view is executed against its real silver fact flow: bronze project
transactions (USD, so the fact's rate fallback is 1.0) are mocked and both
silver.fact_project_transactions and gold.financial_kpis_monthly run in one
update. The gold statements (income/balance/AR) are mocked directly because
their flows add no value here. Every expected value was hand-computed from
the mock inputs independently of the pipeline SQL:

  July (healthy month): revenue 10000, net income 3000, assets 50000,
    equity 30000, 2 projects (1750 revenue / 1150 cost / 600 margin),
    AR 3500 total / 300 overdue across 3 customers (2 high-risk)
    -> ROA 6.0, ROE 10.0, project margin 34.29 pct, AR overdue 8.57 pct,
       turnover 2.86, profitability Excellent, liquidity Adequate,
       no executive attention
  August (deteriorating month): net margin 3 pct, revenue growth -20 pct
    -> profitability Poor, executive attention required, project metrics 0
"""

from datetime import date, datetime

import pytest
from pyspark.pipelines.testing import TestPipeline, test_spark  # noqa: F401

test_pipeline = TestPipeline.active()

CATALOG = "solarafrica_finance"
KPIS = f"{CATALOG}.gold.financial_kpis_monthly"
FACT = f"{CATALOG}.silver.fact_project_transactions"

TS = datetime(2026, 12, 5, 6, 0, 0)


def _income_rows():
    """gold.income_statement_monthly mock rows (conftest INCOME_STMT_SCHEMA order)."""
    return [
        # (fiscal_year, fiscal_month, period_key, total_revenue, cost_of_sales,
        #  total_expenses, gross_profit, gross_margin_pct, operating_income,
        #  operating_margin_pct, net_income, net_margin_pct, revenue_growth_mom,
        #  net_income_growth_mom)
        (2026, 7, 202607, 10000.0, 4000.0, 2000.0, 6000.0, 60.0, 4000.0, 40.0,
         3000.0, 30.0, 5.0, 10.0),
        (2026, 8, 202608, 8000.0, 4500.0, 3200.0, 3500.0, 43.75, 300.0, 3.75,
         240.0, 3.0, -20.0, -92.0),
    ]


def _balance_rows():
    """gold.balance_sheet_monthly mock rows (conftest BALANCE_SHEET_SCHEMA order)."""
    return [
        # (fiscal_year, fiscal_month, total_assets, total_liabilities,
        #  total_equity, debt_to_equity_ratio, equity_ratio, assets_change_mom,
        #  liabilities_change_mom)
        (2026, 7, 50000.0, 20000.0, 30000.0, 0.67, 0.60, 2.0, 1.0),
        (2026, 8, 49000.0, 20000.0, 29000.0, 0.69, 0.59, -2.0, 0.0),
    ]


def _ar_rows():
    """gold.ar_aging_summary mock rows (conftest AR_AGING_SCHEMA order)."""
    return [
        # (customer_id, total_outstanding, total_overdue,
        #  weighted_avg_days_outstanding, credit_risk_category)
        ("C-001", 1000.0, 100.0, 30.0, "High Risk"),
        ("C-002", 2000.0, 200.0, 40.0, "Low Risk"),
        ("C-003", 500.0, 0.0, 20.0, "Medium Risk"),
    ]


def _bronze_proj_rows():
    """bronze_raw.proj_trans_posting mock rows (conftest PROJ_TRANS_SCHEMA order).

    All USD (rate fallback 1.0) and all July 2026: PRJ-A twice, PRJ-B once.
    Through the fact flow: sales 1000/500/250, costs 600/300/250, margin
    400/200/0 - identical in USD and original currency.
    """
    return [
        # (RECID, PROJID, CATEGORYID, WORKER, TRANSTYPE, TRANSDATE, CURRENCYID,
        #  COSTPRICE, SALESPRICE, QTY, MODIFIEDDATETIME, _ingestion_timestamp,
        #  _ingestion_date, _source_system)
        (1, "PRJ-A", "CAT1", "W1", "Cost", date(2026, 7, 10), "USD",
         600.0, 1000.0, 1.0, TS, TS, date(2026, 12, 5), "synthetic"),
        (2, "PRJ-A", "CAT1", "W1", "Cost", date(2026, 7, 20), "USD",
         300.0, 500.0, 1.0, TS, TS, date(2026, 12, 5), "synthetic"),
        (3, "PRJ-B", "CAT1", "W2", "Cost", date(2026, 7, 15), "USD",
         250.0, 250.0, 1.0, TS, TS, date(2026, 12, 5), "synthetic"),
    ]


def _run_kpis(test_spark, mock_d365_rates, mock_proj_trans, mock_income_statement,
              mock_balance_sheet, mock_ar_aging):
    mock_d365_rates([])  # USD transactions: fact uses the 1.0 rate fallback
    mock_proj_trans(_bronze_proj_rows())
    mock_income_statement(_income_rows())
    mock_balance_sheet(_balance_rows())
    mock_ar_aging(_ar_rows())

    status = test_pipeline.run(test_spark, {FACT, KPIS})
    assert status.is_success, getattr(status, "error_message", None)

    out = test_spark.table(KPIS)
    rows = {(r["fiscal_year"], r["fiscal_month"]): r for r in out.collect()}
    assert set(rows) == {(2026, 7), (2026, 8)}, f"unexpected months: {sorted(rows)}"
    return rows


def test_july_kpi_values(test_spark, mock_d365_rates, mock_proj_trans, mock_income_statement,
                         mock_balance_sheet, mock_ar_aging):
    """Hand-computed July KPIs: ratios, project rollup, AR metrics."""
    rows = _run_kpis(test_spark, mock_d365_rates, mock_proj_trans, mock_income_statement,
                     mock_balance_sheet, mock_ar_aging)
    july = rows[(2026, 7)]

    # passthrough from the mocked statements
    assert july["total_revenue"] == 10000.0
    assert july["net_income"] == 3000.0
    assert july["total_assets"] == 50000.0

    # project rollup computed through the real fact flow (2 projects, July only)
    assert july["active_projects_count"] == 2
    assert july["project_revenue"] == pytest.approx(1750.0)
    assert july["project_costs"] == pytest.approx(1150.0)
    assert july["project_gross_margin"] == pytest.approx(600.0)
    assert july["project_margin_pct"] == pytest.approx(34.29)

    # AR rollup from the mocked aging summary
    assert july["total_ar_balance"] == 3500.0
    assert july["total_ar_overdue"] == 300.0
    assert july["ar_overdue_pct"] == pytest.approx(8.57)
    assert july["avg_days_outstanding"] == 30.0
    assert july["customer_count_with_ar"] == 3
    assert july["high_risk_customers"] == 2  # High Risk + Medium Risk

    # derived ratios
    assert july["return_on_assets_pct"] == pytest.approx(6.0)
    assert july["return_on_equity_pct"] == pytest.approx(10.0)
    assert july["revenue_per_project"] == pytest.approx(5000.0)
    assert july["ar_turnover_ratio"] == pytest.approx(2.86)


def test_health_flags_and_attention(test_spark, mock_d365_rates, mock_proj_trans,
                                     mock_income_statement, mock_balance_sheet, mock_ar_aging):
    """Health bands and the executive attention flag react to the August month."""
    rows = _run_kpis(test_spark, mock_d365_rates, mock_proj_trans, mock_income_statement,
                     mock_balance_sheet, mock_ar_aging)
    july, august = rows[(2026, 7)], rows[(2026, 8)]

    # July: healthy month
    assert july["profitability_health"] == "Excellent"  # net margin 30 >= 15
    assert july["liquidity_health"] == "Adequate"  # D/E 0.67 <= 1.0
    assert july["ar_health"] == "Excellent"  # overdue 8.57 <= 10
    assert july["executive_attention_required"] is False

    # August: net margin 3 (< 5) and revenue growth -20 (< -10) -> attention
    assert august["profitability_health"] == "Poor"  # 0 < net margin 3 < 5
    assert august["executive_attention_required"] is True

    # August has no project transactions: project metrics coalesce to 0
    assert august["active_projects_count"] == 0
    assert august["project_revenue"] == 0.0
    assert august["project_margin_pct"] == 0.0
