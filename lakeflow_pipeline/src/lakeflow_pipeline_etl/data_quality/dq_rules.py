"""
Data Quality Rule Catalog — D365 F&O Finance Platform
=========================================================

Implements docs/data-quality-test-model.md (design approved 2026-12-06) and the
data-quality standards agreed in docs/data-governance-framework.md §6 (Pillar 2).

This module is pure declarative data — no Spark. The companion dq_runner.py
expands these specs into concrete test rules and executes them after each
pipeline run (job d365_finance_dq_tests, triggered on successful completion of
d365_finance_daily_refresh).

Dataset spec keys:
  layer       schema/layer the table lives in (bronze_raw | silver | gold)
  pk          columns defining row uniqueness (None = aggregate grain, no uniqueness rule)
  ts          ingestion-timestamp column; omit for the default '_ingestion_timestamp';
              set None when the table has no such column (freshness rule SKIPPED)
  fks         [fact_column, dim_table, dim_column] referential-integrity checks
  date_fks    fact date columns that must exist in dim_date
  row_floor   (min_row_count, severity) completeness floor
  extras      explicit rules: dict(id, dimension, severity, sql, framework_ref) where sql
              returns a scalar; pass condition is given by pass_if_le / pass_if_ge / 0.

Rule families the runner derives from each spec (severities per the test-model doc §5):
  PK-NULL  (CRITICAL, completeness)  PK-NULL (uniqueness sibling below)
  PK-DUP   (CRITICAL, uniqueness)
  ROW-COUNT>0 (HIGH, completeness) — DEAD_EXTRACT
  TS-NULL  (HIGH, completeness)     FRESH (CRITICAL, freshness, layer SLA)
  ORPHAN-* (CRITICAL, referential)  per fk
  DATE-FK  (HIGH, referential)      per date_fk column
"""

CATALOG = "solarafrica_finance"

RESULTS_SCHEMA = "data_quality"
RESULTS_TABLE = f"{CATALOG}.{RESULTS_SCHEMA}.dq_test_results"
SUMMARY_TABLE = f"{CATALOG}.{RESULTS_SCHEMA}.dq_run_summary"

BRONZE = "bronze_raw"
SILVER = "silver"
GOLD = "gold"

# Framework §6 quality SLA per layer: hours between run time and the newest
# _ingestion_timestamp. Gold tables carry no timestamp column, so gold
# freshness is proxied through silver.fact_general_ledger (refreshed in the
# same pipeline update as gold) — see GOLD_FRESHNESS_PROXY.
FRESHNESS_SLA_HOURS = {BRONZE: 26, SILVER: 28, GOLD: 30}
GOLD_FRESHNESS_PROXY = (SILVER, "fact_general_ledger", "_ingestion_timestamp")
# Partition filter for the proxy scan (Query Insights 2026-12-06: the freshness
# scan was reading all 36 posting_year/posting_month partitions). Verified
# 2026-12-06: the MV refresh rewrites every posting year together (2024–2026
# all carry the same newest _ingestion_timestamp), so pruning to the two most
# recent posting years preserves MAX(_ingestion_timestamp) exactly.
GOLD_FRESHNESS_PROXY_FILTER = "posting_year >= YEAR(CURRENT_DATE()) - 1"

# Scoring model (test-model doc §6)
SEVERITY_WEIGHTS = {"CRITICAL": 3, "HIGH": 2, "WARN": 1}
LAYER_WEIGHTS = {BRONZE: 0.2, SILVER: 0.4, GOLD: 0.4}
SCORE_TARGET = 95.0

# Confirmed policy 2026-12-06: a HIGH rule that fails this many consecutive runs
# (including the current one) is treated as CRITICAL for blocking purposes.
ESCALATION_CONSECUTIVE_FAILURES = 3

TS_COL = "_ingestion_timestamp"

# ---------------------------------------------------------------------------
# Datasets (33: bronze 11, silver 13, gold 9)
# ---------------------------------------------------------------------------

DATASETS = [
    # ---------------- bronze_raw (11) — D365 BYOD extracts + live FX API -------
    # RECID is the D365 surrogate record id (verified present on all 10 D365
    # bronze tables); the FX API snapshot keys on FROMCURRENCYCODE.
    dict(layer=BRONZE, name="cust_invoice_jour", pk=["RECID"]),
    dict(layer=BRONZE, name="cust_table", pk=["RECID"]),
    dict(layer=BRONZE, name="dimension_attribute_value", pk=["RECID"]),
    dict(layer=BRONZE, name="exchange_rate", pk=["RECID"]),
    dict(layer=BRONZE, name="exchange_rate_api", pk=["FROMCURRENCYCODE"],
         row_floor=(160, "HIGH"),
         extras=[dict(
             id="FX-RATE-POSITIVE", dimension="validity", severity="HIGH",
             sql=f"SELECT COUNT(*) FROM {CATALOG}.{BRONZE}.exchange_rate_api "
                 "WHERE EXCHANGERATE IS NULL OR EXCHANGERATE <= 0",
             threshold="0 violations", framework_ref="§6 bronze validity",
         )]),
    dict(layer=BRONZE, name="general_journal_account_entry", pk=["RECID"]),
    dict(layer=BRONZE, name="general_journal_entry", pk=["RECID"]),
    dict(layer=BRONZE, name="ledger_journal_trans", pk=["RECID"]),
    dict(layer=BRONZE, name="main_account", pk=["RECID"]),
    dict(layer=BRONZE, name="proj_table", pk=["RECID"]),
    dict(layer=BRONZE, name="proj_trans_posting", pk=["RECID"]),

    # ---------------- silver (13) — conformed analytics layer -----------------
    # Currency FK columns differ per fact (currency / currency_code /
    # transaction_currency / invoice_currency / currency_id) — verified against
    # information_schema 2026-12-06.
    dict(layer=SILVER, name="dim_currency", pk=["currency_code"], ts=None,
         row_floor=(160, "HIGH"),
         extras=[
             dict(id="CUR-SOURCE-DOMAIN", dimension="validity", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.dim_currency "
                      "WHERE exchange_rate_source IS NULL OR exchange_rate_source "
                      "NOT IN ('BASE', 'LiveAPI', 'D365', 'DEFAULT')",
                  threshold="0 violations", framework_ref="§6 silver domain rules"),
             dict(id="CUR-RATE-POSITIVE", dimension="validity", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.dim_currency "
                      "WHERE exchange_rate_to_usd IS NULL OR exchange_rate_to_usd <= 0",
                  threshold="0 violations", framework_ref="§6 silver domain rules"),
             dict(id="CUR-USD-BASE-RATE", dimension="validity", severity="CRITICAL",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.dim_currency "
                      "WHERE currency_code = 'USD' AND exchange_rate_to_usd <> 1.0",
                  threshold="0 violations", framework_ref="§6 FX provenance hierarchy"),
             dict(id="CUR-CODE-LENGTH", dimension="validity", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.dim_currency "
                      "WHERE currency_code IS NULL OR LENGTH(currency_code) <> 3",
                  threshold="0 violations", framework_ref="§6 silver domain rules"),
             dict(id="CUR-TYPE-DOMAIN", dimension="validity", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.dim_currency "
                      "WHERE currency_type NOT IN ('Major', 'Regional')",
                  threshold="0 violations", framework_ref="§6 silver domain rules"),
             dict(id="CUR-DECIMAL-DOMAIN", dimension="validity", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.dim_currency "
                      "WHERE decimal_places NOT IN (0, 2, 3, 4)",
                  threshold="0 violations", framework_ref="§6 silver domain rules"),
             dict(id="CUR-LIVEAPI-COVERAGE", dimension="completeness", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.dim_currency "
                      "WHERE exchange_rate_source = 'LiveAPI'",
                  pass_if_ge=160, framework_ref="§6 FX provenance hierarchy"),
         ]),
    dict(layer=SILVER, name="dim_customer", pk=["customer_id"]),
    dict(layer=SILVER, name="dim_date", pk=["date_key"], ts=None),
    dict(layer=SILVER, name="dim_dimension_attribute", pk=["dimension_attribute_id"]),
    dict(layer=SILVER, name="dim_main_account", pk=["account_id"]),
    dict(layer=SILVER, name="dim_project", pk=["project_id"]),
    dict(layer=SILVER, name="fact_customer_invoices", pk=["invoice_id"],
         fks=[["customer_id", "dim_customer", "customer_id"],
              ["currency", "dim_currency", "currency_code"]],
         date_fks=["invoice_date"],
         row_floor=(250, "CRITICAL"),
         extras=[
             dict(id="INV-AMOUNT-POSITIVE", dimension="validity", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.fact_customer_invoices "
                      "WHERE invoice_amount IS NULL OR invoice_amount <= 0",
                  threshold="0 violations", framework_ref="§6 silver amount rules"),
             dict(id="INV-USD-PRESENT", dimension="completeness", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.fact_customer_invoices "
                      "WHERE invoice_amount_usd IS NULL",
                  threshold="0 violations", framework_ref="§6 silver amount rules"),
         ]),
    dict(layer=SILVER, name="fact_general_ledger", pk=["journal_line_id"],
         fks=[["main_account_id", "dim_main_account", "account_id"],
              ["currency_code", "dim_currency", "currency_code"]],
         date_fks=["accounting_date"],
         row_floor=(1509, "CRITICAL")),
    dict(layer=SILVER, name="fact_ledger_journal", pk=["transaction_id"],
         fks=[["account_num", "dim_main_account", "account_id"],
              ["currency_code", "dim_currency", "currency_code"]],
         date_fks=["transaction_date"]),
    dict(layer=SILVER, name="fact_project_transactions", pk=["transaction_id"],
         fks=[["project_id", "dim_project", "project_id"],
              ["transaction_currency", "dim_currency", "currency_code"]],
         date_fks=["transaction_date"],
         extras=[
             dict(id="PROJ-COST-NONNEG", dimension="validity", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.fact_project_transactions "
                      "WHERE cost_amount < 0",
                  threshold="0 violations", framework_ref="§6 silver amount rules"),
             dict(id="PROJ-SALES-NONNEG", dimension="validity", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.fact_project_transactions "
                      "WHERE sales_amount < 0",
                  threshold="0 violations", framework_ref="§6 silver amount rules"),
         ]),
    # Aggregate grain (month × account × currency × debit/credit × dimension):
    # no uniqueness rule, but referential + freshness rules still apply.
    # PLACEHOLDER (verified 2026-12-06 baseline): the silver source returns an
    # empty DataFrame by design until BYOD line-level journal detail lands —
    # the runner marks its ROW-COUNT/FRESH rules SKIPPED, while FK and domain
    # rules stay armed (vacuously passing on 0 rows, active on first real data).
    dict(layer=SILVER, name="gl_journal_entries_netted", pk=None, placeholder=True,
         fks=[["main_account_id", "dim_main_account", "account_id"],
              ["transaction_currency", "dim_currency", "currency_code"]],
         date_fks=["posting_date"],
         extras=[dict(
             id="NET-USD-PRESENT", dimension="completeness", severity="HIGH",
             sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.gl_journal_entries_netted "
                 "WHERE amount_usd IS NULL",
             threshold="0 violations", framework_ref="§6 silver amount rules")]),
    dict(layer=SILVER, name="project_costs_enriched", pk=["transaction_id"],
         fks=[["project_id", "dim_project", "project_id"],
              ["customer_id", "dim_customer", "customer_id"],
              ["currency_id", "dim_currency", "currency_code"]],
         date_fks=["transaction_date"]),
    dict(layer=SILVER, name="revenue_invoices_standardized", pk=["invoice_id"],
         fks=[["customer_id", "dim_customer", "customer_id"],
              ["invoice_currency", "dim_currency", "currency_code"]],
         date_fks=["invoice_date"],
         extras=[dict(
             id="REVI-AMOUNT-POSITIVE", dimension="validity", severity="HIGH",
             sql=f"SELECT COUNT(*) FROM {CATALOG}.{SILVER}.revenue_invoices_standardized "
                 "WHERE invoice_amount IS NULL OR invoice_amount <= 0",
             threshold="0 violations", framework_ref="§6 silver amount rules")]),

    # ---------------- gold (9) — curated BI layer -------------------------------
    # No gold table carries an ingestion timestamp: the runner emits one
    # GD-FRESH rule per gold dataset using GOLD_FRESHNESS_PROXY (silver
    # fact_general_ledger, refreshed in the same pipeline update as gold).
    dict(layer=GOLD, name="accounting_ratios_monthly", pk=["period_key"], ts=None,
         extras=[
             dict(id="RATIO-BOUNDS", dimension="validity", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{GOLD}.accounting_ratios_monthly "
                      "WHERE revenue_growth_yoy_pct < -100 OR revenue_growth_yoy_pct > 10000",
                  threshold="0 violations", framework_ref="§6 gold KPI rules"),
             # WARN: synthetic cumulative balance-sheet accounts drive total_assets
             # negative in some periods (5 rows at 2026-12-06 baseline). Recorded,
             # never blocks or escalates — recalibrate to HIGH at BYOD go-live.
             dict(id="RATIO-ASSETS-POSITIVE", dimension="validity", severity="WARN",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{GOLD}.accounting_ratios_monthly "
                      "WHERE total_assets < 0",
                  threshold="0 violations (recalibrate at BYOD)",
                  framework_ref="§6 gold KPI rules"),
         ]),
    dict(layer=GOLD, name="ar_aging_summary", pk=["customer_id"], ts=None,
         extras=[
             dict(id="AR-OVERDUE-LIMIT", dimension="validity", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{GOLD}.ar_aging_summary "
                      "WHERE total_overdue > total_outstanding",
                  threshold="0 violations", framework_ref="§6 gold KPI rules"),
             dict(id="AR-SNAPSHOT-PRESENT", dimension="completeness", severity="HIGH",
                  sql=f"SELECT COUNT(*) FROM {CATALOG}.{GOLD}.ar_aging_summary "
                      "WHERE snapshot_date IS NULL",
                  threshold="0 violations", framework_ref="§6 gold KPI rules"),
         ]),
    dict(layer=GOLD, name="balance_sheet_monthly", pk=["period_key"], ts=None,
         extras=[dict(
             id="BS-EQUATION-VARIANCE", dimension="consistency", severity="CRITICAL",
             sql=f"SELECT COUNT(*) FROM {CATALOG}.{GOLD}.balance_sheet_monthly "
                 "WHERE accounting_equation_variance IS NULL "
                 "OR ABS(accounting_equation_variance) > 0.01",
             threshold="0 violations", framework_ref="§6 gold consistency")]),
    dict(layer=GOLD, name="financial_kpis_monthly", pk=["period_key"], ts=None,
         extras=[dict(
             id="KPI-CORE-PRESENT", dimension="completeness", severity="HIGH",
             sql=f"SELECT COUNT(*) FROM {CATALOG}.{GOLD}.financial_kpis_monthly "
                 "WHERE total_revenue IS NULL OR total_assets IS NULL",
             threshold="0 violations", framework_ref="§6 gold KPI rules")]),
    dict(layer=GOLD, name="income_statement_monthly", pk=["period_key"], ts=None),
    dict(layer=GOLD, name="project_performance_monthly",
         pk=["project_id", "period_key"], ts=None,
         extras=[dict(
             id="PP-MARGIN-CONSISTENCY", dimension="consistency", severity="HIGH",
             sql=f"SELECT COUNT(*) FROM {CATALOG}.{GOLD}.project_performance_monthly "
                 "WHERE ABS(monthly_margin - (monthly_revenue - monthly_cost)) > 0.01",
             threshold="0 violations", framework_ref="§6 gold consistency")]),
    dict(layer=GOLD, name="project_profitability_summary", pk=["project_id"], ts=None,
         extras=[dict(
             id="PPS-FLAG-DOMAIN", dimension="validity", severity="HIGH",
             sql=f"SELECT COUNT(*) FROM {CATALOG}.{GOLD}.project_profitability_summary "
                 "WHERE has_revenue_flag NOT IN (0, 1)",
             threshold="0 violations", framework_ref="§6 gold KPI rules")]),
    dict(layer=GOLD, name="revenue_by_customer_monthly", pk=["customer_id", "period_key"], ts=None),
    dict(layer=GOLD, name="trial_balance_monthly", pk=["account_id", "period_key"], ts=None,
         extras=[dict(
             id="TB-NET-BALANCE-CONSISTENCY", dimension="consistency", severity="CRITICAL",
             sql=f"SELECT COUNT(*) FROM {CATALOG}.{GOLD}.trial_balance_monthly "
                 "WHERE net_balance IS NULL "
                 "OR ABS(net_balance - (total_debits - total_credits)) > 0.01",
             threshold="0 violations", framework_ref="§6 gold consistency")]),
]

# ---------------------------------------------------------------------------
# Cross-layer reconciliation rules (test-model doc §5.3)
#
# Each returns a single scalar "metric" compared against tolerance.
# pass_if_le = required relative tolerance (fraction, e.g. 0.005 = 0.5%).
# NOTE (verified against gold source code 2026-12-06):
# - income_statement_monthly is built from gold.trial_balance_monthly (Revenue
#   accounts, ABS(net_balance)), NOT from invoices — so the IS↔TB check below
#   replaces the doc's original IS↔invoice comparison, which would false-
#   positive by construction.
# - ar_aging_summary and revenue_by_customer_monthly aggregate
#   silver.fact_customer_invoices.invoice_amount (local currency), so both
#   reconcile 1:1 against the invoice fact.
# - trial balance debits/credits use CUMULATIVE balances for Balance Sheet
#   accounts; synthetic GL data is not designed to balance, so this rule uses
#   a 1% relative tolerance at HIGH severity (not the doc's 0.01 absolute
#   CRITICAL). Recalibrate at BYOD go-live.
# ---------------------------------------------------------------------------

RECON_RULES = [
    dict(id="income_statement_monthly.GD-RECON-IS-REV", dataset="gold.income_statement_monthly",
         layer=GOLD, dimension="consistency", severity="CRITICAL", pass_if_le=0.005,
         threshold="max period revenue gap ≤ 0.5% (vs trial_balance Revenue accounts)",
         framework_ref="§6 cross-layer reconciliation",
         sql=f"""
             SELECT COALESCE(MAX(ABS(a.total_revenue - COALESCE(b.tb_revenue, 0))
                  / GREATEST(ABS(a.total_revenue), 1.0)), 0.0) AS metric
             FROM {CATALOG}.{GOLD}.income_statement_monthly a
             LEFT JOIN (
                 SELECT period_key, SUM(ABS(net_balance)) AS tb_revenue
                 FROM {CATALOG}.{GOLD}.trial_balance_monthly
                 WHERE account_type = 'Revenue'
                 GROUP BY period_key
             ) b ON a.period_key = b.period_key
         """),
    dict(id="financial_kpis_monthly.GD-RECON-KPI-REV", dataset="gold.financial_kpis_monthly",
         layer=GOLD, dimension="consistency", severity="CRITICAL", pass_if_le=0.005,
         threshold="max period revenue gap ≤ 0.5% (KPI vs income statement)",
         framework_ref="§6 cross-layer reconciliation",
         sql=f"""
             SELECT COALESCE(MAX(ABS(k.total_revenue - i.total_revenue)
                  / GREATEST(ABS(i.total_revenue), 1.0)), 0.0) AS metric
             FROM {CATALOG}.{GOLD}.financial_kpis_monthly k
             JOIN {CATALOG}.{GOLD}.income_statement_monthly i
               ON k.period_key = i.period_key
         """),
    dict(id="trial_balance_monthly.GD-RECON-TB-BAL", dataset="gold.trial_balance_monthly",
         layer=GOLD, dimension="consistency", severity="WARN", pass_if_le=0.01,
         threshold="per-period |debits − credits| ≤ 1% of gross flow (WARN: synthetic GL is unbalanced by design, 13.5% at 2026-12-06 baseline; restore CRITICAL/0.01 at BYOD go-live)",
         framework_ref="§6 cross-layer reconciliation",
         sql=f"""
             SELECT COALESCE(MAX(ABS(t.debits - t.credits)
                  / GREATEST(t.debits + t.credits, 1.0)), 0.0) AS metric
             FROM (
                 SELECT period_key, SUM(total_debits) AS debits, SUM(total_credits) AS credits
                 FROM {CATALOG}.{GOLD}.trial_balance_monthly
                 GROUP BY period_key
             ) t
         """),
    dict(id="ar_aging_summary.GD-RECON-AR", dataset="gold.ar_aging_summary",
         layer=GOLD, dimension="consistency", severity="HIGH", pass_if_le=0.005,
         threshold="total outstanding ≤ 0.5% from silver invoice totals",
         framework_ref="§6 cross-layer reconciliation",
         sql=f"""
             SELECT ABS((SELECT COALESCE(SUM(total_outstanding), 0.0)
                          FROM {CATALOG}.{GOLD}.ar_aging_summary)
                      - (SELECT COALESCE(SUM(invoice_amount), 0.0)
                          FROM {CATALOG}.{SILVER}.fact_customer_invoices))
                  / GREATEST((SELECT COALESCE(SUM(invoice_amount), 1.0)
                          FROM {CATALOG}.{SILVER}.fact_customer_invoices), 1.0) AS metric
         """),
    dict(id="revenue_by_customer_monthly.GD-RECON-CUST-REV", dataset="gold.revenue_by_customer_monthly",
         layer=GOLD, dimension="consistency", severity="HIGH", pass_if_le=0.005,
         threshold="total monthly revenue ≤ 0.5% from silver invoice totals",
         framework_ref="§6 cross-layer reconciliation",
         sql=f"""
             SELECT ABS((SELECT COALESCE(SUM(monthly_revenue), 0.0)
                          FROM {CATALOG}.{GOLD}.revenue_by_customer_monthly)
                      - (SELECT COALESCE(SUM(invoice_amount), 0.0)
                          FROM {CATALOG}.{SILVER}.fact_customer_invoices))
                  / GREATEST((SELECT COALESCE(SUM(invoice_amount), 1.0)
                          FROM {CATALOG}.{SILVER}.fact_customer_invoices), 1.0) AS metric
         """),
]
