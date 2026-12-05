"""
Gold Layer: Financial KPIs Monthly

Executive dashboard KPIs combining financial statements, projects, and revenue metrics.
Single source of truth for monthly financial performance tracking.

Sources:
- solarafrica_finance.gold.income_statement_monthly
- solarafrica_finance.gold.balance_sheet_monthly
- solarafrica_finance.gold.project_profitability_summary
- solarafrica_finance.gold.ar_aging_summary

Target: solarafrica_finance.gold.financial_kpis_monthly
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, count, lit, coalesce, when

CATALOG_NAME = "solarafrica_finance"
GOLD_SCHEMA = "gold"
SILVER_SCHEMA = "silver"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{GOLD_SCHEMA}.financial_kpis_monthly",
    comment="Executive financial KPIs combining P&L, balance sheet, projects, and AR metrics for dashboard reporting",
    partition_cols=["fiscal_year"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("period_key_present", "period_key IS NOT NULL")
@dp.expect("fiscal_period_present", "fiscal_year IS NOT NULL AND fiscal_month IS NOT NULL")
@dp.expect("revenue_present", "total_revenue IS NOT NULL")
@dp.expect("assets_present", "total_assets IS NOT NULL")
def financial_kpis_monthly():
    """
    Builds comprehensive executive KPI dashboard combining all financial metrics.
    
    Business Logic:
    - Combines income statement, balance sheet, project, and AR metrics
    - Calculates key financial ratios and performance indicators
    - Supports executive dashboard requirements for 06:00 AM briefings
    - Provides single source of truth for monthly performance
    
    KPI Categories:
    1. Income Statement KPIs: Revenue, expenses, profitability
    2. Balance Sheet KPIs: Assets, liabilities, equity, ratios
    3. Project KPIs: Active projects, profitability, margin
    4. Receivables KPIs: AR balance, aging, collection metrics
    5. Operational KPIs: Transaction volumes, efficiency metrics
    
    Grain: One row per month
    """
    
    # Read source gold tables
    income_stmt = spark.read.table(f"{CATALOG_NAME}.{GOLD_SCHEMA}.income_statement_monthly")
    balance_sheet = spark.read.table(f"{CATALOG_NAME}.{GOLD_SCHEMA}.balance_sheet_monthly")
    
    # Project metrics aggregated to monthly level
    proj_trans = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_project_transactions")
    proj_monthly = proj_trans.groupBy(
        col("transaction_year").alias("fiscal_year"),
        col("transaction_month").alias("fiscal_month")
    ).agg(
        F.countDistinct("project_id").alias("active_projects_count"),
        sum("sales_amount").alias("project_revenue"),
        sum("cost_amount").alias("project_costs"),
        sum("gross_margin_usd").alias("project_gross_margin")
    ).withColumn(
        "project_margin_pct",
        F.round((col("project_gross_margin") / F.nullif(col("project_revenue"), F.lit(0))) * 100, 2)
    )
    
    # AR metrics - summarize to monthly snapshot
    ar_summary = spark.read.table(f"{CATALOG_NAME}.{GOLD_SCHEMA}.ar_aging_summary")
    ar_monthly = ar_summary.select(
        sum("total_outstanding").alias("total_ar_balance"),
        sum("total_overdue").alias("total_ar_overdue"),
        F.round(F.avg("weighted_avg_days_outstanding"), 1).alias("avg_days_outstanding"),
        count("customer_id").alias("customer_count_with_ar"),
        F.countDistinct(when(col("credit_risk_category").isin(["High Risk", "Medium Risk"]), col("customer_id"))).alias("high_risk_customers")
    ).withColumn(
        "ar_overdue_pct",
        F.round((col("total_ar_overdue") / F.nullif(col("total_ar_balance"), F.lit(0))) * 100, 2)
    )
    
    # Join all metrics together
    kpis_base = income_stmt.join(
        balance_sheet,
        (income_stmt["fiscal_year"] == balance_sheet["fiscal_year"]) &
        (income_stmt["fiscal_month"] == balance_sheet["fiscal_month"]),
        "inner"
    ).select(
        income_stmt["fiscal_year"],
        income_stmt["fiscal_month"],
        income_stmt["period_key"],
        
        # Income statement metrics
        income_stmt["total_revenue"],
        income_stmt["cost_of_sales"],
        income_stmt["total_expenses"],
        income_stmt["gross_profit"],
        income_stmt["gross_margin_pct"],
        income_stmt["operating_income"],
        income_stmt["operating_margin_pct"],
        income_stmt["net_income"],
        income_stmt["net_margin_pct"],
        income_stmt["revenue_growth_mom"],
        income_stmt["net_income_growth_mom"],
        
        # Balance sheet metrics
        balance_sheet["total_assets"],
        balance_sheet["total_liabilities"],
        balance_sheet["total_equity"],
        balance_sheet["debt_to_equity_ratio"],
        balance_sheet["equity_ratio"],
        balance_sheet["assets_change_mom"],
        balance_sheet["liabilities_change_mom"]
    )
    
    # Join project metrics
    kpis_with_projects = kpis_base.join(
        proj_monthly,
        (kpis_base["fiscal_year"] == proj_monthly["fiscal_year"]) &
        (kpis_base["fiscal_month"] == proj_monthly["fiscal_month"]),
        "left"
    ).select(
        kpis_base["*"],
        coalesce(proj_monthly["active_projects_count"], lit(0)).alias("active_projects_count"),
        coalesce(proj_monthly["project_revenue"], lit(0)).alias("project_revenue"),
        coalesce(proj_monthly["project_costs"], lit(0)).alias("project_costs"),
        coalesce(proj_monthly["project_gross_margin"], lit(0)).alias("project_gross_margin"),
        coalesce(proj_monthly["project_margin_pct"], lit(0)).alias("project_margin_pct")
    )
    
    # Join AR summary (single-row aggregate) on a literal join key.
    # An INNER JOIN with an explicit condition replaces the former CROSS join,
    # allowing this materialized view to refresh incrementally instead of
    # being fully recomputed on every pipeline update.
    ar_monthly = ar_monthly.withColumn("ar_join_key", lit(1))
    result = kpis_with_projects.withColumn("ar_join_key", lit(1)).join(
        ar_monthly,
        "ar_join_key",
        "inner"
    ).select(
        # Period dimensions
        "fiscal_year",
        "fiscal_month",
        "period_key",
        
        # ========== INCOME STATEMENT KPIs ==========
        "total_revenue",
        "cost_of_sales",
        "total_expenses",
        "gross_profit",
        "gross_margin_pct",
        "operating_income",
        "operating_margin_pct",
        "net_income",
        "net_margin_pct",
        "revenue_growth_mom",
        "net_income_growth_mom",
        
        # ========== BALANCE SHEET KPIs ==========
        "total_assets",
        "total_liabilities",
        "total_equity",
        "debt_to_equity_ratio",
        "equity_ratio",
        "assets_change_mom",
        "liabilities_change_mom",
        
        # ========== PROJECT KPIs ==========
        "active_projects_count",
        "project_revenue",
        "project_costs",
        "project_gross_margin",
        "project_margin_pct",
        
        # ========== ACCOUNTS RECEIVABLE KPIs ==========
        "total_ar_balance",
        "total_ar_overdue",
        "ar_overdue_pct",
        "avg_days_outstanding",
        "customer_count_with_ar",
        "high_risk_customers"
    ).withColumn(
        # ========== CALCULATED FINANCIAL RATIOS ==========
        "return_on_assets_pct",
        F.round((col("net_income") / F.nullif(col("total_assets"), F.lit(0))) * 100, 2)
    ).withColumn(
        "return_on_equity_pct",
        F.round((col("net_income") / F.nullif(col("total_equity"), F.lit(0))) * 100, 2)
    ).withColumn(
        "revenue_per_project",
        F.round(col("total_revenue") / F.nullif(col("active_projects_count"), F.lit(0)), 2)
    ).withColumn(
        "ar_turnover_ratio",
        F.round(col("total_revenue") / F.nullif(col("total_ar_balance"), F.lit(0)), 2)
    ).withColumn(
        # ========== PERFORMANCE INDICATORS ==========
        "profitability_health",
        when(col("net_margin_pct") >= 15, "Excellent")
        .when(col("net_margin_pct") >= 10, "Good")
        .when(col("net_margin_pct") >= 5, "Fair")
        .when(col("net_margin_pct") > 0, "Poor")
        .otherwise("Loss")
    ).withColumn(
        "liquidity_health",
        when(col("debt_to_equity_ratio") <= 0.5, "Strong")
        .when(col("debt_to_equity_ratio") <= 1.0, "Adequate")
        .when(col("debt_to_equity_ratio") <= 2.0, "Moderate")
        .otherwise("Weak")
    ).withColumn(
        "ar_health",
        when(col("ar_overdue_pct") <= 10, "Excellent")
        .when(col("ar_overdue_pct") <= 20, "Good")
        .when(col("ar_overdue_pct") <= 30, "Fair")
        .otherwise("Poor")
    ).withColumn(
        # ========== EXECUTIVE SUMMARY FLAG ==========
        "executive_attention_required",
        when(
            (col("net_margin_pct") < 5) |
            (col("revenue_growth_mom") < -10) |
            (col("ar_overdue_pct") > 30) |
            (col("debt_to_equity_ratio") > 2.0),
            True
        ).otherwise(False)
    )
    
    return result
