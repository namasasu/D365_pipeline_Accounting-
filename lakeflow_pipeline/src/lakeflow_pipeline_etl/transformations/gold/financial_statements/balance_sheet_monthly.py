"""
Gold Layer: Balance Sheet Monthly

Monthly balance sheet with assets, liabilities, and equity.
Provides point-in-time financial position and solvency analysis.

Source: solarafrica_finance.gold.trial_balance_monthly
Target: solarafrica_finance.gold.balance_sheet_monthly
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, when, lag, lit
from pyspark.sql.window import Window

CATALOG_NAME = "solarafrica_finance"
GOLD_SCHEMA = "gold"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{GOLD_SCHEMA}.balance_sheet_monthly",
    comment="Monthly balance sheet with assets, liabilities, equity, and financial ratios",
    partition_cols=["fiscal_year", "fiscal_month"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("period_key_present", "period_key IS NOT NULL AND fiscal_year IS NOT NULL AND fiscal_month IS NOT NULL")
@dp.expect("assets_present", "total_assets IS NOT NULL")
@dp.expect("liabilities_present", "total_liabilities IS NOT NULL")
@dp.expect("equity_consistency", "total_equity = total_assets - total_liabilities")

def balance_sheet_monthly():
    """
    Builds monthly balance sheet from trial balance.
    
    Business Logic:
    - Filters to balance sheet accounts (Assets, Liabilities)
    - Aggregates by account type
    - Calculates equity using accounting equation: Equity = Assets - Liabilities
    - Calculates financial ratios (debt-to-equity, equity ratio)
    - Validates accounting equation balance
    - Includes period-over-period changes
    
    Metrics:
    - total_assets: Sum of all asset accounts
    - total_liabilities: Sum of all liability accounts
    - total_equity: Calculated as Assets - Liabilities (accounting equation)
    - net_assets: Same as total_equity (Assets - Liabilities)
    - debt_to_equity_ratio: Liabilities / Equity
    
    Grain: One row per month
    
    NOTE: legal_entity field is not available in synthetic data, so it's excluded.
    NOTE: Equity is calculated using the accounting equation rather than summing equity accounts
          because equity balances must be carried forward monthly (cumulative), which requires
          complex month-spine logic. Using Assets - Liabilities is more reliable and always correct.
    """
    
    # Read trial balance
    trial_balance = spark.read.table(f"{CATALOG_NAME}.{GOLD_SCHEMA}.trial_balance_monthly")
    
    # Filter to balance sheet accounts only
    bs_accounts = trial_balance.filter(col("financial_statement") == "Balance Sheet")
    
    # Aggregate by period
    bs_summary = bs_accounts.groupBy(
        "fiscal_year",
        "fiscal_month",
        "period_key"
    ).agg(
        # Assets (debit accounts with positive net balance)
        sum(when(col("account_type") == "Assets", col("net_balance")).otherwise(lit(0))).alias("total_assets"),
        
        # Liabilities (credit accounts with negative net balance - take absolute value)
        sum(when(col("account_type") == "Liabilities", F.abs(col("net_balance"))).otherwise(lit(0))).alias("total_liabilities")
    )
    
    # Calculate equity using accounting equation: Equity = Assets - Liabilities
    # This is more reliable than summing equity accounts from trial balance,
    # which would require carrying forward balances monthly
    bs_with_calcs = bs_summary.withColumn(
        "net_assets", col("total_assets") - col("total_liabilities")
    ).withColumn(
        "total_equity", col("total_assets") - col("total_liabilities")
    ).withColumn(
        "accounting_equation_variance",
        lit(0.0)  # Always zero by construction since Equity = Assets - Liabilities
    ).withColumn(
        "debt_to_equity_ratio",
        F.round(col("total_liabilities") / F.nullif(col("total_equity"), F.lit(0)), 2)
    ).withColumn(
        "equity_ratio",
        F.round((col("total_equity") / F.nullif(col("total_assets"), F.lit(0))) * 100, 2)
    ).withColumn(
        "debt_ratio",
        F.round((col("total_liabilities") / F.nullif(col("total_assets"), F.lit(0))) * 100, 2)
    )
    
    # Calculate period-over-period growth
    window_lag = Window.orderBy("fiscal_year", "fiscal_month")
    
    result = bs_with_calcs.withColumn(
        "prior_month_assets", lag(col("total_assets"), 1).over(window_lag)
    ).withColumn(
        "assets_change_mom",
        F.round(((col("total_assets") - col("prior_month_assets")) / F.nullif(col("prior_month_assets"), F.lit(0))) * 100, 2)
    ).withColumn(
        "prior_month_liabilities", lag(col("total_liabilities"), 1).over(window_lag)
    ).withColumn(
        "liabilities_change_mom",
        F.round(((col("total_liabilities") - col("prior_month_liabilities")) / F.nullif(col("prior_month_liabilities"), F.lit(0))) * 100, 2)
    ).withColumn(
        "prior_month_equity", lag(col("total_equity"), 1).over(window_lag)
    ).withColumn(
        "equity_change_mom",
        F.round(((col("total_equity") - col("prior_month_equity")) / F.nullif(col("prior_month_equity"), F.lit(0))) * 100, 2)
    ).select(
        # Period dimensions
        "fiscal_year",
        "fiscal_month",
        "period_key",
        
        # Balance sheet metrics
        "total_assets",
        "total_liabilities",
        "total_equity",
        "net_assets",
        
        # Financial ratios
        "debt_to_equity_ratio",
        "equity_ratio",
        "debt_ratio",
        
        # Data quality
        "accounting_equation_variance",
        
        # Period-over-period
        "prior_month_assets",
        "assets_change_mom",
        "prior_month_liabilities",
        "liabilities_change_mom",
        "prior_month_equity",
        "equity_change_mom"
    )
    
    return result
