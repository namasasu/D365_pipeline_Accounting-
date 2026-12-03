"""
Gold Layer: Accounting Ratios Monthly

Comprehensive financial performance ratios combining income statement and balance sheet data.
Calculates profitability, leverage, efficiency, and growth ratios for executive reporting.

Sources: 
- solarafrica_finance.gold.income_statement_monthly
- solarafrica_finance.gold.balance_sheet_monthly

Target: solarafrica_finance.gold.accounting_ratios_monthly
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, lag, round as sql_round
from pyspark.sql.window import Window

CATALOG_NAME = "solarafrica_finance"
GOLD_SCHEMA = "gold"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{GOLD_SCHEMA}.accounting_ratios_monthly",
    comment="Comprehensive accounting ratios for financial performance analysis including profitability, leverage, efficiency, and growth metrics",
    partition_cols=["fiscal_year", "fiscal_month"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data Quality Expectations
@dp.expect("valid_period", "fiscal_year >= 2020 AND fiscal_month BETWEEN 1 AND 12")
@dp.expect("consistent_denominator_bs", "total_assets > 0 AND total_equity > 0")
@dp.expect("consistent_denominator_is", "total_revenue >= 0")
@dp.expect("reasonable_roe", "roe IS NULL OR (roe BETWEEN -200 AND 200)")
@dp.expect("reasonable_roa", "roa IS NULL OR (roa BETWEEN -100 AND 100)")
def accounting_ratios_monthly():
    """
    Calculates comprehensive accounting ratios from financial statements.
    
    Ratio Categories:
    1. PROFITABILITY RATIOS - How well the company generates profit
       - ROE (Return on Equity)
       - ROA (Return on Assets)
       - ROIC (Return on Invested Capital)
       - Gross Margin, Operating Margin, Net Margin
    
    2. LEVERAGE RATIOS - Capital structure and solvency
       - Debt-to-Equity Ratio
       - Debt-to-Assets Ratio
       - Equity Multiplier
       - Financial Leverage
    
    3. EFFICIENCY RATIOS - Asset utilization effectiveness
       - Asset Turnover
       - Equity Turnover
       - Revenue per Asset
    
    4. GROWTH RATIOS - Period-over-period performance
       - Revenue Growth (MoM, YoY)
       - Net Income Growth (MoM, YoY)
       - Asset Growth (MoM)
       - Equity Growth (MoM)
    
    Grain: One row per month
    """
    
    # Read income statement
    income_stmt = spark.read.table(f"{CATALOG_NAME}.{GOLD_SCHEMA}.income_statement_monthly")
    
    # Read balance sheet
    balance_sheet = spark.read.table(f"{CATALOG_NAME}.{GOLD_SCHEMA}.balance_sheet_monthly")
    
    # Join income statement and balance sheet
    # Income statement is flow (period), balance sheet is stock (point-in-time at month-end)
    combined = income_stmt.alias("is").join(
        balance_sheet.alias("bs"),
        on=[
            col("is.fiscal_year") == col("bs.fiscal_year"),
            col("is.fiscal_month") == col("bs.fiscal_month")
        ],
        how="inner"
    ).select(
        # Dimensions
        col("is.fiscal_year").alias("fiscal_year"),
        col("is.fiscal_month").alias("fiscal_month"),
        col("is.period_key").alias("period_key"),
        
        # Income Statement Metrics
        col("is.total_revenue").alias("total_revenue"),
        col("is.gross_profit").alias("gross_profit"),
        col("is.operating_income").alias("operating_income"),
        col("is.net_income").alias("net_income"),
        col("is.gross_margin_pct").alias("gross_margin_pct"),
        col("is.operating_margin_pct").alias("operating_margin_pct"),
        col("is.net_margin_pct").alias("net_margin_pct"),
        
        # Balance Sheet Metrics
        col("bs.total_assets").alias("total_assets"),
        col("bs.total_liabilities").alias("total_liabilities"),
        col("bs.total_equity").alias("total_equity"),
        col("bs.debt_to_equity_ratio").alias("debt_to_equity_ratio"),
        col("bs.equity_ratio").alias("equity_ratio"),
        col("bs.debt_ratio").alias("debt_ratio")
    )
    
    # Calculate average assets and equity for turnover ratios
    # Use lag to get prior period values for averaging
    window_spec = Window.orderBy("fiscal_year", "fiscal_month")
    
    with_averages = combined.withColumn(
        "prior_total_assets", lag(col("total_assets"), 1).over(window_spec)
    ).withColumn(
        "prior_total_equity", lag(col("total_equity"), 1).over(window_spec)
    ).withColumn(
        "prior_total_revenue", lag(col("total_revenue"), 1).over(window_spec)
    ).withColumn(
        "prior_net_income", lag(col("net_income"), 1).over(window_spec)
    ).withColumn(
        "avg_total_assets",
        (col("total_assets") + F.coalesce(col("prior_total_assets"), col("total_assets"))) / 2
    ).withColumn(
        "avg_total_equity",
        (col("total_equity") + F.coalesce(col("prior_total_equity"), col("total_equity"))) / 2
    )
    
    # ============================================
    # CALCULATE ALL RATIOS
    # ============================================
    ratios = with_averages.withColumn(
        # === PROFITABILITY RATIOS ===
        # Return on Equity (ROE) = Net Income / Average Equity
        "roe",
        sql_round((col("net_income") / F.nullif(col("avg_total_equity"), F.lit(0))) * 100, 2)
    ).withColumn(
        # Return on Assets (ROA) = Net Income / Average Assets
        "roa",
        sql_round((col("net_income") / F.nullif(col("avg_total_assets"), F.lit(0))) * 100, 2)
    ).withColumn(
        # Return on Invested Capital (ROIC) = Operating Income / (Equity + Debt)
        "roic",
        sql_round((col("operating_income") / F.nullif(col("total_equity") + col("total_liabilities"), F.lit(0))) * 100, 2)
    ).withColumn(
        # === LEVERAGE RATIOS ===
        # Equity Multiplier = Assets / Equity (measures financial leverage)
        "equity_multiplier",
        sql_round(col("total_assets") / F.nullif(col("total_equity"), F.lit(0)), 2)
    ).withColumn(
        # Financial Leverage = Assets / Equity (alternative name for equity multiplier)
        "financial_leverage",
        sql_round(col("total_assets") / F.nullif(col("total_equity"), F.lit(0)), 2)
    ).withColumn(
        # === EFFICIENCY RATIOS ===
        # Asset Turnover = Revenue / Average Assets (how efficiently assets generate revenue)
        "asset_turnover",
        sql_round(col("total_revenue") / F.nullif(col("avg_total_assets"), F.lit(0)), 2)
    ).withColumn(
        # Equity Turnover = Revenue / Average Equity
        "equity_turnover",
        sql_round(col("total_revenue") / F.nullif(col("avg_total_equity"), F.lit(0)), 2)
    ).withColumn(
        # Revenue per Asset Dollar
        "revenue_per_asset_dollar",
        sql_round(col("total_revenue") / F.nullif(col("total_assets"), F.lit(0)), 2)
    ).withColumn(
        # === DUPONT ANALYSIS COMPONENTS ===
        # DuPont ROE = Net Margin × Asset Turnover × Equity Multiplier
        "dupont_roe",
        sql_round(
            (col("net_margin_pct") / 100) * 
            (col("total_revenue") / F.nullif(col("avg_total_assets"), F.lit(0))) * 
            (col("total_assets") / F.nullif(col("total_equity"), F.lit(0))) * 100,
            2
        )
    ).withColumn(
        # === GROWTH RATIOS (MoM) ===
        # Revenue Growth Month-over-Month
        "revenue_growth_mom_pct",
        sql_round(
            ((col("total_revenue") - col("prior_total_revenue")) / F.nullif(col("prior_total_revenue"), F.lit(0))) * 100,
            2
        )
    ).withColumn(
        # Net Income Growth Month-over-Month
        "net_income_growth_mom_pct",
        sql_round(
            ((col("net_income") - col("prior_net_income")) / F.nullif(col("prior_net_income"), F.lit(0))) * 100,
            2
        )
    ).withColumn(
        # Asset Growth Month-over-Month
        "asset_growth_mom_pct",
        sql_round(
            ((col("total_assets") - col("prior_total_assets")) / F.nullif(col("prior_total_assets"), F.lit(0))) * 100,
            2
        )
    ).withColumn(
        # Equity Growth Month-over-Month
        "equity_growth_mom_pct",
        sql_round(
            ((col("total_equity") - col("prior_total_equity")) / F.nullif(col("prior_total_equity"), F.lit(0))) * 100,
            2
        )
    )
    
    # Calculate Year-over-Year metrics (12 month lag)
    window_yoy = Window.orderBy("fiscal_year", "fiscal_month")
    
    ratios_with_yoy = ratios.withColumn(
        "total_revenue_yoy_lag", lag(col("total_revenue"), 12).over(window_yoy)
    ).withColumn(
        "net_income_yoy_lag", lag(col("net_income"), 12).over(window_yoy)
    ).withColumn(
        # Revenue Growth Year-over-Year
        "revenue_growth_yoy_pct",
        sql_round(
            ((col("total_revenue") - col("total_revenue_yoy_lag")) / F.nullif(col("total_revenue_yoy_lag"), F.lit(0))) * 100,
            2
        )
    ).withColumn(
        # Net Income Growth Year-over-Year
        "net_income_growth_yoy_pct",
        sql_round(
            ((col("net_income") - col("net_income_yoy_lag")) / F.nullif(col("net_income_yoy_lag"), F.lit(0))) * 100,
            2
        )
    )
    
    # === FINANCIAL HEALTH INDICATORS ===
    result = ratios_with_yoy.withColumn(
        # Profitability Health (based on ROE)
        "profitability_health",
        F.when(col("roe") >= 15, "Excellent")
         .when(col("roe") >= 10, "Good")
         .when(col("roe") >= 5, "Fair")
         .when(col("roe") >= 0, "Weak")
         .otherwise("Loss")
    ).withColumn(
        # Leverage Health (based on Debt-to-Equity)
        "leverage_health",
        F.when(col("debt_to_equity_ratio") <= 1.0, "Conservative")
         .when(col("debt_to_equity_ratio") <= 2.0, "Moderate")
         .when(col("debt_to_equity_ratio") <= 3.0, "Aggressive")
         .otherwise("High Risk")
    ).withColumn(
        # Efficiency Health (based on Asset Turnover)
        "efficiency_health",
        F.when(col("asset_turnover") >= 2.0, "Excellent")
         .when(col("asset_turnover") >= 1.0, "Good")
         .when(col("asset_turnover") >= 0.5, "Fair")
         .otherwise("Weak")
    ).select(
        # === DIMENSIONS ===
        "fiscal_year",
        "fiscal_month",
        "period_key",
        
        # === BASE FINANCIALS (for context) ===
        "total_revenue",
        "net_income",
        "total_assets",
        "total_liabilities",
        "total_equity",
        
        # === PROFITABILITY RATIOS ===
        "roe",                      # Return on Equity
        "roa",                      # Return on Assets
        "roic",                     # Return on Invested Capital
        "gross_margin_pct",         # Gross Profit Margin
        "operating_margin_pct",     # Operating Margin
        "net_margin_pct",          # Net Profit Margin
        
        # === LEVERAGE RATIOS ===
        "debt_to_equity_ratio",     # Debt to Equity
        "debt_ratio",               # Debt to Assets
        "equity_ratio",             # Equity to Assets
        "equity_multiplier",        # Assets / Equity
        "financial_leverage",       # Same as equity multiplier
        
        # === EFFICIENCY RATIOS ===
        "asset_turnover",           # Revenue / Avg Assets
        "equity_turnover",          # Revenue / Avg Equity
        "revenue_per_asset_dollar", # Revenue / Assets
        
        # === DUPONT ANALYSIS ===
        "dupont_roe",              # Decomposed ROE
        
        # === GROWTH RATIOS ===
        "revenue_growth_mom_pct",
        "net_income_growth_mom_pct",
        "asset_growth_mom_pct",
        "equity_growth_mom_pct",
        "revenue_growth_yoy_pct",
        "net_income_growth_yoy_pct",
        
        # === HEALTH INDICATORS ===
        "profitability_health",
        "leverage_health",
        "efficiency_health"
    )
    
    return result
