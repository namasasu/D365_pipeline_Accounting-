"""
Gold Layer: Income Statement Monthly

Monthly Profit & Loss statement with revenue, expenses, and profitability metrics.
Supports executive financial reporting and period-over-period analysis.

Source: solarafrica_finance.gold.trial_balance_monthly
Target: solarafrica_finance.gold.income_statement_monthly
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, when, lag, lit
from pyspark.sql.window import Window

CATALOG_NAME = "solarafrica_finance"
GOLD_SCHEMA = "gold"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{GOLD_SCHEMA}.income_statement_monthly",
    comment="Monthly income statement (P&L) with revenue, expenses, and profitability for executive reporting",
    partition_cols=["fiscal_year", "fiscal_month"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("period_key_present", "period_key IS NOT NULL AND fiscal_year IS NOT NULL AND fiscal_month IS NOT NULL")
@dp.expect("revenue_present", "total_revenue IS NOT NULL")
@dp.expect("expenses_present", "total_all_expenses IS NOT NULL")
@dp.expect("gross_profit_consistency", "gross_profit = total_revenue - cost_of_sales")

def income_statement_monthly():
    """
    Builds monthly income statement from trial balance.
    
    Business Logic:
    - Filters to P&L accounts (Revenue and Expense)
    - Aggregates by account category
    - Calculates gross profit, operating income, and net income
    - Includes margin percentages and MoM growth
    
    Metrics:
    - total_revenue: Sum of revenue accounts
    - cost_of_sales: Direct costs of revenue generation
    - total_expenses: Operating expenses
    - gross_profit: Revenue - Cost of Sales
    - operating_income: Gross Profit - Operating Expenses
    - net_income: Total Revenue - Total Expenses
    
    Grain: One row per month
    
    NOTE: legal_entity field is not available in synthetic data, so it's excluded.
    """
    
    # Read trial balance
    trial_balance = spark.read.table(f"{CATALOG_NAME}.{GOLD_SCHEMA}.trial_balance_monthly")
    
    # Filter to P&L accounts only (using correct value "Profit & Loss")
    pl_accounts = trial_balance.filter(col("financial_statement") == "Profit & Loss")
    
    # Aggregate by period
    pl_summary = pl_accounts.groupBy(
        "fiscal_year",
        "fiscal_month",
        "period_key"
    ).agg(
        # Revenue (credit accounts with negative net balance)
        sum(when(col("account_type") == "Revenue", F.abs(col("net_balance"))).otherwise(lit(0))).alias("total_revenue"),
        
        # Cost of Sales (debit accounts under COGS category)
        sum(when(col("account_category").isin("Cost of Sales", "COGS"), col("net_balance")).otherwise(lit(0))).alias("cost_of_sales"),
        
        # Operating Expenses (debit accounts excluding COGS)
        sum(when((col("account_type") == "Expense") & ~col("account_category").isin("Cost of Sales", "COGS"), col("net_balance")).otherwise(lit(0))).alias("total_expenses"),
        
        # Total expense (all expense accounts)
        sum(when(col("account_type") == "Expense", col("net_balance")).otherwise(lit(0))).alias("total_all_expenses")
    )
    
    # Calculate derived metrics
    pl_with_calcs = pl_summary.withColumn(
        "gross_profit", col("total_revenue") - col("cost_of_sales")
    ).withColumn(
        "operating_income", col("total_revenue") - col("cost_of_sales") - col("total_expenses")
    ).withColumn(
        "net_income", col("total_revenue") - col("total_all_expenses")
    ).withColumn(
        "gross_margin_pct",
        F.round((col("gross_profit") / F.nullif(col("total_revenue"), F.lit(0))) * 100, 2)
    ).withColumn(
        "operating_margin_pct",
        F.round((col("operating_income") / F.nullif(col("total_revenue"), F.lit(0))) * 100, 2)
    ).withColumn(
        "net_margin_pct",
        F.round((col("net_income") / F.nullif(col("total_revenue"), F.lit(0))) * 100, 2)
    )
    
    # Calculate period-over-period growth
    window_lag = Window.orderBy("fiscal_year", "fiscal_month")
    
    result = pl_with_calcs.withColumn(
        "prior_month_revenue", lag(col("total_revenue"), 1).over(window_lag)
    ).withColumn(
        "revenue_growth_mom",
        F.round(((col("total_revenue") - col("prior_month_revenue")) / F.nullif(col("prior_month_revenue"), F.lit(0))) * 100, 2)
    ).withColumn(
        "prior_month_net_income", lag(col("net_income"), 1).over(window_lag)
    ).withColumn(
        "net_income_growth_mom",
        F.round(((col("net_income") - col("prior_month_net_income")) / F.nullif(col("prior_month_net_income"), F.lit(0))) * 100, 2)
    ).select(
        # Period dimensions
        "fiscal_year",
        "fiscal_month",
        "period_key",
        
        # Revenue metrics
        "total_revenue",
        "cost_of_sales",
        "gross_profit",
        "gross_margin_pct",
        
        # Expense metrics
        "total_expenses",
        "total_all_expenses",
        
        # Profitability metrics
        "operating_income",
        "operating_margin_pct",
        "net_income",
        "net_margin_pct",
        
        # Period-over-period
        "prior_month_revenue",
        "revenue_growth_mom",
        "prior_month_net_income",
        "net_income_growth_mom"
    )
    
    return result
