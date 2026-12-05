"""
Gold Layer: Trial Balance Monthly

Monthly trial balance with debit/credit totals by main account.
Provides foundation for financial statement generation and GL reconciliation.

Source: solarafrica_finance.silver.fact_general_ledger
Target: solarafrica_finance.gold.trial_balance_monthly
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, when, year, month, last_day
from pyspark.sql.window import Window

CATALOG_NAME = "solarafrica_finance"
GOLD_SCHEMA = "gold"
SILVER_SCHEMA = "silver"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{GOLD_SCHEMA}.trial_balance_monthly",
    comment="Monthly trial balance with debit/credit totals by main account for financial reporting",
    partition_cols=["fiscal_year", "fiscal_month"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("period_key_present", "period_key IS NOT NULL AND fiscal_year IS NOT NULL AND fiscal_month IS NOT NULL")
@dp.expect("account_id_present", "account_id IS NOT NULL")
@dp.expect("amounts_present", "total_debits IS NOT NULL AND total_credits IS NOT NULL")
@dp.expect("net_balance_consistency", "net_balance = total_debits - total_credits")
@dp.expect("valid_balance_side", "balance_side IN ('Debit', 'Credit', 'Zero')")

def trial_balance_monthly():
    """
    Builds monthly trial balance aggregating GL entries by account and period.
    
    Business Logic:
    - Aggregates debit and credit amounts by main account and month
    - For Balance Sheet accounts: Calculates CUMULATIVE balances from inception
    - For P&L accounts: Calculates PERIOD balances (monthly)
    - Includes account classification from dimension table
    - Supports financial statement rollups and GL reconciliation
    
    Metrics:
    - total_debits: Sum of debit entries (cumulative for BS, period for P&L)
    - total_credits: Sum of credit entries (cumulative for BS, period for P&L)
    - net_balance: Debits minus credits
    - transaction_count: Number of GL entries
    
    Grain: One row per main account per month
    
    NOTE: legal_entity field is not available in synthetic data, so it's excluded from groupBy.
    """
    
    # Read GL fact and main account dimension
    gl_fact = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_general_ledger")
    dim_account = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_main_account").alias("acct")
    
    # First, join GL with account dimension to get account type
    gl_with_type = gl_fact.join(
        dim_account.select(
            col("acct.account_id").alias("dim_account_id"),
            col("acct.account_type").alias("dim_account_type"),
            col("acct.financial_statement").alias("dim_financial_statement")
        ),
        gl_fact["main_account_id"] == col("dim_account_id"),
        "left"
    )
    
    # Aggregate by account and month
    monthly_agg = gl_with_type.groupBy(
        col("main_account_id"),
        col("posting_year").alias("fiscal_year"),
        col("posting_month").alias("fiscal_month"),
        col("dim_financial_statement")
    ).agg(
        # Debit amounts (positive accounting amounts)
        sum(when(col("accounting_currency_amount") > 0, col("accounting_currency_amount")).otherwise(0)).alias("period_debits"),
        
        # Credit amounts (negative accounting amounts - take absolute value)
        sum(when(col("accounting_currency_amount") < 0, F.abs(col("accounting_currency_amount"))).otherwise(0)).alias("period_credits"),
        
        # Net balance (debits - credits)
        sum(col("accounting_currency_amount")).alias("period_net_balance"),
        
        # Transaction count
        F.count("*").alias("transaction_count"),
        
        # Audit
        F.max("modified_datetime").alias("last_transaction_date")
    )
    
    # Define window for cumulative calculation (ordered by year, month)
    window_spec = Window.partitionBy("main_account_id").orderBy("fiscal_year", "fiscal_month")
    
    # Calculate cumulative balances for Balance Sheet accounts, period balances for P&L
    with_cumulative = monthly_agg.withColumn(
        "total_debits",
        when(col("dim_financial_statement") == "Balance Sheet",
             sum("period_debits").over(window_spec)).otherwise(col("period_debits"))
    ).withColumn(
        "total_credits",
        when(col("dim_financial_statement") == "Balance Sheet",
             sum("period_credits").over(window_spec)).otherwise(col("period_credits"))
    ).withColumn(
        "net_balance",
        when(col("dim_financial_statement") == "Balance Sheet",
             sum("period_net_balance").over(window_spec)).otherwise(col("period_net_balance"))
    )
    
    # Re-read dimension for final join (avoid ambiguity)
    dim_account_final = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_main_account")
    
    # Join with account dimension for full attributes
    result = with_cumulative.join(
        dim_account_final.select(
            "account_id",
            "account_name",
            "account_type",
            "account_category",
            "financial_statement",
            "statement_type",
            "normal_balance"
        ),
        with_cumulative["main_account_id"] == dim_account_final["account_id"],
        "left"
    ).select(
        # Period keys
        col("fiscal_year"),
        col("fiscal_month"),
        F.concat(col("fiscal_year").cast("string"), F.lpad(col("fiscal_month").cast("string"), 2, "0")).alias("period_key"),
        
        # Account keys and attributes
        col("main_account_id").alias("account_id"),
        col("account_name"),
        col("account_type"),
        col("account_category"),
        col("financial_statement"),
        col("statement_type"),
        col("normal_balance"),
        
        # Measures
        col("total_debits"),
        col("total_credits"),
        col("net_balance"),
        col("transaction_count"),
        col("last_transaction_date"),
        
        # Calculated flags
        (col("total_debits") != col("total_credits")).alias("has_balance"),
        when(col("net_balance") > 0, "Debit").when(col("net_balance") < 0, "Credit").otherwise("Zero").alias("balance_side")
    )
    
    return result
