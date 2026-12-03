"""
Silver Layer: Main Account Dimension

Chart of accounts dimension with account classification and financial statement mapping.
Consolidates all GL main accounts across legal entities.

Source: solarafrica_finance.bronze_raw.main_account
Target: solarafrica_finance.silver.dim_main_account
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, upper

CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_main_account",
    comment="Chart of accounts dimension with account types and financial statement categories",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data Quality Expectations
@dp.expect_or_fail("valid_account_id", "account_id IS NOT NULL AND LENGTH(account_id) > 0")
@dp.expect_or_fail("valid_account_name", "account_name IS NOT NULL")
@dp.expect("valid_account_type", "account_type IN ('Assets', 'Liabilities', 'Equity', 'Revenue', 'Expense', 'CostOfSales') OR account_type IS NULL")
@dp.expect("valid_statement_type", "statement_type IN ('Balance Sheet', 'Profit & Loss', 'Other')")
@dp.expect("valid_normal_balance", "normal_balance IN ('Debit', 'Credit', 'N/A')")
def dim_main_account():
    """
    Builds main account dimension from bronze chart of accounts.
    
    Features:
    - Account identification and naming
    - Account type classification (Assets, Liabilities, Revenue, Expense, Equity)
    - Financial statement category (Balance Sheet, P&L)
    - Account category reference for detailed classification
    
    Business Rules:
    - One row per main account ID
    - Account type determines financial statement presentation
    - Used for GL rollups, trial balance, and financial reporting
    
    Data Quality Rules:
    - Account ID must exist (FAIL)
    - Account name must exist (FAIL)
    - Account type should be valid value (WARN)
    - Statement type should be valid (WARN)
    - Normal balance should be valid (WARN)
    
    NOTE: Synthetic data uses MAINACCOUNTTYPE (not ACCOUNTTYPE) and ACCOUNTCATEGORYREF (not ACCOUNTCATEGORY).
          Account type values are plural: 'Assets', 'Liabilities', 'Revenue', 'Expense', 'Equity', 'CostOfSales'.
          ISPOSTEDTOPROFITANDLOSS, DATAAREAID, CREATEDDATETIME are not available in synthetic data.
    """
    
    # Read main account master data from bronze
    account_bronze = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.main_account")
    
    # Transform and select final columns
    result = account_bronze.select(
        # Primary key
        trim(col("MAINACCOUNTID")).alias("account_id"),
        
        # Account identification
        trim(col("NAME")).alias("account_name"),
        trim(col("MAINACCOUNTTYPE")).alias("account_type"),
        trim(col("ACCOUNTCATEGORYREF")).alias("account_category"),
        
        # Financial statement classification
        # Determine is_profit_and_loss based on account type
        col("MAINACCOUNTTYPE").isin(["Revenue", "Expense", "CostOfSales"]).alias("is_profit_and_loss"),
        F.when(col("MAINACCOUNTTYPE").isin(["Revenue", "Expense", "CostOfSales"]), "Profit & Loss")
         .otherwise("Balance Sheet").alias("financial_statement"),
        
        # Account type grouping for reporting
        F.when(col("MAINACCOUNTTYPE").isin(["Assets", "Liabilities", "Equity"]), "Balance Sheet")
         .when(col("MAINACCOUNTTYPE").isin(["Revenue", "Expense", "CostOfSales"]), "Profit & Loss")
         .otherwise("Other").alias("statement_type"),
        
        # Normal balance indicator (Debit or Credit)
        F.when(col("MAINACCOUNTTYPE").isin(["Assets", "Expense", "CostOfSales"]), "Debit")
         .when(col("MAINACCOUNTTYPE").isin(["Liabilities", "Equity", "Revenue"]), "Credit")
         .otherwise("N/A").alias("normal_balance"),
        
        # Audit fields
        col("MODIFIEDDATETIME").alias("modified_datetime"),
        col("_ingestion_timestamp")
    )
    
    return result
