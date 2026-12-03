"""
Silver Layer: Ledger Journal Fact Table

Fact table for ledger journal transaction lines.
Cleaned and standardized data for financial reporting.

Source: solarafrica_finance.bronze_raw.ledger_journal_trans
Target: solarafrica_finance.silver.fact_ledger_journal
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, upper, year, month, quarter

# Configuration
CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_ledger_journal",
    comment="Ledger journal transactions fact table with cleaned and standardized data",
    partition_cols=["transaction_year", "transaction_month"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data quality expectations
@dp.expect_or_drop("valid_transaction_key", "transaction_id IS NOT NULL")
@dp.expect_or_drop("valid_voucher", "voucher IS NOT NULL")
@dp.expect_or_drop("valid_account", "account_num IS NOT NULL")
@dp.expect("valid_amounts", "amount_currency_debit >= 0")
@dp.expect("has_amount", "amount_currency_debit > 0")
def fact_ledger_journal():
    """
    Builds ledger journal fact with cleaned data:
    - Transaction grain: one row per journal line
    - Measures: debit amounts
    - Time dimensions: transaction date
    - Foreign keys: account, voucher
    """
    
    # Read from bronze layer
    df = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.ledger_journal_trans")
    
    # Transform and clean data
    result = df.select(
        # Keys
        col("RECID").alias("transaction_id"),
        trim(col("VOUCHER")).alias("voucher"),
        trim(col("ACCOUNTNUM")).alias("account_num"),
        trim(col("JOURNALNUM")).alias("journal_number"),
        trim(col("ACCOUNTTYPE")).alias("account_type"),
        
        # Dates
        col("TRANSDATE").alias("transaction_date"),
        year("TRANSDATE").alias("transaction_year"),
        month("TRANSDATE").alias("transaction_month"),
        quarter("TRANSDATE").alias("transaction_quarter"),
        
        # Measures
        col("AMOUNTCURDEBIT").alias("amount_currency_debit"),
        col("AMOUNTCURCREDIT").alias("amount_currency_credit"),
        upper(trim(col("CURRENCYCODE"))).alias("currency_code"),
        trim(col("TXT")).alias("transaction_description"),
        
        # Offset account
        trim(col("OFFSETACCOUNT")).alias("offset_account"),
        trim(col("OFFSETACCOUNTTYPE")).alias("offset_account_type"),
        
        # Audit fields
        col("MODIFIEDDATETIME").alias("modified_datetime"),
        col("_ingestion_timestamp"),
        col("_ingestion_date"),
        col("_source_system")
    )
    
    return result
