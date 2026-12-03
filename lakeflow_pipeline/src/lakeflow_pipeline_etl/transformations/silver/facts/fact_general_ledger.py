"""
Silver Layer: General Ledger Fact Table

Fact table for general ledger journal entries combining headers and line details.
Cleaned and standardized data for financial reporting and GL analysis.

Source: solarafrica_finance.bronze_raw.general_journal_entry + general_journal_account_entry
Target: solarafrica_finance.silver.fact_general_ledger
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, upper, year, month, quarter, coalesce, to_date

# Configuration
CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_general_ledger",
    comment="General ledger fact table combining journal entry headers and line details",
    partition_cols=["posting_year", "posting_month"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data quality expectations
@dp.expect_or_drop("valid_line_key", "journal_line_id IS NOT NULL")
@dp.expect_or_drop("valid_account", "main_account_id IS NOT NULL")
@dp.expect("positive_amounts", "accounting_currency_amount IS NOT NULL")
@dp.expect("valid_posting_date", "accounting_date IS NOT NULL AND posting_year IS NOT NULL AND posting_month IS NOT NULL")
def fact_general_ledger():
    """
    Builds general ledger fact with cleaned data:
    - Line grain: one row per journal line
    - Measures: accounting amounts in currency
    - Time dimensions: posting date, accounting date (derived from MODIFIEDDATETIME)
    - Foreign keys: account_id, journal_number
    - Joins: header + line details (with fallback to line dates when header is missing)
    
    NOTE: Uses MODIFIEDDATETIME from journal line as the accounting_date when 
          header ACCOUNTINGDATE is unavailable (header table may be empty in synthetic data).
          Join is on JOURNALNUM since that's the common key between header and lines.
    """
    
    # Read from bronze layer
    entry_header = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.general_journal_entry")
    entry_lines = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.general_journal_account_entry")
    
    # Join header and lines on JOURNALNUM (left join since header might be empty)
    df = entry_lines.alias("lines").join(
        entry_header.alias("header"),
        col("lines.JOURNALNUM") == col("header.JOURNALNUM"),
        "left"
    )
    
    # Transform and clean data
    result = df.select(
        # Keys
        col("lines.RECID").alias("journal_line_id"),
        trim(col("lines.JOURNALNUM")).alias("journal_number"),
        col("lines.LINENUMBER").alias("line_number"),
        trim(col("lines.MAINACCOUNTID")).alias("main_account_id"),
        
        # Dates - use MODIFIEDDATETIME from lines as fallback when header is missing
        # Convert timestamp to date for accounting_date
        coalesce(
            col("header.ACCOUNTINGDATE"),
            to_date(col("lines.MODIFIEDDATETIME"))
        ).alias("accounting_date"),
        
        # Measures
        col("lines.ACCOUNTINGCURRENCYAMOUNT").alias("accounting_currency_amount"),
        col("lines.ISCREDIT").alias("is_credit"),
        upper(trim(col("lines.TRANSACTIONCURRENCYCODE"))).alias("currency_code"),
        trim(col("lines.TEXT")).alias("line_description"),
        
        # Financial Dimensions
        trim(col("lines.COSTCENTER")).alias("cost_center"),
        trim(col("lines.DEPARTMENT")).alias("department"),
        trim(col("lines.BUSINESSUNIT")).alias("business_unit"),
        
        # Header fields
        trim(col("header.POSTINGLAYER")).alias("posting_layer"),
        trim(col("header.SUBLEDGERJOURNALDESCRIPTION")).alias("journal_description"),
        
        # Audit fields
        col("lines.MODIFIEDDATETIME").alias("modified_datetime"),
        col("lines._ingestion_timestamp"),
        col("lines._ingestion_date"),
        col("lines._source_system")
    ).withColumn(
        # Extract year/month/quarter from the derived accounting_date
        "posting_year", year("accounting_date")
    ).withColumn(
        "posting_month", month("accounting_date")
    ).withColumn(
        "posting_quarter", quarter("accounting_date")
    )
    
    return result
