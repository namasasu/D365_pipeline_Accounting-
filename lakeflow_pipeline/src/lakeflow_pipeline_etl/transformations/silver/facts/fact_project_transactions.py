"""
Silver Layer: Project Transactions Fact Table

Fact table for project-based transactions including costs, revenue, and hours.
Cleaned and standardized data ready for reporting with currency conversion.

Source: solarafrica_finance.bronze_raw.proj_trans_posting
Target: solarafrica_finance.silver.fact_project_transactions
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, upper, year, month, quarter, coalesce

# Configuration
CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"
REPORTING_CURRENCY = "USD"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_project_transactions",
    comment="Project transactions fact table with business logic and currency conversion",
    partition_cols=["transaction_year", "transaction_month"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data quality expectations
@dp.expect_or_drop("valid_transaction_key", "transaction_id IS NOT NULL")
@dp.expect_or_drop("valid_project_key", "project_id IS NOT NULL")
@dp.expect("valid_cost_amount", "cost_amount >= 0")
@dp.expect("valid_quantity", "quantity >= 0")
@dp.expect("cost_sales_consistency", "cost_amount IS NOT NULL OR sales_amount IS NOT NULL")
def fact_project_transactions():
    """
    Builds project transactions fact with cleaned data and currency conversion:
    - Transaction grain: one row per project transaction
    - Measures: costs, revenue, quantities (original and converted to USD)
    - Time dimensions: transaction date, modified date
    - Foreign keys: project_id
    - Currency conversion: All amounts converted to reporting currency
    """
    
    # Read from bronze layer
    df = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.proj_trans_posting")
    
    # Read exchange rates for currency conversion
    exchange_rates = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.exchange_rate")
    
    # Prepare exchange rate lookup (get latest rate for each currency pair)
    latest_rates = exchange_rates.groupBy("FROMCURRENCYCODE", "TOCURRENCYCODE").agg(
        F.max("VALIDFROM").alias("max_valid_from")
    )
    
    rates_with_latest = exchange_rates.alias("er").join(
        latest_rates.alias("lr"),
        (col("er.FROMCURRENCYCODE") == col("lr.FROMCURRENCYCODE")) &
        (col("er.TOCURRENCYCODE") == col("lr.TOCURRENCYCODE")) &
        (col("er.VALIDFROM") == col("lr.max_valid_from")),
        "inner"
    ).select(
        trim(upper(col("er.FROMCURRENCYCODE"))).alias("from_currency"),
        trim(upper(col("er.TOCURRENCYCODE"))).alias("to_currency"),
        col("er.EXCHANGERATE").alias("exchange_rate"),
        col("er.VALIDFROM").alias("valid_from")
    )
    
    # Transform and clean data
    base_transform = df.select(
        # Keys
        col("RECID").alias("transaction_id"),
        trim(col("PROJID")).alias("project_id"),
        trim(col("CATEGORYID")).alias("category_id"),
        trim(col("WORKER")).alias("worker_id"),
        trim(col("TRANSTYPE")).alias("transaction_type"),
        
        # Dates
        col("TRANSDATE").alias("transaction_date"),
        year("TRANSDATE").alias("transaction_year"),
        month("TRANSDATE").alias("transaction_month"),
        quarter("TRANSDATE").alias("transaction_quarter"),
        
        # Currency
        trim(upper(col("CURRENCYID"))).alias("transaction_currency"),
        
        # Measures (original currency)
        col("COSTPRICE").alias("cost_amount"),
        col("SALESPRICE").alias("sales_amount"),
        col("QTY").alias("quantity"),
        
        # Audit fields
        col("MODIFIEDDATETIME").alias("modified_datetime"),
        col("_ingestion_timestamp"),
        col("_ingestion_date"),
        col("_source_system")
    )
    
    # Join with exchange rates for conversion to reporting currency
    result = base_transform.join(
        rates_with_latest,
        (base_transform.transaction_currency == rates_with_latest.from_currency) &
        (F.lit(REPORTING_CURRENCY) == rates_with_latest.to_currency),
        "left"
    ).select(
        base_transform["*"],
        
        # Exchange rate information
        coalesce(col("exchange_rate"), F.lit(1.0)).alias("exchange_rate_to_usd"),
        col("valid_from").alias("exchange_rate_date"),
        
        # Converted amounts (to reporting currency)
        (coalesce(col("cost_amount"), F.lit(0)) * coalesce(col("exchange_rate"), F.lit(1.0))).alias("cost_amount_usd"),
        (coalesce(col("sales_amount"), F.lit(0)) * coalesce(col("exchange_rate"), F.lit(1.0))).alias("sales_amount_usd"),
        
        # Business metrics (in USD)
        ((coalesce(col("sales_amount"), F.lit(0)) * coalesce(col("exchange_rate"), F.lit(1.0))) - 
         (coalesce(col("cost_amount"), F.lit(0)) * coalesce(col("exchange_rate"), F.lit(1.0)))).alias("gross_margin_usd"),
        
        # Margin percentage
        F.when(
            coalesce(col("sales_amount"), F.lit(0)) * coalesce(col("exchange_rate"), F.lit(1.0)) != 0,
            (((coalesce(col("sales_amount"), F.lit(0)) * coalesce(col("exchange_rate"), F.lit(1.0))) - 
              (coalesce(col("cost_amount"), F.lit(0)) * coalesce(col("exchange_rate"), F.lit(1.0)))) / 
             (coalesce(col("sales_amount"), F.lit(0)) * coalesce(col("exchange_rate"), F.lit(1.0)))) * 100
        ).otherwise(F.lit(None)).alias("margin_percentage"),
        
        # Transaction categorization
        F.when(col("cost_amount").isNotNull(), F.lit(True)).otherwise(F.lit(False)).alias("has_cost"),
        F.when(col("sales_amount").isNotNull(), F.lit(True)).otherwise(F.lit(False)).alias("has_revenue"),
        F.when(col("quantity").isNotNull() & (col("quantity") != 0), F.lit(True)).otherwise(F.lit(False)).alias("has_quantity")
    )
    
    return result
