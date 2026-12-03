"""
Silver Layer: Currency Dimension

Currency master data dimension with conversion helper information.
Consolidates all currencies used across the organization.

Target: solarafrica_finance.silver.dim_currency
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit, trim, upper, max as spark_max
from pyspark.sql.window import Window

# Configuration
CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"

# Define reporting currency (change as needed)
REPORTING_CURRENCY = "USD"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_currency",
    comment="Currency dimension with conversion information and exchange rates to USD",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data Quality Expectations
@dp.expect_or_fail("valid_currency_code", "currency_code IS NOT NULL AND LENGTH(currency_code) = 3")
@dp.expect_or_fail("valid_currency_name", "currency_name IS NOT NULL")
@dp.expect("positive_exchange_rate", "exchange_rate_to_usd > 0")
@dp.expect("valid_decimal_places", "decimal_places IN (0, 2, 3, 4)")
@dp.expect("valid_currency_type", "currency_type IN ('Major', 'Regional')")
def dim_currency():
    """
    Builds currency dimension from exchange rate data and transaction currencies.
    
    Features:
    - Unique list of all currencies in use
    - Currency names and symbols
    - Reporting currency flag
    - Latest exchange rate to USD
    - Exchange rate date
    
    Data Quality Rules:
    - Currency code must exist and be 3 characters (FAIL)
    - Currency name must exist (FAIL)
    - Exchange rate should be positive (WARN)
    - Decimal places should be valid (WARN)
    - Currency type should be Major or Regional (WARN)
    
    NOTE: Synthetic data uses FROMCURRENCYCODE and TOCURRENCYCODE (not FROMCURRENCY/TOCURRENCY)
    """
    
    # Get all unique currencies from exchange rates
    exchange_rate = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.exchange_rate")
    
    from_currencies = exchange_rate.select(
        trim(upper(col("FROMCURRENCYCODE"))).alias("currency_code")
    ).distinct()
    
    to_currencies = exchange_rate.select(
        trim(upper(col("TOCURRENCYCODE"))).alias("currency_code")
    ).distinct()
    
    # Union and deduplicate
    all_currencies = from_currencies.union(to_currencies).distinct()
    
    # Get latest exchange rates to USD for each currency
    # Filter for rates where TOCURRENCYCODE is USD
    rates_to_usd = exchange_rate.filter(
        upper(trim(col("TOCURRENCYCODE"))) == "USD"
    ).select(
        upper(trim(col("FROMCURRENCYCODE"))).alias("currency_code"),
        col("EXCHANGERATE").alias("exchange_rate_to_usd"),
        col("VALIDFROM").cast("date").alias("exchange_rate_date")
    )
    
    # Get the most recent rate for each currency using window function
    window_spec = Window.partitionBy("currency_code").orderBy(col("exchange_rate_date").desc())
    latest_rates = rates_to_usd.withColumn("row_num", F.row_number().over(window_spec)) \
        .filter(col("row_num") == 1) \
        .drop("row_num")
    
    # Join currencies with their latest rates
    currencies_with_rates = all_currencies.alias("curr").join(
        latest_rates.alias("rate"),
        col("curr.currency_code") == col("rate.currency_code"),
        "left"
    )
    
    # Enrich with currency attributes
    result = currencies_with_rates.select(
        col("curr.currency_code"),
        
        # Currency name mapping (extend as needed)
        F.when(col("curr.currency_code") == "USD", "US Dollar")
        .when(col("curr.currency_code") == "EUR", "Euro")
        .when(col("curr.currency_code") == "GBP", "British Pound")
        .when(col("curr.currency_code") == "ZAR", "South African Rand")
        .when(col("curr.currency_code") == "BWP", "Botswana Pula")
        .when(col("curr.currency_code") == "MZN", "Mozambique Metical")
        .when(col("curr.currency_code") == "ZMW", "Zambian Kwacha")
        .when(col("curr.currency_code") == "KES", "Kenyan Shilling")
        .when(col("curr.currency_code") == "NGN", "Nigerian Naira")
        .when(col("curr.currency_code") == "GHS", "Ghanaian Cedi")
        .when(col("curr.currency_code") == "TZS", "Tanzanian Shilling")
        .when(col("curr.currency_code") == "UGX", "Ugandan Shilling")
        .otherwise(col("curr.currency_code")).alias("currency_name"),
        
        # Currency symbol mapping
        F.when(col("curr.currency_code") == "USD", "$")
        .when(col("curr.currency_code") == "EUR", "€")
        .when(col("curr.currency_code") == "GBP", "£")
        .when(col("curr.currency_code") == "ZAR", "R")
        .when(col("curr.currency_code") == "BWP", "P")
        .when(col("curr.currency_code") == "MZN", "MT")
        .when(col("curr.currency_code") == "ZMW", "ZK")
        .when(col("curr.currency_code") == "KES", "KSh")
        .when(col("curr.currency_code") == "NGN", "₦")
        .when(col("curr.currency_code") == "GHS", "₵")
        .when(col("curr.currency_code") == "TZS", "TSh")
        .when(col("curr.currency_code") == "UGX", "USh")
        .otherwise(col("curr.currency_code")).alias("currency_symbol"),
        
        # Reporting currency flag
        (col("curr.currency_code") == lit(REPORTING_CURRENCY)).alias("is_reporting_currency"),
        
        # Currency type (Major/Regional)
        F.when(col("curr.currency_code").isin(["USD", "EUR", "GBP"]), "Major")
        .otherwise("Regional").alias("currency_type"),
        
        # Decimal places (standard precision)
        F.when(col("curr.currency_code").isin(["KES", "NGN", "TZS", "UGX"]), 0)
        .otherwise(2).alias("decimal_places"),
        
        # Exchange rate to USD (default to 1.0 for USD itself or when rate not found)
        F.when(col("curr.currency_code") == "USD", F.lit(1.0))
        .otherwise(F.coalesce(col("rate.exchange_rate_to_usd"), F.lit(1.0)))
        .alias("exchange_rate_to_usd"),
        
        # Exchange rate date
        col("rate.exchange_rate_date")
    )
    
    return result
