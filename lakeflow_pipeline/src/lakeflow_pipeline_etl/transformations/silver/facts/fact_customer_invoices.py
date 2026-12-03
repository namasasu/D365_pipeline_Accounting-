"""
Silver Layer: Customer Invoices Fact Table

Fact table for customer invoices with revenue metrics and payment tracking.
Cleaned and standardized data ready for financial reporting and accounts receivable analysis.

Source: solarafrica_finance.bronze_raw.cust_invoice_jour
Target: solarafrica_finance.silver.fact_customer_invoices
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, upper, year, month, quarter, coalesce, datediff, current_date

# Configuration
CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"
REPORTING_CURRENCY = "USD"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_customer_invoices",
    comment="Customer invoices fact table with revenue metrics and payment tracking",
    partition_cols=["invoice_year", "invoice_month"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data quality expectations
@dp.expect_or_drop("valid_invoice_key", "invoice_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_key", "customer_id IS NOT NULL")
@dp.expect("positive_invoice_amount", "invoice_amount > 0")
@dp.expect("valid_currency", "currency IS NOT NULL")
@dp.expect("logical_due_date", "due_date IS NULL OR due_date >= invoice_date")
def fact_customer_invoices():
    """
    Builds customer invoices fact with cleaned data and business metrics:
    - Invoice grain: one row per invoice header
    - Measures: invoice amounts (original and USD converted)
    - Time dimensions: invoice date, due date
    - Foreign keys: customer_id
    - Business metrics: aging, payment terms, overdue indicators
    
    NOTE: Synthetic data uses CURRENCYCODE (not CURRENCY), FROMCURRENCYCODE and TOCURRENCYCODE
          (not FROMCURRENCY/TOCURRENCY). DATAAREAID and CREATEDDATETIME are not available.
    """
    
    # Read from bronze layer
    df = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.cust_invoice_jour")
    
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
        trim(col("INVOICEID")).alias("invoice_id"),
        trim(col("CUSTACCOUNT")).alias("customer_id"),
        trim(col("SALESID")).alias("sales_order_id"),
        trim(col("PAYMTERMID")).alias("payment_terms"),
        trim(col("SALESTYPE")).alias("sales_type"),
        
        # Dates
        col("INVOICEDATE").alias("invoice_date"),
        year("INVOICEDATE").alias("invoice_year"),
        month("INVOICEDATE").alias("invoice_month"),
        quarter("INVOICEDATE").alias("invoice_quarter"),
        col("DUEDATE").alias("due_date"),
        
        # Measures
        col("INVOICEAMOUNT").alias("invoice_amount"),
        upper(trim(col("CURRENCYCODE"))).alias("currency"),
        
        # Payment term calculations
        datediff(col("DUEDATE"), col("INVOICEDATE")).alias("payment_term_days"),
        
        # Invoice aging
        datediff(current_date(), col("INVOICEDATE")).alias("invoice_age_days"),
        
        # Days overdue
        F.when(
            col("DUEDATE").isNotNull(),
            F.greatest(datediff(current_date(), col("DUEDATE")), F.lit(0))
        ).otherwise(F.lit(None)).alias("days_overdue"),
        
        # Overdue flag
        (col("DUEDATE").isNotNull() & (current_date() > col("DUEDATE"))).alias("is_overdue"),
        
        # Audit fields
        col("MODIFIEDDATETIME").alias("modified_datetime"),
        col("_ingestion_timestamp"),
        col("_ingestion_date"),
        col("_source_system")
    )
    
    # Join with exchange rates for conversion to reporting currency
    result = base_transform.join(
        rates_with_latest,
        (base_transform.currency == rates_with_latest.from_currency) &
        (F.lit(REPORTING_CURRENCY) == rates_with_latest.to_currency),
        "left"
    ).select(
        base_transform["*"],
        
        # Exchange rate information
        coalesce(col("exchange_rate"), F.lit(1.0)).alias("exchange_rate_to_usd"),
        col("valid_from").alias("exchange_rate_date"),
        
        # Converted amounts (to reporting currency)
        (coalesce(col("invoice_amount"), F.lit(0)) * coalesce(col("exchange_rate"), F.lit(1.0))).alias("invoice_amount_usd"),
        
        # Aging bucket classification
        F.when(col("invoice_age_days") <= 30, "0-30 days")
        .when((col("invoice_age_days") > 30) & (col("invoice_age_days") <= 60), "31-60 days")
        .when((col("invoice_age_days") > 60) & (col("invoice_age_days") <= 90), "61-90 days")
        .when(col("invoice_age_days") > 90, "90+ days")
        .otherwise("Unknown").alias("aging_bucket"),
        
        # Invoice status
        F.when(col("is_overdue"), "Overdue")
        .when(col("due_date").isNotNull() & ~col("is_overdue"), "Outstanding")
        .otherwise("Unknown").alias("invoice_status")
    )
    
    return result
