"""
Silver Layer: Revenue Invoices - Standardized

Implements Business Objective: "revenue_invoices_standardized (currency converted)"

Key Features:
- Joins invoices to customer master data
- Currency conversion to reporting currency (USD)
- Payment status tracking and AR aging
- Invoice status categorization

Business Rules:
- Enrich invoices with customer details
- Convert all invoice amounts to USD
- Calculate AR aging buckets (0-30, 31-60, 61-90, 90+)
- Track payment status and outstanding balances

Source: solarafrica_finance.bronze_raw.cust_invoice_jour
Target: solarafrica_finance.silver.revenue_invoices_standardized
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, coalesce, datediff, current_date, year, month, quarter, when

CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.revenue_invoices_standardized",
    comment="Customer invoices standardized with customer master data and currency conversion",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    },
    partition_cols=["invoice_year", "invoice_month"]
)
# Data Quality Expectations
@dp.expect_or_fail("valid_invoice_id", "invoice_id IS NOT NULL AND LENGTH(invoice_id) > 0")
@dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_fail("valid_invoice_date", "invoice_date IS NOT NULL")
@dp.expect_or_drop("positive_invoice_amount", "invoice_amount > 0")
@dp.expect_or_drop("positive_invoice_amount_usd", "invoice_amount_usd > 0")
@dp.expect("valid_date_sequence", "due_date IS NULL OR due_date >= invoice_date")
@dp.expect("valid_exchange_rate", "exchange_rate_to_usd IS NULL OR exchange_rate_to_usd > 0")
@dp.expect("valid_aging_bucket", "aging_bucket IN ('0-30 days', '31-60 days', '61-90 days', '90+ days')")
@dp.expect("has_invoice_currency", "invoice_currency IS NOT NULL")
def revenue_invoices_standardized():
    """
    Standardize customer invoices with enrichment.
    
    Business Logic:
    1. Read customer invoices from bronze
    2. Join to customer master (dim_customer)
    3. Join to currency dimension for exchange rates
    4. Calculate invoice amounts in USD
    5. Calculate AR aging and payment status
    6. Categorize invoices by aging bucket
    7. Derive period attributes
    
    Data Quality Rules:
    - Invoice ID must exist (FAIL)
    - Customer ID must exist (FAIL)
    - Invoice date must exist (FAIL)
    - Invoice amounts must be positive (DROP)
    - Due date should be >= invoice date (WARN)
    - Exchange rate should be positive (WARN)
    - Aging bucket should be valid (WARN)
    - Invoice currency should exist (WARN)
    
    NOTE: Synthetic data uses CURRENCYCODE (not CURRENCY).
          email, phone, INVOICESTATUS, DATAAREAID, CREATEDDATETIME are not available.
    """
    
    # Read source data
    invoices = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.cust_invoice_jour")
    
    # Read dimensions
    dim_customer = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_customer")
    dim_currency = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_currency")
    
    # Join to customer master using CUSTACCOUNT (not INVOICEACCOUNT)
    inv_with_customer = invoices.alias("inv").join(
        dim_customer.alias("cust"),
        col("inv.CUSTACCOUNT") == col("cust.customer_id"),
        "left"
    )
    
    # Join to currency dimension
    inv_with_fx = inv_with_customer.join(
        dim_currency.alias("curr"),
        col("inv.CURRENCYCODE") == col("curr.currency_code"),
        "left"
    )
    
    # Transform and select final columns
    result = inv_with_fx.select(
        # Primary keys
        trim(col("inv.INVOICEID")).alias("invoice_id"),
        trim(col("inv.SALESID")).alias("sales_order_id"),
        
        # Customer information
        col("inv.CUSTACCOUNT").alias("customer_id"),
        col("cust.customer_name"),
        col("cust.customer_group"),
        col("cust.country").alias("customer_country"),
        col("cust.city").alias("customer_city"),
        
        # Dates
        col("inv.INVOICEDATE").cast("date").alias("invoice_date"),
        col("inv.DUEDATE").cast("date").alias("due_date"),
        year(col("inv.INVOICEDATE")).alias("invoice_year"),
        month(col("inv.INVOICEDATE")).alias("invoice_month"),
        quarter(col("inv.INVOICEDATE")).alias("invoice_quarter"),
        
        # Payment terms
        trim(col("inv.PAYMTERMID")).alias("payment_terms_code"),
        trim(col("inv.SALESTYPE")).alias("sales_type"),
        datediff(col("inv.DUEDATE"), col("inv.INVOICEDATE")).alias("payment_term_days"),
        
        # Amounts in invoice currency
        col("inv.CURRENCYCODE").alias("invoice_currency"),
        col("inv.INVOICEAMOUNT").alias("invoice_amount"),
        
        # Exchange rate and USD conversion
        coalesce(col("curr.exchange_rate_to_usd"), F.lit(1.0)).alias("exchange_rate_to_usd"),
        col("curr.exchange_rate_date"),
        (col("inv.INVOICEAMOUNT") * coalesce(col("curr.exchange_rate_to_usd"), F.lit(1.0)))
            .alias("invoice_amount_usd"),
        
        # AR Aging calculations
        datediff(current_date(), col("inv.INVOICEDATE")).alias("invoice_age_days"),
        datediff(current_date(), col("inv.DUEDATE")).alias("days_overdue"),
        (current_date() > col("inv.DUEDATE")).alias("is_overdue"),
        
        # AR Aging bucket categorization
        when(datediff(current_date(), col("inv.INVOICEDATE")) <= 30, "0-30 days")
        .when(datediff(current_date(), col("inv.INVOICEDATE")) <= 60, "31-60 days")
        .when(datediff(current_date(), col("inv.INVOICEDATE")) <= 90, "61-90 days")
        .otherwise("90+ days").alias("aging_bucket"),
        
        # Payment status
        when(current_date() > col("inv.DUEDATE"), "Overdue")
        .when(current_date() <= col("inv.DUEDATE"), "Outstanding")
        .otherwise("Unknown").alias("payment_status"),
        
        # Audit fields
        col("inv.MODIFIEDDATETIME").alias("modified_datetime"),
        col("inv._ingestion_timestamp"),
        col("inv._ingestion_date"),
        col("inv._source_system")
    )
    
    return result
