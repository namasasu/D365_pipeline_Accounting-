"""
Bronze Layer: Customer Invoice Journal

Ingests customer invoice headers from D365 F&O via BYOD.
This table contains revenue invoices and sales transaction headers.

Source: CustInvoiceJour table in BYOD Azure SQL Database
Target: solarafrica_finance.bronze_raw.cust_invoice_jour
"""

from pyspark import pipelines as dp
from transformations.bronze._config import (
    CATALOG_NAME, BRONZE_SCHEMA, read_from_byod, add_audit_columns
)

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.cust_invoice_jour",
    comment="Raw customer invoice headers from D365 F&O (via BYOD)",
    partition_cols=["_ingestion_date"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Critical validations - drop invalid records
@dp.expect_or_drop("valid_invoice_id", "INVOICEID IS NOT NULL AND TRIM(INVOICEID) != ''")
@dp.expect_or_drop("valid_customer_account", "CUSTACCOUNT IS NOT NULL AND TRIM(CUSTACCOUNT) != ''")
@dp.expect_or_drop("valid_invoice_date", "INVOICEDATE IS NOT NULL")
@dp.expect_or_drop("valid_currency", "CURRENCYCODE IS NOT NULL AND LENGTH(CURRENCYCODE) = 3")
# Business rule validations - drop invalid records
@dp.expect_or_drop("valid_invoice_amount", "INVOICEAMOUNT IS NOT NULL")
@dp.expect_or_drop("valid_due_date_range", "DUEDATE IS NULL OR DUEDATE >= INVOICEDATE")
# Data quality monitoring - log but allow through
@dp.expect("positive_invoice_amount", "INVOICEAMOUNT > 0")
@dp.expect("reasonable_invoice_amount", "INVOICEAMOUNT < 100000000")
@dp.expect("valid_currency_codes", "CURRENCYCODE IN ('USD', 'EUR', 'GBP', 'ZAR', 'BWP', 'MZN', 'ZMW')")
@dp.expect("data_freshness", "MODIFIEDDATETIME >= '2020-01-01'")
@dp.expect("future_invoice_check", "INVOICEDATE <= CURRENT_DATE()")
@dp.expect("reasonable_due_date", "DUEDATE IS NULL OR DUEDATE <= DATE_ADD(INVOICEDATE, 365)")
def cust_invoice_jour():
    """
    Ingests customer invoices with incremental load based on MODIFIEDDATETIME.
    
    Key Fields:
    - INVOICEID: Invoice identifier
    - INVOICEDATE: Invoice date
    - CUSTACCOUNT: Customer account number (note: synthetic data uses CUSTACCOUNT, not INVOICEACCOUNT)
    - INVOICEAMOUNT: Total invoice amount
    - CURRENCYCODE: Currency of the invoice (note: synthetic data uses CURRENCYCODE, not CURRENCY)
    - DUEDATE: Payment due date
    - SALESID: Related sales order identifier
    - SALESTYPE: Type of sale
    - PAYMTERMID: Payment terms
    
    Data Quality Expectations:
    - Invoice ID must not be null or blank
    - Customer account is required
    - Invoice date is required
    - Currency must be 3-character ISO code
    - Invoice amount is required
    - Due date must be after invoice date (if provided)
    - Invoice amount should be positive
    - Invoice amount should be reasonable (< 100M)
    - Currency should be from common set
    - Data should be recent (post-2020)
    - Invoice date should not be in future
    - Due date should be within 1 year of invoice
    """
    # Read from BYOD with 30-day lookback for initial load
    df = read_from_byod(
        table_name="CustInvoiceJour",
        modified_date_column="MODIFIEDDATETIME",
        incremental=True,
        lookback_days=30
    )
    
    # Add audit metadata columns
    df = add_audit_columns(df)
    
    return df
