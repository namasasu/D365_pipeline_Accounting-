"""
Bronze Layer: Customer Master Data

Ingests customer master data from D365 F&O via BYOD.
Contains customer account information and attributes.

Source: CustTable table in BYOD Azure SQL Database
Target: solarafrica_finance.bronze_raw.cust_table
"""

from pyspark import pipelines as dp
from transformations.bronze._config import (
    CATALOG_NAME, BRONZE_SCHEMA, read_from_byod, add_audit_columns
)

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.cust_table",
    comment="Customer master data from D365 F&O (via BYOD)",
    # PII masks (data governance framework §3): NAME, CITY, CREDITMAX masked for
    # principals outside data_engineers; owner + pipeline run-as bypass.
    # NOTE: MVs do not support ALTER ... SET MASK (verified); masks must be declared
    # here in the schema DDL. Update this DDL when the real BYOD CustTable lands.
    schema="""
        ACCOUNTNUM STRING,
        BLOCKED BIGINT,
        CITY STRING MASK solarafrica_finance.default.mask_city,
        COUNTRY STRING,
        CREDITMAX BIGINT MASK solarafrica_finance.default.mask_credit,
        CURRENCY STRING,
        CUSTGROUP STRING,
        MODIFIEDDATETIME TIMESTAMP,
        NAME STRING MASK solarafrica_finance.default.mask_name,
        PAYMTERMID STRING,
        RECID BIGINT,
        _ingestion_timestamp TIMESTAMP,
        _ingestion_date DATE,
        _source_system STRING
    """,
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Critical validations - drop invalid records
@dp.expect_or_drop("valid_customer_id", "ACCOUNTNUM IS NOT NULL AND TRIM(ACCOUNTNUM) != ''")
@dp.expect_or_drop("valid_name", "NAME IS NOT NULL AND TRIM(NAME) != ''")
@dp.expect_or_drop("valid_currency", "CURRENCY IS NOT NULL AND LENGTH(CURRENCY) = 3")
# Data quality monitoring - log but allow through
@dp.expect("valid_currency_codes", "CURRENCY IN ('USD', 'EUR', 'GBP', 'ZAR', 'BWP', 'MZN', 'ZMW')")
@dp.expect("data_freshness", "MODIFIEDDATETIME >= '2020-01-01'")
@dp.expect("valid_customer_group", "CUSTGROUP IS NOT NULL")
@dp.expect("valid_blocked_flag", "BLOCKED IN (0, 1)")
def cust_table():
    """
    Ingests customer master data with incremental load based on MODIFIEDDATETIME.
    This is slowly changing master data.
    
    Key Fields:
    - ACCOUNTNUM: Customer account number (primary key)
    - CUSTGROUP: Customer group classification
    - CURRENCY: Customer's default currency
    - PAYMTERMID: Payment terms identifier
    - CREDITMAX: Credit limit amount
    - BLOCKED: Account blocked status
    - CUSTSEGMENT: Customer segment classification
    - SALESGROUP: Sales group assignment
    - SALESDISTRICT: Sales district/territory
    - INVOICEACCOUNT: Invoice account for consolidated billing
    - ORGANIZATIONID: Legal entity/company
    
    Data Quality Expectations:
    - Customer ID (ACCOUNTNUM) must not be null or blank
    - Customer name is required
    - Currency must be 3-character ISO code
    - Currency should be from common set
    - Data should be recent (post-2020)
    - Customer group should be populated
    - Blocked flag should be 0 or 1
    """
    # Read from BYOD - master data changes infrequently, use T-7 lookback
    df = read_from_byod(
        table_name="CustTable",
        modified_date_column="MODIFIEDDATETIME",
        incremental=True,
        lookback_days=7  # Weekly lookback for master data
    )
    
    # Add audit metadata columns
    df = add_audit_columns(df)
    
    return df
