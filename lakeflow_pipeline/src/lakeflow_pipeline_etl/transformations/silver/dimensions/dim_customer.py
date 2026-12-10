"""
Silver Layer: Customer Dimension

Customer master data dimension with demographics and contact information.
Consolidates all customer accounts across legal entities.

Source: solarafrica_finance.bronze_raw.cust_table
Target: solarafrica_finance.silver.dim_customer
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, upper, coalesce

CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_customer",
    comment="Customer dimension with demographics, contact info, and payment terms",
    # PII masks (data governance framework §3): name, city, credit_limit masked
    # for principals outside data_engineers/finance; owner + pipeline run-as bypass.
    # NOTE: MVs do not support ALTER ... SET MASK (verified); masks must be declared
    # here in the schema DDL. Update this DDL if the source schema evolves (BYOD).
    schema="""
        customer_id STRING COMMENT 'Primary key: customer account number (ACCOUNTNUM), trimmed',
        customer_name STRING MASK solarafrica_finance.default.mask_name COMMENT 'Customer display name (PII, masked outside data_engineers/finance)',
        customer_group STRING COMMENT 'D365 customer group code (CUSTGROUP) for classification and pricing',
        country STRING COMMENT 'Two-letter ISO country code, uppercased',
        city STRING MASK solarafrica_finance.default.mask_city COMMENT 'Customer city (PII, masked outside data_engineers/finance)',
        payment_terms STRING COMMENT 'D365 payment terms code (PAYMTERMID), e.g. Net30',
        customer_currency STRING COMMENT 'Default billing currency, ISO code uppercased',
        credit_limit BIGINT MASK solarafrica_finance.default.mask_credit COMMENT 'Maximum credit extended to the customer (PII, masked outside data_engineers/finance)',
        is_blocked BOOLEAN COMMENT 'True when the customer is blocked for new transactions (BLOCKED = 1)',
        account_status STRING COMMENT 'Human-readable account status: Active or Blocked',
        modified_datetime TIMESTAMP COMMENT 'Last modified timestamp from source (MODIFIEDDATETIME)',
        _ingestion_timestamp TIMESTAMP COMMENT 'Row ingestion timestamp set by the pipeline'
    """,
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data Quality Expectations
@dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL AND LENGTH(customer_id) > 0")
@dp.expect_or_fail("valid_customer_name", "customer_name IS NOT NULL")
@dp.expect("valid_country_code", "country IS NULL OR LENGTH(country) = 2")
@dp.expect("valid_currency", "customer_currency IN ('USD', 'ZAR', 'BWP', 'NAD', 'MZN', 'GBP', 'EUR') OR customer_currency IS NULL")
def dim_customer():
    """
    Builds customer dimension from bronze customer master data.
    
    Features:
    - Customer demographics and contact information
    - Payment terms and currency preferences
    - Account status and blocking flags
    - Legal entity assignment
    
    Business Rules:
    - One row per customer account number
    - Includes blocked customers for historical reporting
    - Standardizes country codes
    
    Data Quality Rules:
    - Customer ID must exist (FAIL)
    - Customer name must exist (FAIL)
    - Country code should be 2 characters (WARN)
    - Currency should be valid ISO code (WARN)
    
    NOTE: Columns EMAIL, PHONE, COUNTRYREGIONID, DATAAREAID, CREATEDDATETIME 
          are NOT available in synthetic data. These are only in BYOD.
    """
    
    # Read customer master data from bronze
    cust_bronze = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.cust_table")
    
    # Transform and select final columns (based on actual schema)
    result = cust_bronze.select(
        # Primary key
        trim(col("ACCOUNTNUM")).alias("customer_id"),
        
        # Customer name and classification
        trim(col("NAME")).alias("customer_name"),
        trim(col("CUSTGROUP")).alias("customer_group"),
        
        # Geographic information (from synthetic data)
        trim(upper(col("COUNTRY"))).alias("country"),
        trim(col("CITY")).alias("city"),
        
        # Financial attributes
        trim(col("PAYMTERMID")).alias("payment_terms"),
        trim(upper(col("CURRENCY"))).alias("customer_currency"),
        col("CREDITMAX").alias("credit_limit"),
        
        # Account status
        (col("BLOCKED") == 1).alias("is_blocked"),
        F.when(col("BLOCKED") == 1, "Blocked")
         .otherwise("Active").alias("account_status"),
        
        # Audit fields
        col("MODIFIEDDATETIME").alias("modified_datetime"),
        col("_ingestion_timestamp")
    )
    
    return result
