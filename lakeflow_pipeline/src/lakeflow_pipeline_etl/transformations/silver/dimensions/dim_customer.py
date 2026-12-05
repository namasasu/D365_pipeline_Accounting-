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
        customer_id STRING,
        customer_name STRING MASK solarafrica_finance.default.mask_name,
        customer_group STRING,
        country STRING,
        city STRING MASK solarafrica_finance.default.mask_city,
        payment_terms STRING,
        customer_currency STRING,
        credit_limit BIGINT MASK solarafrica_finance.default.mask_credit,
        is_blocked BOOLEAN,
        account_status STRING,
        modified_datetime TIMESTAMP,
        _ingestion_timestamp TIMESTAMP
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
