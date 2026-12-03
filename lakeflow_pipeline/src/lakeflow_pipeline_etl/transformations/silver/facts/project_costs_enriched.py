"""
Silver Layer: Project Costs - Enriched

Implements Business Objective: "project_costs_enriched (with gross margin)"

Key Features:
- Joins project transactions to project and customer master
- Calculates gross margin (revenue - cost)
- Margin percentage calculation
- Project performance metrics

Business Rules:
- Enrich project costs with project/customer context
- Calculate gross margin per transaction
- Track margin percentage for profitability
- Support project revenue analysis

Source: solarafrica_finance.bronze_raw.proj_trans_posting
Target: solarafrica_finance.silver.project_costs_enriched
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, coalesce, year, month, quarter

CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.project_costs_enriched",
    comment="Project transactions enriched with project and customer details, including gross margin",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    },
    partition_cols=["transaction_year", "transaction_month"]
)
# Data Quality Expectations
@dp.expect_or_fail("valid_transaction_id", "transaction_id IS NOT NULL")
@dp.expect_or_fail("valid_project_id", "project_id IS NOT NULL")
@dp.expect_or_fail("valid_transaction_date", "transaction_date IS NOT NULL")
@dp.expect("positive_cost", "cost_amount IS NULL OR cost_amount >= 0")
@dp.expect("positive_revenue", "revenue_amount IS NULL OR revenue_amount >= 0")
@dp.expect("valid_margin_percentage", "margin_percentage IS NULL OR (margin_percentage >= -100 AND margin_percentage <= 100)")
@dp.expect("has_category", "category_id IS NOT NULL")
def project_costs_enriched():
    """
    Enrich project transactions with project/customer dimensions and margin calculation.
    
    Business Logic:
    1. Read project transactions from bronze (proj_trans_posting)
    2. Join to project dimension (dim_project)
    3. Join to customer dimension (dim_customer) via project
    4. Calculate gross margin and margin percentage
    5. Derive transaction period attributes
    
    Data Quality Rules:
    - Transaction ID must exist (FAIL)
    - Project ID must exist (FAIL)
    - Transaction date must exist (FAIL)
    - Cost amount should be non-negative (WARN)
    - Revenue amount should be non-negative (WARN)
    - Margin percentage should be reasonable (WARN)
    - Category should exist (WARN)
    """
    
    # Read source data from project transactions posting
    proj_trans = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.proj_trans_posting")
    
    # Read dimensions
    dim_project = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_project")
    dim_customer = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_customer")
    
    # Join to project master
    trans_with_proj = proj_trans.alias("trans").join(
        dim_project.alias("proj"),
        col("trans.PROJID") == col("proj.project_id"),
        "left"
    )
    
    # Join to customer master via project
    trans_with_cust = trans_with_proj.join(
        dim_customer.alias("cust"),
        col("proj.customer_id") == col("cust.customer_id"),
        "left"
    )
    
    # Transform and select final columns
    result = trans_with_cust.select(
        # Primary keys
        col("trans.RECID").alias("transaction_id"),
        
        # Project information
        col("trans.PROJID").alias("project_id"),
        col("proj.project_name"),
        col("proj.project_type"),
        col("proj.project_status"),
        
        # Customer information
        col("cust.customer_id"),
        col("cust.customer_name"),
        col("cust.customer_group"),
        
        # Transaction details
        col("trans.TRANSDATE").cast("date").alias("transaction_date"),
        year(col("trans.TRANSDATE")).alias("transaction_year"),
        month(col("trans.TRANSDATE")).alias("transaction_month"),
        quarter(col("trans.TRANSDATE")).alias("transaction_quarter"),
        
        # Transaction category and worker
        trim(col("trans.CATEGORYID")).alias("category_id"),
        trim(col("trans.WORKER")).alias("worker_id"),
        trim(col("trans.TRANSTYPE")).alias("transaction_type"),
        
        # Quantity
        col("trans.QTY").alias("quantity"),
        
        # Cost and revenue amounts (using COSTPRICE/SALESPRICE from synthetic data)
        col("trans.COSTPRICE").alias("cost_amount"),
        col("trans.SALESPRICE").alias("revenue_amount"),
        
        # Gross margin calculation
        (coalesce(col("trans.SALESPRICE"), F.lit(0.0)) - 
         coalesce(col("trans.COSTPRICE"), F.lit(0.0))).alias("gross_margin"),
        
        # Margin percentage (Revenue - Cost) / Revenue * 100
        F.when(col("trans.SALESPRICE") != 0,
            ((coalesce(col("trans.SALESPRICE"), F.lit(0.0)) - 
              coalesce(col("trans.COSTPRICE"), F.lit(0.0))) / 
             col("trans.SALESPRICE") * 100)
        ).otherwise(0.0).alias("margin_percentage"),
        
        # Currency
        trim(col("trans.CURRENCYID")).alias("currency_id"),
        
        # Audit fields
        col("trans.MODIFIEDDATETIME").alias("modified_datetime"),
        col("trans._ingestion_timestamp"),
        col("trans._ingestion_date"),
        col("trans._source_system")
    )
    
    return result
