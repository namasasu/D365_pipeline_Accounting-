"""
Silver Layer: Project Dimension

Project master data dimension with project lifecycle and customer linkage.
Consolidates all project definitions across legal entities.

Source: solarafrica_finance.bronze_raw.proj_table
Target: solarafrica_finance.silver.dim_project
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim, upper, datediff

CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_project",
    comment="Project dimension with lifecycle stages, customer linkage, and contract dates",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data Quality Expectations
@dp.expect_or_fail("valid_project_id", "project_id IS NOT NULL AND LENGTH(project_id) > 0")
@dp.expect_or_fail("valid_project_name", "project_name IS NOT NULL")
@dp.expect("valid_date_range", "end_date IS NULL OR start_date IS NULL OR end_date >= start_date")
@dp.expect("valid_duration", "duration_days IS NULL OR duration_days >= 0")
@dp.expect("valid_project_status", "project_status IN ('Created', 'InProgress', 'Completed', 'OnHold') OR project_status IS NULL")
@dp.expect("has_customer", "customer_id IS NOT NULL")
def dim_project():
    """
    Builds project dimension from bronze project master data.
    
    Features:
    - Project identification and naming
    - Project type and lifecycle status
    - Customer linkage for revenue attribution
    - Start/end dates with duration calculation
    - Project group for classification
    
    Business Rules:
    - One row per project ID
    - Links to customer dimension via customer_id
    - Calculates project duration in days
    - Includes all project statuses (Created, InProgress, Completed, OnHold)
    
    Data Quality Rules:
    - Project ID must exist (FAIL)
    - Project name must exist (FAIL)
    - End date must be >= start date if both exist (WARN)
    - Duration should be non-negative (WARN)
    - Project status should be valid value (WARN)
    - Customer linkage should exist (WARN)
    
    NOTE: Synthetic data uses PROJNAME (not NAME) and STATUS (not PROJSTAGE).
          CURRENCY, DATAAREAID, CREATEDDATETIME are not available in synthetic data.
    """
    
    # Read project master data from bronze
    proj_bronze = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.proj_table")
    
    # Transform and select final columns (based on actual schema)
    result = proj_bronze.select(
        # Primary key
        trim(col("PROJID")).alias("project_id"),
        
        # Project identification
        trim(col("PROJNAME")).alias("project_name"),
        trim(col("PROJTYPE")).alias("project_type"),
        trim(col("STATUS")).alias("project_status"),
        trim(col("PROJGROUPID")).alias("project_group"),
        
        # Customer linkage (foreign key to dim_customer)
        trim(col("CUSTACCOUNT")).alias("customer_id"),
        
        # Project timeline
        col("STARTDATE").cast("date").alias("start_date"),
        col("ENDDATE").cast("date").alias("end_date"),
        datediff(col("ENDDATE"), col("STARTDATE")).alias("duration_days"),
        
        # Project status flags
        (col("STATUS") == "Completed").alias("is_completed"),
        (col("STATUS") == "InProgress").alias("is_active"),
        (col("STATUS") == "OnHold").alias("is_on_hold"),
        
        # Audit fields
        col("MODIFIEDDATETIME").alias("modified_datetime"),
        col("_ingestion_timestamp")
    )
    
    return result
