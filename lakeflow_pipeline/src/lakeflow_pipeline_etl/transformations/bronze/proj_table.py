"""
Bronze Layer: Project Master Data

Ingests project master data from D365 F&O via BYOD.
Contains project definitions, attributes, and hierarchy.

Source: ProjTable table in BYOD Azure SQL Database
Target: solarafrica_finance.bronze_raw.proj_table
"""

from pyspark import pipelines as dp
from transformations.bronze._config import (
    CATALOG_NAME, BRONZE_SCHEMA, read_from_byod, add_audit_columns
)

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.proj_table",
    comment="Project master data from D365 F&O (via BYOD)",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Critical validations - drop invalid records
@dp.expect_or_drop("valid_project_id", "PROJID IS NOT NULL AND TRIM(PROJID) != ''")
@dp.expect_or_drop("valid_project_name", "PROJNAME IS NOT NULL AND TRIM(PROJNAME) != ''")
@dp.expect_or_drop("valid_project_type", "PROJTYPE IS NOT NULL")
# Business rule validations - drop invalid records
@dp.expect_or_drop("valid_date_range", "STARTDATE IS NULL OR ENDDATE IS NULL OR STARTDATE <= ENDDATE")
# Data quality monitoring - log but allow through
@dp.expect("valid_customer_reference", "CUSTACCOUNT IS NOT NULL OR PROJTYPE = 'Internal'")
@dp.expect("data_freshness", "MODIFIEDDATETIME >= '2020-01-01'")
@dp.expect("reasonable_start_date", "STARTDATE IS NULL OR STARTDATE >= '2015-01-01'")
@dp.expect("future_end_date_check", "ENDDATE IS NULL OR ENDDATE >= CURRENT_DATE() OR STATUS IN ('Completed', 'OnHold')")
@dp.expect("valid_project_stage", "STATUS IN ('Created', 'InProgress', 'OnHold', 'Completed')")
def proj_table():
    """
    Ingests project master data with incremental load based on MODIFIEDDATETIME.
    This is slowly changing master data.
    
    Key Fields:
    - PROJID: Project identifier (primary key)
    - PROJNAME: Project name
    - PROJGROUPID: Project group classification
    - PROJTYPE: Project type (TimeAndMaterial, FixedPrice, Internal, Investment)
    - STATUS: Project status (Created, InProgress, OnHold, Completed)
    - CUSTACCOUNT: Customer account for external projects
    - STARTDATE: Project start date
    - ENDDATE: Project end date
    
    NOTE: Synthetic data uses PROJNAME (not NAME) and STATUS (not PROJSTAGE)
    
    Data Quality Expectations:
    - Project ID (PROJID) must not be null or blank
    - Project name is required
    - Project type is required
    - End date must be after start date (if both provided)
    - Customer account required for non-internal projects
    - Data should be recent (post-2020)
    - Start date should be reasonable (post-2015)
    - Future end dates allowed only for active projects
    - Project status should be from valid set
    """
    # Read from BYOD - master data changes infrequently, use T-7 lookback
    df = read_from_byod(
        table_name="ProjTable",
        modified_date_column="MODIFIEDDATETIME",
        incremental=True,
        lookback_days=7  # Weekly lookback for master data
    )
    
    # Add audit metadata columns
    df = add_audit_columns(df)
    
    return df
