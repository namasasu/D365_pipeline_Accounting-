"""
Bronze Layer: Project Transaction Posting

Ingests project-based transaction postings from D365 F&O via BYOD.
This table contains project costs, labor hours, and expenditure details.

Source: ProjTransPosting table in BYOD Azure SQL Database
Target: solarafrica_finance.bronze_raw.proj_trans_posting
"""

from pyspark import pipelines as dp
from transformations.bronze._config import (
    CATALOG_NAME, BRONZE_SCHEMA, read_from_byod, add_audit_columns
)

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.proj_trans_posting",
    comment="Raw project transaction postings from D365 F&O (via BYOD)",
    partition_cols=["_ingestion_date"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Critical validations - drop invalid records
@dp.expect_or_drop("valid_primary_key", "RECID IS NOT NULL")
@dp.expect_or_drop("valid_project_id", "PROJID IS NOT NULL AND TRIM(PROJID) != ''")
@dp.expect_or_drop("valid_transaction_date", "TRANSDATE IS NOT NULL")
# Business rule validations - drop invalid records
@dp.expect_or_drop("valid_cost_price", "COSTPRICE IS NOT NULL")
@dp.expect_or_drop("valid_quantity", "QTY IS NOT NULL")
# Data quality monitoring - log but allow through
@dp.expect("reasonable_cost", "COSTPRICE >= 0 AND COSTPRICE < 10000000")
@dp.expect("reasonable_quantity", "QTY >= 0 AND QTY < 100000")
@dp.expect("data_freshness", "MODIFIEDDATETIME >= '2020-01-01'")
@dp.expect("future_date_check", "TRANSDATE <= CURRENT_DATE()")
def proj_trans_posting():
    """
    Ingests project transactions with incremental load based on MODIFIEDDATETIME.
    
    Key Fields:
    - PROJID: Project identifier
    - TRANSDATE: Transaction date
    - CATEGORYID: Cost category (labor, expense, material, etc.)
    - COSTPRICE: Cost price amount (note: synthetic data uses COSTPRICE, not COSTAMOUNTPOSTED)
    - SALESPRICE: Sales price amount (note: synthetic data uses SALESPRICE, not SALESAMOUNTPOSTED)
    - QTY: Quantity (hours, units, etc.)
    - TRANSTYPE: Transaction type (Hour, Expense, Item)
    - WORKER: Worker/employee identifier
    
    Data Quality Expectations:
    - Primary key (RECID) must not be null
    - Project ID must exist and not be blank
    - Transaction date is required
    - Cost price and quantity are required fields
    - Cost and quantity should be positive and within reasonable bounds
    - Data should be recent (post-2020)
    - Transaction dates should not be in the future
    
    NOTE: Synthetic data uses COSTPRICE and SALESPRICE (not COSTAMOUNTPOSTED/SALESAMOUNTPOSTED).
    """
    # Read from BYOD with 30-day lookback for initial load
    df = read_from_byod(
        table_name="ProjTransPosting",
        modified_date_column="MODIFIEDDATETIME",
        incremental=True,
        lookback_days=30
    )
    
    # Add audit metadata columns
    df = add_audit_columns(df)
    
    return df
