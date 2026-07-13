"""
Bronze Layer: Main Account (Chart of Accounts)

Ingests the chart of accounts master data from D365 F&O via BYOD.
This is a slowly changing dimension containing account definitions and hierarchies.

Source: MainAccount table in BYOD Azure SQL Database
Target: solarafrica_finance.bronze_raw.main_account
"""

from pyspark import pipelines as dp
from transformations.bronze._config import (
    CATALOG_NAME, BRONZE_SCHEMA, read_from_byod, add_audit_columns
)

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.main_account",
    comment="Chart of accounts master data from D365 F&O (via BYOD)",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Critical validations - drop invalid records
@dp.expect_or_drop("valid_account_id", "MAINACCOUNTID IS NOT NULL AND TRIM(MAINACCOUNTID) != ''")
@dp.expect_or_drop("valid_account_name", "NAME IS NOT NULL AND TRIM(NAME) != ''")
@dp.expect_or_drop("valid_account_type", "MAINACCOUNTTYPE IS NOT NULL")
@dp.expect_or_drop("valid_account_category", "ACCOUNTCATEGORYREF IS NOT NULL")
# Data quality monitoring - log but allow through
@dp.expect("valid_account_type_values", "MAINACCOUNTTYPE IN ('Assets', 'Liabilities', 'Revenue', 'Expense', 'Equity', 'CostOfSales')")
@dp.expect("data_freshness", "MODIFIEDDATETIME >= '2020-01-01'")
@dp.expect("account_number_format", "LENGTH(MAINACCOUNTID) >= 3 AND LENGTH(MAINACCOUNTID) <= 20")
def main_account():
    """
    Ingests chart of accounts with incremental load based on MODIFIEDDATETIME.
    This is master data that changes infrequently.
    
    Key Fields:
    - MAINACCOUNTID: Unique account identifier
    - NAME: Account name/description
    - ACCOUNTCATEGORYREF: Account category reference (note: synthetic data uses ACCOUNTCATEGORYREF, not ACCOUNTCATEGORY)
    - MAINACCOUNTTYPE: Account type (Assets, Liabilities, Revenue, Expense, Equity, CostOfSales)
    
    Data Quality Expectations:
    - Account ID (MAINACCOUNTID) must not be null or blank
    - Account name is required
    - Account type and category are required
    - Account type should be from valid set
    - Data should be recent (post-2020)
    - Account ID should be reasonable length (3-20 chars)
    
    NOTE: Synthetic data uses ACCOUNTCATEGORYREF (not ACCOUNTCATEGORY) and MAINACCOUNTTYPE (not ACCOUNTTYPE).
          Values in MAINACCOUNTTYPE are 'Assets', 'Liabilities', etc. (note plural forms).
    """
    # Read from BYOD - master data changes infrequently, use T-7 lookback
    df = read_from_byod(
        table_name="MainAccount",
        modified_date_column="MODIFIEDDATETIME",
        incremental=True,
        lookback_days=7  # Weekly lookback for master data
    )
    
    # Add audit metadata columns
    df = add_audit_columns(df)
    
    return df
