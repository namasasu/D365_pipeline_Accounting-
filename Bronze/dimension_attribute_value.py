"""
Bronze Layer: Dimension Attribute Values

Ingests financial dimension attribute values from D365 F&O via BYOD.
D365 uses a flexible dimension framework supporting custom dimensions
(Cost Center, Business Unit, Department, etc.).

Source: DimensionAttributeValue table in BYOD Azure SQL Database
Target: solarafrica_finance.bronze_raw.dimension_attribute_value
"""

from pyspark import pipelines as dp
from transformations.bronze._config import (
    CATALOG_NAME, BRONZE_SCHEMA, read_from_byod, add_audit_columns
)

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.dimension_attribute_value",
    comment="Financial dimension attribute values from D365 F&O (via BYOD)",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def dimension_attribute_value():
    """
    Ingests dimension attribute values with incremental load based on MODIFIEDDATETIME.
    This is master data for financial dimensions.
    
    Key Fields:
    - DIMENSIONATTRIBUTEVALUEID: Unique dimension value identifier
    - DIMENSIONATTRIBUTE: Dimension attribute (e.g., CostCenter, Department)
    - VALUE: The dimension value code
    - ENTITYINSTANCE: Reference to the entity (MainAccount, Project, etc.)
    - DESCRIPTION: Human-readable description
    - VALIDFROM: Value active start date
    - VALIDTO: Value active end date
    - ISSUSPENDED: Indicates if dimension value is suspended
    - ISBALANCING: Indicates if this is a balancing dimension
    
    Note: D365 supports up to 10 custom financial dimensions.
    This table enables flexible dimension parsing and schema evolution.
    """
    # Read from BYOD - master data changes infrequently, use T-7 lookback
    df = read_from_byod(
        table_name="DimensionAttributeValue",
        modified_date_column="MODIFIEDDATETIME",
        incremental=True,
        lookback_days=7  # Weekly lookback for master data
    )
    
    # Add audit metadata columns
    df = add_audit_columns(df)
    
    return df
