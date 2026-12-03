"""
Silver Layer: Dimension Attribute Dimension

Financial dimension attributes dimension with values and descriptions.
Supports multi-dimensional analysis (Department, Cost Center, Project, etc.).

Source: solarafrica_finance.bronze_raw.dimension_attribute_value
Target: solarafrica_finance.silver.dim_dimension_attribute
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, trim

CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze_raw"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_dimension_attribute",
    comment="Financial dimension attributes for multi-dimensional analysis (Department, Cost Center, etc.)",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data Quality Expectations
@dp.expect_or_fail("valid_attribute_id", "dimension_attribute_id IS NOT NULL")
@dp.expect_or_fail("valid_attribute_name", "dimension_attribute IS NOT NULL AND LENGTH(dimension_attribute) > 0")
@dp.expect_or_fail("valid_attribute_value", "dimension_value IS NOT NULL AND LENGTH(dimension_value) > 0")
@dp.expect("valid_dimension_key", "dimension_key IS NOT NULL AND dimension_key LIKE '%:%'")
@dp.expect("active_dimension", "is_active = 1")
def dim_dimension_attribute():
    """
    Builds dimension attribute dimension from bronze dimension values.
    
    Features:
    - Financial dimension attributes (Department, Cost Center, Business Unit, etc.)
    - Attribute values with descriptions
    - Supports multi-dimensional GL analysis
    
    Business Rules:
    - One row per dimension attribute value
    - Used for tagging transactions with additional dimensions
    - Enables slicing GL data by department, cost center, project, etc.
    - Links to GL transactions via DEFAULTDIMENSION field
    
    Common Dimension Attributes:
    - Department: Organizational units (e.g., OPS, MKT, FIN)
    - Cost Center: Cost allocation units (e.g., CC001, CC002)
    - Business Unit: Operating segments
    - Project: Project-specific dimensions
    
    Data Quality Rules:
    - Attribute ID must exist (FAIL)
    - Attribute name must exist (FAIL)
    - Attribute value must exist (FAIL)
    - Dimension key must be formatted correctly (WARN)
    - Dimension should be active (WARN)
    """
    
    # Read dimension attribute values from bronze
    dim_attr_bronze = spark.read.table(f"{CATALOG_NAME}.{BRONZE_SCHEMA}.dimension_attribute_value")
    
    # Transform and select final columns
    result = dim_attr_bronze.select(
        # Primary key
        col("RECID").alias("dimension_attribute_id"),
        
        # Dimension classification
        trim(col("DIMENSIONATTRIBUTE")).alias("dimension_attribute"),
        trim(col("VALUE")).alias("dimension_value"),
        trim(col("DESCRIPTION")).alias("display_value"),
        
        # Concatenated key for easy lookup (attribute:value)
        F.concat_ws(":", trim(col("DIMENSIONATTRIBUTE")), trim(col("VALUE")))
            .alias("dimension_key"),
        
        # Active status
        col("ISACTIVE").alias("is_active"),
        
        # Audit fields
        col("MODIFIEDDATETIME").alias("modified_datetime"),
        col("_ingestion_timestamp"),
        col("_ingestion_date"),
        col("_source_system")
    )
    
    return result
