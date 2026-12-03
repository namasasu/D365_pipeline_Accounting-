"""
Silver Layer: Date Dimension

Comprehensive date dimension table for time-based analytics.
Includes calendar attributes, fiscal periods, and business day indicators.

Target: solarafrica_finance.silver.dim_date
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, date_format, dayofweek, dayofmonth, dayofyear, weekofyear
from datetime import datetime, timedelta

# Configuration
CATALOG_NAME = "solarafrica_finance"
SILVER_SCHEMA = "silver"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_date",
    comment="Date dimension with calendar and fiscal period attributes",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Data Quality Expectations
@dp.expect_or_fail("valid_date_key", "date_key IS NOT NULL AND date_key > 0")
@dp.expect_or_fail("valid_full_date", "full_date IS NOT NULL")
@dp.expect("valid_year_range", "year BETWEEN 2020 AND 2030")
@dp.expect("valid_quarter", "quarter BETWEEN 1 AND 4")
@dp.expect("valid_month", "month BETWEEN 1 AND 12")
@dp.expect("valid_day_of_week", "day_of_week BETWEEN 1 AND 7")
@dp.expect("valid_fiscal_year", "fiscal_year BETWEEN 2020 AND 2031")
def dim_date():
    """
    Generates a comprehensive date dimension covering 2020-2030.
    
    Features:
    - Calendar attributes (year, quarter, month, week, day)
    - Fiscal period calculations (assumes July 1 fiscal year start)
    - Business indicators (weekend, month/quarter/year start/end)
    - Formatted display values (month names, day names)
    - Relative period flags (current, prior)
    
    Data Quality Rules:
    - Date key must exist and be positive (FAIL)
    - Full date must exist (FAIL)
    - Year should be in valid range 2020-2030 (WARN)
    - Quarter should be 1-4 (WARN)
    - Month should be 1-12 (WARN)
    - Day of week should be 1-7 (WARN)
    - Fiscal year should be in expected range (WARN)
    """
    
    # Generate date range: 2020-01-01 to 2030-12-31
    start_date = datetime(2020, 1, 1)
    end_date = datetime(2030, 12, 31)
    date_range = [(start_date + timedelta(days=x),) for x in range((end_date - start_date).days + 1)]
    
    # Create DataFrame with date sequence
    df = spark.createDataFrame(date_range, ["date"])
    
    # Extract calendar attributes
    result = df.select(
        # Primary Key
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        
        # Full date
        col("date").alias("full_date"),
        
        # Year attributes
        F.year("date").alias("year"),
        F.concat(F.lit("CY"), F.year("date")).alias("year_name"),
        
        # Quarter attributes
        F.quarter("date").alias("quarter"),
        F.concat(F.lit("Q"), F.quarter("date"), F.lit(" "), F.year("date")).alias("quarter_name"),
        F.concat(F.year("date"), F.lit("-Q"), F.quarter("date")).alias("year_quarter"),
        
        # Month attributes
        F.month("date").alias("month"),
        date_format("date", "MMMM").alias("month_name"),
        date_format("date", "MMM").alias("month_short_name"),
        F.concat(F.year("date"), F.lit("-"), F.lpad(F.month("date"), 2, "0")).alias("year_month"),
        
        # Week attributes
        weekofyear("date").alias("week_of_year"),
        F.concat(F.year("date"), F.lit("-W"), F.lpad(weekofyear("date"), 2, "0")).alias("year_week"),
        
        # Day attributes
        dayofmonth("date").alias("day_of_month"),
        dayofweek("date").alias("day_of_week"),  # 1=Sunday, 7=Saturday
        date_format("date", "EEEE").alias("day_name"),
        date_format("date", "EEE").alias("day_short_name"),
        dayofyear("date").alias("day_of_year"),
        
        # Fiscal Year (assuming July 1 start)
        F.when(F.month("date") >= 7, F.year("date") + 1).otherwise(F.year("date")).alias("fiscal_year"),
        F.when(F.month("date") >= 7, 
               F.when(F.month("date") >= 10, 2)
               .when(F.month("date") >= 7, 1)
        ).otherwise(
            F.when(F.month("date") >= 4, 4)
            .when(F.month("date") >= 1, 3)
        ).alias("fiscal_quarter"),
        F.when(F.month("date") >= 7, F.month("date") - 6).otherwise(F.month("date") + 6).alias("fiscal_month"),
        
        # Period indicators
        (dayofweek("date").isin([1, 7])).alias("is_weekend"),
        (dayofmonth("date") == 1).alias("is_month_start"),
        (F.last_day("date") == col("date")).alias("is_month_end"),
        ((F.month("date").isin([1, 4, 7, 10])) & (dayofmonth("date") == 1)).alias("is_quarter_start"),
        ((F.last_day("date") == col("date")) & (F.month("date").isin([3, 6, 9, 12]))).alias("is_quarter_end"),
        ((F.month("date") == 1) & (dayofmonth("date") == 1)).alias("is_year_start"),
        ((F.month("date") == 12) & (dayofmonth("date") == 31)).alias("is_year_end"),
        
        # Relative period flags (for current date comparisons)
        (col("date") == F.current_date()).alias("is_current_day"),
        (F.year("date") == F.year(F.current_date())).alias("is_current_year"),
        ((F.quarter("date") == F.quarter(F.current_date())) & (F.year("date") == F.year(F.current_date()))).alias("is_current_quarter"),
        ((F.month("date") == F.month(F.current_date())) & (F.year("date") == F.year(F.current_date()))).alias("is_current_month"),
        
        # Prior period flags
        (F.year("date") == F.year(F.current_date()) - 1).alias("is_prior_year"),
        ((F.year("date") == F.year(F.add_months(F.current_date(), -3))) & 
         (F.quarter("date") == F.quarter(F.add_months(F.current_date(), -3)))).alias("is_prior_quarter"),
        ((F.year("date") == F.year(F.add_months(F.current_date(), -1))) & 
         (F.month("date") == F.month(F.add_months(F.current_date(), -1)))).alias("is_prior_month"),
        
        # Formatted dates for display
        date_format("date", "yyyy-MM-dd").alias("date_iso"),
        date_format("date", "MM/dd/yyyy").alias("date_us"),
        date_format("date", "dd/MM/yyyy").alias("date_eu")
    )
    
    return result
