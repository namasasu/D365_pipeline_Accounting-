"""
Gold Layer: Project Performance Monthly

Monthly project performance with revenue, costs, and gross margin trends.
Supports PMO dashboards for tracking project financial health over time.

Source: solarafrica_finance.silver.fact_project_transactions
Target: solarafrica_finance.gold.project_performance_monthly
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, count, lag
from pyspark.sql.window import Window

CATALOG_NAME = "solarafrica_finance"
GOLD_SCHEMA = "gold"
SILVER_SCHEMA = "silver"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{GOLD_SCHEMA}.project_performance_monthly",
    comment="Monthly project performance with trends, MoM growth, and cumulative metrics for PMO tracking",
    partition_cols=["fiscal_year", "fiscal_month"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("period_key_present", "period_key IS NOT NULL AND fiscal_year IS NOT NULL AND fiscal_month IS NOT NULL")
@dp.expect("project_id_present", "project_id IS NOT NULL")
@dp.expect("revenue_present", "monthly_revenue IS NOT NULL")
@dp.expect("cost_present", "monthly_cost IS NOT NULL")
@dp.expect("margin_consistency", "monthly_margin = monthly_revenue - monthly_cost")

def project_performance_monthly():
    """
    Builds monthly project performance metrics with period-over-period analysis.
    
    Business Logic:
    - Aggregates project transactions by project and month
    - Calculates monthly revenue, cost, and gross margin
    - Computes cumulative metrics (running totals)
    - Includes MoM growth rates
    - Joins with project dimension for context
    
    Metrics:
    - monthly_revenue: Revenue for the month
    - monthly_cost: Costs for the month
    - monthly_margin: Monthly gross margin
    - cumulative_revenue: Running total revenue
    - cumulative_cost: Running total cost
    - revenue_growth_mom: Month-over-month revenue change %
    
    Grain: One row per project per month
    """
    
    # Read project transactions and project dimension
    proj_trans = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_project_transactions")
    dim_project = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_project")
    
    # Aggregate by project and month
    monthly_perf = proj_trans.groupBy(
        "project_id",
        col("transaction_year").alias("fiscal_year"),
        col("transaction_month").alias("fiscal_month")
    ).agg(
        # Monthly totals
        sum("sales_amount").alias("monthly_revenue"),
        sum("cost_amount").alias("monthly_cost"),
        sum("quantity").alias("monthly_quantity"),
        count("*").alias("transaction_count")
    )
    
    # Calculate derived metrics and cumulative totals
    window_cumulative = Window.partitionBy("project_id").orderBy("fiscal_year", "fiscal_month").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    window_lag = Window.partitionBy("project_id").orderBy("fiscal_year", "fiscal_month")
    
    perf_with_calcs = monthly_perf.withColumn(
        "period_key", F.concat(col("fiscal_year").cast("string"), F.lpad(col("fiscal_month").cast("string"), 2, "0"))
    ).withColumn(
        "monthly_margin", col("monthly_revenue") - col("monthly_cost")
    ).withColumn(
        "monthly_margin_pct",
        F.round((col("monthly_margin") / F.nullif(col("monthly_revenue"), F.lit(0))) * 100, 2)
    ).withColumn(
        # Cumulative metrics
        "cumulative_revenue", sum(col("monthly_revenue")).over(window_cumulative)
    ).withColumn(
        "cumulative_cost", sum(col("monthly_cost")).over(window_cumulative)
    ).withColumn(
        "cumulative_margin", col("cumulative_revenue") - col("cumulative_cost")
    ).withColumn(
        "cumulative_margin_pct",
        F.round((col("cumulative_margin") / F.nullif(col("cumulative_revenue"), F.lit(0))) * 100, 2)
    ).withColumn(
        # Prior month metrics for MoM calculation
        "prior_month_revenue", lag(col("monthly_revenue"), 1).over(window_lag)
    ).withColumn(
        "revenue_growth_mom",
        F.round(((col("monthly_revenue") - col("prior_month_revenue")) / F.nullif(col("prior_month_revenue"), F.lit(0))) * 100, 2)
    ).withColumn(
        "prior_month_cost", lag(col("monthly_cost"), 1).over(window_lag)
    ).withColumn(
        "cost_growth_mom",
        F.round(((col("monthly_cost") - col("prior_month_cost")) / F.nullif(col("prior_month_cost"), F.lit(0))) * 100, 2)
    ).withColumn(
        "prior_month_margin", lag(col("monthly_margin"), 1).over(window_lag)
    ).withColumn(
        "margin_growth_mom",
        F.round(((col("monthly_margin") - col("prior_month_margin")) / F.nullif(col("prior_month_margin"), F.lit(0))) * 100, 2)
    )
    
    # Join with project dimension
    result = perf_with_calcs.join(
        dim_project.select(
            "project_id",
            "project_name",
            "project_type",
            "project_status",
            "customer_id",
            "is_active"
        ),
        "project_id",
        "left"
    ).select(
        # Period dimensions
        "fiscal_year",
        "fiscal_month",
        "period_key",
        
        # Project dimensions
        "project_id",
        "project_name",
        "project_type",
        "project_status",
        "customer_id",
        "is_active",
        
        # Monthly metrics
        "monthly_revenue",
        "monthly_cost",
        "monthly_margin",
        "monthly_margin_pct",
        "monthly_quantity",
        "transaction_count",
        
        # Cumulative metrics
        "cumulative_revenue",
        "cumulative_cost",
        "cumulative_margin",
        "cumulative_margin_pct",
        
        # Period-over-period growth
        "prior_month_revenue",
        "revenue_growth_mom",
        "prior_month_cost",
        "cost_growth_mom",
        "prior_month_margin",
        "margin_growth_mom"
    ).withColumn(
        # Performance indicator
        "performance_indicator",
        F.when(col("margin_growth_mom") > 0, "Improving")
         .when(col("margin_growth_mom") < 0, "Declining")
         .otherwise("Stable")
    )
    
    return result
