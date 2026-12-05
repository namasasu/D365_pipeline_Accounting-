"""
Gold Layer: Project Profitability Summary

Project-level profitability analysis with revenue, costs, and gross margin.
Enables PMO to track project financial performance and identify underperforming projects.

Source: solarafrica_finance.silver.fact_project_transactions
Target: solarafrica_finance.gold.project_profitability_summary
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, count, max, min

CATALOG_NAME = "solarafrica_finance"
GOLD_SCHEMA = "gold"
SILVER_SCHEMA = "silver"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{GOLD_SCHEMA}.project_profitability_summary",
    comment="Project-level profitability with revenue, costs, margin, and project status for PMO dashboards",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("project_id_present", "project_id IS NOT NULL")
@dp.expect("revenue_present", "total_revenue IS NOT NULL")
@dp.expect("cost_present", "total_cost IS NOT NULL")
@dp.expect("gross_margin_consistency", "gross_margin = total_revenue - total_cost")
@dp.expect("transactions_present", "transaction_count > 0")

def project_profitability_summary():
    """
    Builds project profitability summary aggregating all transactions by project.
    
    Business Logic:
    - Aggregates revenue and costs across all time for each project
    - Calculates gross margin and margin percentage
    - Includes transaction counts and date ranges
    - Joins with project dimension for project metadata
    - Classifies projects by profitability tier
    
    Metrics:
    - total_revenue: Sum of all sales amounts
    - total_cost: Sum of all cost amounts
    - gross_margin: Revenue - Cost
    - margin_percentage: (Margin / Revenue) * 100
    - transaction_count: Number of project transactions
    
    Grain: One row per project (lifetime aggregation)
    """
    
    # Read project transactions and project dimension
    proj_trans = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_project_transactions")
    dim_project = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_project")
    
    # Aggregate by project
    proj_summary = proj_trans.groupBy(
        "project_id"
    ).agg(
        # Revenue and cost totals
        sum("sales_amount").alias("total_revenue"),
        sum("cost_amount").alias("total_cost"),
        sum("quantity").alias("total_quantity"),
        
        # Transaction metrics
        count("*").alias("transaction_count"),
        F.countDistinct("category_id").alias("unique_categories"),
        
        # Date range
        min("transaction_date").alias("first_transaction_date"),
        max("transaction_date").alias("last_transaction_date"),
        
        # Flags
        max(col("has_revenue").cast("int")).alias("has_revenue_flag"),
        max(col("has_cost").cast("int")).alias("has_cost_flag")
    )
    
    # Calculate derived metrics
    proj_with_calcs = proj_summary.withColumn(
        "gross_margin", col("total_revenue") - col("total_cost")
    ).withColumn(
        "margin_percentage",
        F.round((col("gross_margin") / F.nullif(col("total_revenue"), F.lit(0))) * 100, 2)
    ).withColumn(
        "project_duration_days",
        F.when(
            col("first_transaction_date").isNotNull() & col("last_transaction_date").isNotNull(),
            F.datediff(col("last_transaction_date"), col("first_transaction_date"))
        ).otherwise(F.lit(0))
    ).withColumn(
        "avg_daily_revenue",
        F.round(col("total_revenue") / F.nullif(col("project_duration_days"), F.lit(0)), 2)
    ).withColumn(
        "avg_daily_cost",
        F.round(col("total_cost") / F.nullif(col("project_duration_days"), F.lit(0)), 2)
    )
    
    # Join with project dimension
    result = proj_with_calcs.join(
        dim_project.select(
            "project_id",
            "project_name",
            "project_type",
            "project_status",
            "customer_id",
            "is_active",
            "start_date",
            "end_date"
        ),
        "project_id",
        "left"
    ).select(
        # Project keys and attributes
        "project_id",
        "project_name",
        "project_type",
        "project_status",
        "customer_id",
        "is_active",
        
        # Project timeline
        "start_date",
        "end_date",
        "first_transaction_date",
        "last_transaction_date",
        "project_duration_days",
        
        # Financial metrics
        "total_revenue",
        "total_cost",
        "gross_margin",
        "margin_percentage",
        "total_quantity",
        
        # Performance metrics
        "avg_daily_revenue",
        "avg_daily_cost",
        
        # Activity metrics
        "transaction_count",
        "unique_categories",
        "has_revenue_flag",
        "has_cost_flag"
    ).withColumn(
        # Profitability tier classification
        "profitability_tier",
        F.when(col("margin_percentage") >= 30, "High (30%+)")
         .when(col("margin_percentage") >= 15, "Medium (15-30%)")
         .when(col("margin_percentage") >= 0, "Low (0-15%)")
         .otherwise("Unprofitable (<0%)")
    ).withColumn(
        # Project health indicator
        "project_health",
        F.when((col("margin_percentage") >= 20) & (col("is_active") == True), "Healthy")
         .when((col("margin_percentage") >= 0) & (col("is_active") == True), "At Risk")
         .when((col("margin_percentage") < 0) & (col("is_active") == True), "Critical")
         .otherwise("Completed")
    )
    
    return result
