"""
Gold Layer: Revenue by Customer Monthly

Monthly revenue analysis by customer with trends and concentration metrics.
Supports sales operations and revenue forecasting dashboards.

Source: solarafrica_finance.silver.fact_customer_invoices
Target: solarafrica_finance.gold.revenue_by_customer_monthly
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, count, lag
from pyspark.sql.window import Window

CATALOG_NAME = "solarafrica_finance"
GOLD_SCHEMA = "gold"
SILVER_SCHEMA = "silver"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{GOLD_SCHEMA}.revenue_by_customer_monthly",
    comment="Monthly revenue by customer with growth trends, concentration, and customer ranking",
    partition_cols=["fiscal_year", "fiscal_month"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("period_key_present", "period_key IS NOT NULL AND fiscal_year IS NOT NULL AND fiscal_month IS NOT NULL")
@dp.expect("customer_id_present", "customer_id IS NOT NULL")
@dp.expect("revenue_present", "monthly_revenue IS NOT NULL")
@dp.expect("invoice_count_present", "invoice_count > 0")
@dp.expect("concentration_range", "revenue_concentration_pct BETWEEN 0 AND 100")

def revenue_by_customer_monthly():
    """
    Builds monthly revenue analysis by customer.
    
    Business Logic:
    - Aggregates invoice amounts by customer and month
    - Calculates customer revenue concentration (% of total)
    - Ranks customers by revenue within each month
    - Computes MoM growth rates
    - Includes cumulative revenue metrics
    
    Metrics:
    - monthly_revenue: Total invoiced amount for the month
    - invoice_count: Number of invoices issued
    - revenue_concentration_pct: Customer revenue as % of total monthly revenue
    - customer_rank: Rank by revenue within the month (1 = highest)
    - revenue_growth_mom: Month-over-month revenue change %
    
    Grain: One row per customer per month
    """
    
    # Read customer invoices and customer dimension
    cust_invoices = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_customer_invoices")
    dim_customer = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_customer")
    
    # Aggregate by customer and month
    monthly_revenue = cust_invoices.groupBy(
        "customer_id",
        col("invoice_year").alias("fiscal_year"),
        col("invoice_month").alias("fiscal_month")
    ).agg(
        sum("invoice_amount").alias("monthly_revenue"),
        count("*").alias("invoice_count"),
        F.avg("invoice_amount").alias("avg_invoice_amount"),
        F.max("invoice_amount").alias("max_invoice_amount")
    )
    
    # Calculate period key and total monthly revenue for concentration
    revenue_with_period = monthly_revenue.withColumn(
        "period_key", F.concat(col("fiscal_year").cast("string"), F.lpad(col("fiscal_month").cast("string"), 2, "0"))
    )
    
    # Calculate total monthly revenue for concentration
    window_total = Window.partitionBy("fiscal_year", "fiscal_month")
    
    revenue_with_concentration = revenue_with_period.withColumn(
        "total_monthly_revenue", sum(col("monthly_revenue")).over(window_total)
    ).withColumn(
        "revenue_concentration_pct",
        F.round((col("monthly_revenue") / col("total_monthly_revenue")) * 100, 2)
    )
    
    # Rank customers by revenue within each month
    window_rank = Window.partitionBy("fiscal_year", "fiscal_month").orderBy(col("monthly_revenue").desc())
    
    revenue_with_rank = revenue_with_concentration.withColumn(
        "customer_rank", F.row_number().over(window_rank)
    ).withColumn(
        "revenue_percentile", F.round(F.percent_rank().over(window_rank) * 100, 0)
    )
    
    # Calculate cumulative revenue and MoM growth
    window_cumulative = Window.partitionBy("customer_id").orderBy("fiscal_year", "fiscal_month").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    window_lag = Window.partitionBy("customer_id").orderBy("fiscal_year", "fiscal_month")
    
    revenue_with_growth = revenue_with_rank.withColumn(
        "cumulative_revenue", sum(col("monthly_revenue")).over(window_cumulative)
    ).withColumn(
        "cumulative_invoice_count", sum(col("invoice_count")).over(window_cumulative)
    ).withColumn(
        "prior_month_revenue", lag(col("monthly_revenue"), 1).over(window_lag)
    ).withColumn(
        "revenue_growth_mom",
        F.round(((col("monthly_revenue") - col("prior_month_revenue")) / F.nullif(col("prior_month_revenue"), F.lit(0))) * 100, 2)
    )
    
    # Join with customer dimension
    result = revenue_with_growth.join(
        dim_customer.select(
            "customer_id",
            "customer_name",
            "customer_group",
            "account_status",
            "country",
            "customer_currency"
        ),
        "customer_id",
        "left"
    ).select(
        # Period dimensions
        "fiscal_year",
        "fiscal_month",
        "period_key",
        
        # Customer dimensions
        "customer_id",
        "customer_name",
        "customer_group",
        "account_status",
        "country",
        "customer_currency",
        
        # Monthly metrics
        "monthly_revenue",
        "invoice_count",
        "avg_invoice_amount",
        "max_invoice_amount",
        
        # Concentration and ranking
        "total_monthly_revenue",
        "revenue_concentration_pct",
        "customer_rank",
        "revenue_percentile",
        
        # Cumulative metrics
        "cumulative_revenue",
        "cumulative_invoice_count",
        
        # Growth metrics
        "prior_month_revenue",
        "revenue_growth_mom"
    ).withColumn(
        # Customer tier classification
        "customer_tier",
        F.when(col("customer_rank") <= 10, "Top 10")
         .when(col("revenue_concentration_pct") >= 5, "Key Account")
         .when(col("revenue_concentration_pct") >= 1, "Mid-tier")
         .otherwise("Small")
    ).withColumn(
        # Growth indicator
        "growth_indicator",
        F.when(col("revenue_growth_mom") > 20, "High Growth")
         .when(col("revenue_growth_mom") > 0, "Growing")
         .when(col("revenue_growth_mom") == 0, "Flat")
         .otherwise("Declining")
    )
    
    return result
