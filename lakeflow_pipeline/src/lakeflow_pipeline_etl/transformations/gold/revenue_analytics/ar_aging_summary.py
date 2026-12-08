"""
Gold Layer: Accounts Receivable Aging Summary

AR aging analysis with current, overdue, and aging bucket breakdowns.
Critical for cash flow management and credit risk monitoring.

Source: solarafrica_finance.silver.fact_customer_invoices
Target: solarafrica_finance.gold.ar_aging_summary
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum, count, current_date, when, lit
from pyspark.sql.window import Window

CATALOG_NAME = "solarafrica_finance"
GOLD_SCHEMA = "gold"
SILVER_SCHEMA = "silver"

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{GOLD_SCHEMA}.ar_aging_summary",
    comment="AR aging summary with current, overdue, and aging bucket analysis for cash flow management",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("customer_id_present", "customer_id IS NOT NULL")
@dp.expect("total_outstanding_present", "total_outstanding IS NOT NULL")
@dp.expect("nonnegative_outstanding", "total_outstanding >= 0")
@dp.expect("overdue_not_exceeding_total", "total_overdue <= total_outstanding")
@dp.expect("valid_credit_risk_category", "credit_risk_category IN ('High Risk', 'Medium Risk', 'Low Risk', 'Watch List', 'Current')")
@dp.expect("snapshot_date_present", "snapshot_date IS NOT NULL")

def ar_aging_summary():
    """
    Builds AR aging summary by customer with aging bucket breakdowns.
    
    Business Logic:
    - Filters to outstanding invoices (not fully paid)
    - Calculates days overdue from due date
    - Buckets invoices into aging categories (Current, 0-30, 31-60, 61-90, 90+)
    - Aggregates outstanding amounts by customer and bucket
    - Calculates weighted average days outstanding
    - Identifies high-risk customers
    
    Aging Buckets:
    - Current: Not yet due (due_date >= today)
    - 0-30 Days: 0-30 days past due
    - 31-60 Days: 31-60 days past due
    - 61-90 Days: 61-90 days past due
    - 90+ Days: More than 90 days past due
    
    Grain: One row per customer (current snapshot)
    """
    
    # Read customer invoices and customer dimension
    cust_invoices = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_customer_invoices")
    dim_customer = spark.read.table(f"{CATALOG_NAME}.{SILVER_SCHEMA}.dim_customer")
    
    # Calculate current days overdue (as of today)
    invoices_with_aging = cust_invoices.withColumn(
        "current_days_overdue",
        F.datediff(current_date(), col("due_date"))
    ).withColumn(
        "is_overdue_flag",
        when(col("current_days_overdue") > 0, 1).otherwise(0)
    ).withColumn(
        # Bucket classification based on days overdue
        "aging_bucket_code",
        when(col("current_days_overdue") <= 0, "CURRENT")
        .when(col("current_days_overdue") <= 30, "0-30")
        .when(col("current_days_overdue") <= 60, "31-60")
        .when(col("current_days_overdue") <= 90, "61-90")
        .otherwise("90+")
    ).withColumn(
        "aging_bucket_sort",
        when(col("current_days_overdue") <= 0, 1)
        .when(col("current_days_overdue") <= 30, 2)
        .when(col("current_days_overdue") <= 60, 3)
        .when(col("current_days_overdue") <= 90, 4)
        .otherwise(5)
    )
    
    # Aggregate aging buckets into per-customer columns via conditional sums.
    # (Replaces GroupedData.pivot, which is unsupported inside declarative
    # pipeline datasets and raised the unsupported_operation warning on every
    # update. Values are identical: sum of invoice_amount per aging bucket,
    # with 0 for buckets the customer has no invoices in.)
    ar_pivoted = invoices_with_aging.groupBy("customer_id").agg(
        F.coalesce(F.sum(F.when(col("aging_bucket_code") == "CURRENT", col("invoice_amount"))), lit(0.0)).alias("current_amount"),
        F.coalesce(F.sum(F.when(col("aging_bucket_code") == "0-30", col("invoice_amount"))), lit(0.0)).alias("overdue_0_30"),
        F.coalesce(F.sum(F.when(col("aging_bucket_code") == "31-60", col("invoice_amount"))), lit(0.0)).alias("overdue_31_60"),
        F.coalesce(F.sum(F.when(col("aging_bucket_code") == "61-90", col("invoice_amount"))), lit(0.0)).alias("overdue_61_90"),
        F.coalesce(F.sum(F.when(col("aging_bucket_code") == "90+", col("invoice_amount"))), lit(0.0)).alias("overdue_90_plus")
    )
    
    # Calculate total outstanding and percentages
    ar_with_totals = ar_pivoted.withColumn(
        "total_outstanding",
        col("current_amount") + col("overdue_0_30") + col("overdue_31_60") + col("overdue_61_90") + col("overdue_90_plus")
    ).withColumn(
        "total_overdue",
        col("overdue_0_30") + col("overdue_31_60") + col("overdue_61_90") + col("overdue_90_plus")
    ).withColumn(
        "overdue_percentage",
        F.round((col("total_overdue") / F.nullif(col("total_outstanding"), F.lit(0))) * 100, 2)
    ).withColumn(
        "current_percentage",
        F.round((col("current_amount") / F.nullif(col("total_outstanding"), F.lit(0))) * 100, 2)
    )
    
    # Calculate weighted average days outstanding and invoice counts by customer
    customer_summary = invoices_with_aging.groupBy("customer_id").agg(
        # Weighted average days outstanding
        F.round(
            sum(col("invoice_amount") * col("current_days_overdue")) / F.nullif(sum(col("invoice_amount")), F.lit(0)),
            1
        ).alias("weighted_avg_days_outstanding"),
        
        # Total invoice count
        count("*").alias("total_invoice_count"),
        
        # Overdue invoice count
        sum(col("is_overdue_flag")).alias("overdue_invoice_count"),
        
        # Max days overdue
        F.max("current_days_overdue").alias("max_days_overdue")
    )
    
    # Join pivoted AR with customer summary
    ar_complete = ar_with_totals.join(customer_summary, "customer_id", "inner")
    
    # Join with customer dimension
    result = ar_complete.join(
        dim_customer.select(
            "customer_id",
            "customer_name",
            "customer_group",
            "account_status",
            "country",
            "payment_terms"
        ),
        "customer_id",
        "left"
    ).select(
        # Customer dimensions
        "customer_id",
        "customer_name",
        "customer_group",
        "account_status",
        "country",
        "payment_terms",
        
        # Total outstanding
        "total_outstanding",
        "total_overdue",
        "overdue_percentage",
        "current_percentage",
        
        # Aging buckets
        "current_amount",
        "overdue_0_30",
        "overdue_31_60",
        "overdue_61_90",
        "overdue_90_plus",
        
        # Metrics
        "weighted_avg_days_outstanding",
        "max_days_overdue",
        "total_invoice_count",
        "overdue_invoice_count"
    ).withColumn(
        # Risk classification
        "credit_risk_category",
        when(col("overdue_90_plus") > 0, "High Risk")
        .when(col("overdue_61_90") > 0, "Medium Risk")
        .when(col("overdue_31_60") > 0, "Low Risk")
        .when(col("overdue_0_30") > 0, "Watch List")
        .otherwise("Current")
    ).withColumn(
        # Collection priority
        "collection_priority",
        when((col("overdue_90_plus") > 10000) | (col("max_days_overdue") > 120), "Urgent")
        .when((col("overdue_61_90") > 5000) | (col("max_days_overdue") > 90), "High")
        .when(col("total_overdue") > 0, "Medium")
        .otherwise("Low")
    ).withColumn(
        # Snapshot date
        "snapshot_date", current_date()
    )
    
    return result
