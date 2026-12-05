"""
Bronze Layer: Exchange Rate (Live API)

Ingests live currency exchange rates (USD base) from open.er-api.com,
the free no-key endpoint of exchangerate-api.com. Covers 160+ currencies
including all African currencies used by the organization.

The provider refreshes rates daily. Every pipeline refresh re-fetches the
latest snapshot, so this table always holds the current rates (full refresh,
no history retained — add an append flow if rate history is needed later).

Source: https://open.er-api.com/v6/latest/USD
Target: solarafrica_finance.bronze_raw.exchange_rate_api
"""

from datetime import datetime, timezone

import requests
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructField, StructType, DateType, DoubleType, StringType, TimestampType
)
from transformations.bronze._config import CATALOG_NAME, BRONZE_SCHEMA, spark

# Free, no-key API endpoint (USD base so every rate converts currency -> USD)
API_URL = "https://open.er-api.com/v6/latest/USD"
BASE_CURRENCY = "USD"
RATE_TYPE = "LiveAPI"


def fetch_latest_rates(max_attempts=3):
    """
    Calls the exchange rate API on the driver and returns the JSON payload.

    Retries transient failures a few times; raises on persistent failure so
    the pipeline fails loudly instead of silently landing an empty table.
    """
    last_error = None
    for attempt in range(1, max_attempts + 1):
        try:
            response = requests.get(API_URL, timeout=30)
            response.raise_for_status()
            payload = response.json()
            if payload.get("result") != "success" or not payload.get("rates"):
                raise ValueError(f"Unexpected API payload: result={payload.get('result')}")
            return payload
        except Exception as e:
            last_error = e
    raise RuntimeError(f"Failed to fetch exchange rates from {API_URL} after {max_attempts} attempts: {last_error}")


@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.exchange_rate_api",
    comment="Live currency exchange rates to USD from open.er-api.com (snapshot, refreshed each pipeline run)",
    partition_cols=["_ingestion_date"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("valid_rate", "EXCHANGERATE IS NOT NULL AND EXCHANGERATE > 0")
@dp.expect("usd_target_currency", "TOCURRENCYCODE = 'USD'")
@dp.expect("liveapi_rate_type", "EXCHANGERATETYPEID = 'LiveAPI'")
@dp.expect("source_currency_present", "FROMCURRENCYCODE IS NOT NULL AND LENGTH(FROMCURRENCYCODE) = 3")
@dp.expect("quote_timestamp_present", "RATE_QUOTE_TIMESTAMP IS NOT NULL")

def exchange_rate_api():
    """
    Fetches the latest live exchange rates and lands them in bronze.

    Column naming follows the D365 ExchangeRate conventions so downstream
    datasets can consume either source interchangeably:
    - EXCHANGERATETYPEID: always 'LiveAPI'
    - FROMCURRENCYCODE: the currency the rate converts from
    - TOCURRENCYCODE: always 'USD'
    - EXCHANGERATE: units of FROM currency per 1 USD
    - VALIDFROM: date the quote was last updated by the provider
    """
    payload = fetch_latest_rates()

    quote_timestamp = datetime.fromtimestamp(
        payload["time_last_update_unix"], tz=timezone.utc
    )

    schema = StructType([
        StructField("EXCHANGERATETYPEID", StringType(), False),
        StructField("FROMCURRENCYCODE", StringType(), False),
        StructField("TOCURRENCYCODE", StringType(), False),
        StructField("EXCHANGERATE", DoubleType(), False),
        StructField("VALIDFROM", DateType(), False),
        StructField("RATE_QUOTE_TIMESTAMP", TimestampType(), False),
    ])

    rows = [
        (RATE_TYPE, currency_code, BASE_CURRENCY, float(rate),
         quote_timestamp.date(), quote_timestamp)
        for currency_code, rate in payload["rates"].items()
    ]

    df = spark.createDataFrame(rows, schema)

    # Audit columns (same convention as the other bronze datasets)
    return (
        df
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_ingestion_date", F.current_date())
        .withColumn("_source_system", F.lit("open_er_api"))
    )