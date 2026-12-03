"""
Bronze Layer: Exchange Rate

Ingests currency exchange rates from D365 F&O via BYOD.
Critical for multi-currency financial reporting and currency conversion.

Source: ExchangeRate table in BYOD Azure SQL Database
Target: solarafrica_finance.bronze_raw.exchange_rate
"""

from pyspark import pipelines as dp
from transformations.bronze._config import (
    CATALOG_NAME, BRONZE_SCHEMA, read_from_byod, add_audit_columns
)

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.exchange_rate",
    comment="Currency exchange rates from D365 F&O (via BYOD)",
    partition_cols=["_ingestion_date"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def exchange_rate():
    """
    Ingests exchange rates with incremental load based on MODIFIEDDATETIME.
    Rates typically updated daily or more frequently.
    
    Key Fields:
    - EXCHANGERATETYPEID: Rate type (Budget, Average, Current)
    - FROMCURRENCYCODE: Source currency (e.g., ZAR)
    - TOCURRENCYCODE: Target currency (e.g., USD)
    - VALIDFROM: Rate effective start date
    - VALIDTO: Rate effective end date
    - EXCHANGERATE: The exchange rate value
    - EXCHANGERATECURRENCYPAIR: Currency pair identifier
    """
    # Read from BYOD with incremental filter (T-1)
    df = read_from_byod(
        table_name="ExchangeRate",
        modified_date_column="MODIFIEDDATETIME",
        incremental=True,
        lookback_days=1
    )
    
    # Add audit metadata columns
    df = add_audit_columns(df)
    
    return df
