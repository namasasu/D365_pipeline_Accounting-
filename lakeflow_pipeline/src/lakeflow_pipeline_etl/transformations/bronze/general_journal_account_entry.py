"""
Bronze Layer: General Journal Account Entry

Ingests General Ledger journal entries from D365 F&O via BYOD.
This table contains individual GL line items for financial transactions.

Source: GeneralJournalAccountEntry table in BYOD Azure SQL Database
Target: solarafrica_finance.bronze_raw.general_journal_account_entry
"""

from pyspark import pipelines as dp
from transformations.bronze._config import (
    CATALOG_NAME, BRONZE_SCHEMA, read_from_byod, add_audit_columns
)

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.general_journal_account_entry",
    comment="Raw General Ledger journal entries from D365 F&O (via BYOD)",
    partition_cols=["_ingestion_date"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("journal_number_present", "JOURNALNUM IS NOT NULL AND TRIM(JOURNALNUM) != ''")
@dp.expect("main_account_present", "MAINACCOUNTID IS NOT NULL")
@dp.expect("accounting_amount_present", "ACCOUNTINGCURRENCYAMOUNT IS NOT NULL")
@dp.expect("transaction_currency_present", "TRANSACTIONCURRENCYCODE IS NOT NULL AND LENGTH(TRANSACTIONCURRENCYCODE) = 3")
@dp.expect("line_number_present", "LINENUMBER IS NOT NULL")

def general_journal_account_entry():
    """
    Ingests GL journal entries with incremental load based on MODIFIEDDATETIME.
    
    Key Fields:
    - JOURNALNUMBER: Journal entry identifier
    - ACCOUNTINGDATE: Date for financial reporting
    - POSTINGDATE: Date transaction was posted
    - MAINACCOUNT: Main account number from chart of accounts
    - ACCOUNTINGCURRENCYAMOUNT: Transaction amount in accounting currency
    - TRANSACTIONCURRENCYCODE: Currency of the transaction
    - LEDGERDIMENSION: Financial dimension identifier
    """
    # Read from BYOD with 30-day lookback for initial load
    df = read_from_byod(
        table_name="GeneralJournalAccountEntry",
        modified_date_column="MODIFIEDDATETIME",
        incremental=True,
        lookback_days=30
    )
    
    # Add audit metadata columns
    df = add_audit_columns(df)
    
    return df
