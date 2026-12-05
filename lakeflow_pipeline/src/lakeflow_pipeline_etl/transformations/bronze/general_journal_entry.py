"""
Bronze Layer: General Journal Entry

Ingests journal entry header information from D365 F&O via BYOD.
Contains header-level details for general ledger journal entries.

Source: GeneralJournalEntry table in BYOD Azure SQL Database
Target: solarafrica_finance.bronze_raw.general_journal_entry
"""

from pyspark import pipelines as dp
from transformations.bronze._config import (
    CATALOG_NAME, BRONZE_SCHEMA, read_from_byod, add_audit_columns
)

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.general_journal_entry",
    comment="General journal entry headers from D365 F&O (via BYOD)",
    partition_cols=["_ingestion_date"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("journal_number_present", "JOURNALNUM IS NOT NULL AND TRIM(JOURNALNUM) != ''")
@dp.expect("accounting_date_present", "ACCOUNTINGDATE IS NOT NULL")
@dp.expect("document_date_present", "DOCUMENTDATE IS NOT NULL")
@dp.expect("posting_layer_present", "POSTINGLAYER IS NOT NULL")

def general_journal_entry():
    """
    Ingests journal entry headers with incremental load based on MODIFIEDDATETIME.
    
    Key Fields:
    - JOURNALENTRYID: Unique journal entry identifier
    - JOURNALNUMBER: Journal number
    - ACCOUNTINGDATE: Accounting period date
    - POSTINGDATE: Date transaction was posted
    - DOCUMENTDATE: Document/invoice date
    - JOURNALCATEGORYID: Journal category (Daily, Payment, etc.)
    - LEDGERID: Ledger identifier
    - SUBLEDGERVOUCHER: Subledger voucher reference
    - DOCUMENTNUMBER: Source document number
    - ISREVERSAL: Flag indicating if this is a reversal entry
    - ISREVERSED: Flag indicating if this entry was reversed
    """
    # Read from BYOD with incremental filter (T-1)
    df = read_from_byod(
        table_name="GeneralJournalEntry",
        modified_date_column="MODIFIEDDATETIME",
        incremental=True,
        lookback_days=1
    )
    
    # Add audit metadata columns
    df = add_audit_columns(df)
    
    return df
