"""
Bronze Layer: Ledger Journal Transactions

Ingests ledger journal transaction lines from D365 F&O via BYOD.
Contains detailed transaction-level data for journal entries.

Source: LedgerJournalTrans table in BYOD Azure SQL Database
Target: solarafrica_finance.bronze_raw.ledger_journal_trans
"""

from pyspark import pipelines as dp
from transformations.bronze._config import (
    CATALOG_NAME, BRONZE_SCHEMA, read_from_byod, add_audit_columns
)

@dp.materialized_view(
    name=f"{CATALOG_NAME}.{BRONZE_SCHEMA}.ledger_journal_trans",
    comment="Ledger journal transaction lines from D365 F&O (via BYOD)",
    partition_cols=["_ingestion_date"],
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
# Advisory data-quality checks (governance framework §6, Phase 1)
@dp.expect("journal_number_present", "JOURNALNUM IS NOT NULL AND TRIM(JOURNALNUM) != ''")
@dp.expect("account_present", "ACCOUNTNUM IS NOT NULL")
@dp.expect("currency_present", "CURRENCYCODE IS NOT NULL AND LENGTH(CURRENCYCODE) = 3")
@dp.expect("trans_date_present", "TRANSDATE IS NOT NULL")
@dp.expect("amounts_present", "AMOUNTCURDEBIT IS NOT NULL AND AMOUNTCURCREDIT IS NOT NULL")

def ledger_journal_trans():
    """
    Ingests journal transactions with incremental load based on MODIFIEDDATETIME.
    
    Key Fields:
    - JOURNALNUM: Journal number identifier
    - LINENUM: Line number within journal
    - ACCOUNTTYPE: Account type (Ledger, Customer, Vendor, Bank, etc.)
    - ACCOUNTDISPLAY: Account number
    - AMOUNTCURDEBIT: Debit amount in transaction currency
    - AMOUNTCURCREDIT: Credit amount in transaction currency
    - CURRENCYCODE: Transaction currency
    - TXT: Transaction description/memo
    - POSTINGLAYER: Posting layer (Current, Tax, Operations)
    - APPROVER: User who approved the transaction
    """
    # Read from BYOD with 30-day lookback for initial load
    df = read_from_byod(
        table_name="LedgerJournalTrans",
        modified_date_column="MODIFIEDDATETIME",
        incremental=True,
        lookback_days=30
    )
    
    # Add audit metadata columns
    df = add_audit_columns(df)
    
    return df
