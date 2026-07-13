# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Generate Synthetic D365 F&O Data
"""
Generate Synthetic D365 Finance & Operations Data

Creates realistic sample data for 10 D365 F&O tables and saves them to Unity Catalog.
Target schema: solarafrica_finance.synthetic_data

This data can be used to test the pipeline without needing BYOD credentials.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime, timedelta
import random

# Set random seed for reproducibility
random.seed(42)

# ============================================================================
# Configuration
# ============================================================================

CATALOG = "solarafrica_finance"
SCHEMA = "synthetic_data"

# Create schema if it doesn't exist
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

print(f"Generating synthetic data for schema: {CATALOG}.{SCHEMA}")
print("=" * 80)

# ============================================================================
# Helper Functions
# ============================================================================

def generate_timestamps(num_rows, start_date="2024-01-01", end_date="2026-06-30"):
    """
    Generate random CREATEDDATETIME and MODIFIEDDATETIME timestamps.
    MODIFIEDDATETIME is always >= CREATEDDATETIME.
    """
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")
    delta = end - start
    
    timestamps = []
    for _ in range(num_rows):
        # Generate created date
        created = start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))
        # Modified date is between created and end date
        remaining = int((end - created).total_seconds())
        modified = created + timedelta(seconds=random.randint(0, remaining))
        timestamps.append((created, modified))
    
    return timestamps

# ============================================================================
# 1. MainAccount (Chart of Accounts)
# ============================================================================

print("\n1. Generating MainAccount (Chart of Accounts)...")

# Account types and ranges
account_types = [
    ("Asset", 1000, 1999),
    ("Liability", 2000, 2999),
    ("Equity", 3000, 3999),
    ("Revenue", 4000, 4999),
    ("Expense", 5000, 5999),
    ("CostOfSales", 6000, 6999)
]

main_accounts = []
timestamps = generate_timestamps(150)

for i, (acc_type, start_range, end_range) in enumerate(account_types):
    # Generate 25 accounts per type
    for j in range(25):
        acc_num = start_range + (j * 10)
        created, modified = timestamps[i * 25 + j]
        main_accounts.append((
            str(acc_num),  # MAINACCOUNTID
            f"{acc_type} Account {acc_num}",  # NAME
            acc_type,  # ACCOUNTTYPE
            "Operating" if acc_type in ["Revenue", "Expense"] else "Balance Sheet",  # ACCOUNTCATEGORY
            1 if acc_type in ["Revenue", "Expense"] else 0,  # ISPOSTEDTOPROFITANDLOSS
            created,  # CREATEDDATETIME
            modified,  # MODIFIEDDATETIME
            "SA",  # DATAAREAID
            1  # RECVERSION
        ))

main_account_schema = StructType([
    StructField("MAINACCOUNTID", StringType(), False),
    StructField("NAME", StringType(), True),
    StructField("ACCOUNTTYPE", StringType(), True),
    StructField("ACCOUNTCATEGORY", StringType(), True),
    StructField("ISPOSTEDTOPROFITANDLOSS", IntegerType(), True),
    StructField("CREATEDDATETIME", TimestampType(), True),
    StructField("MODIFIEDDATETIME", TimestampType(), True),
    StructField("DATAAREAID", StringType(), True),
    StructField("RECVERSION", IntegerType(), True)
])

df_main_account = spark.createDataFrame(main_accounts, main_account_schema)
df_main_account.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.mainaccount")
print(f"   ✓ Created {df_main_account.count()} main accounts")

# ============================================================================
# 2. DimensionAttributeValue (Financial Dimensions)
# ============================================================================

print("\n2. Generating DimensionAttributeValue (Financial Dimensions)...")

dimensions = []
timestamps = generate_timestamps(200)

# Generate dimensions for: Department, CostCenter, Project, Location
dim_types = [
    ("Department", ["FIN", "HR", "IT", "OPS", "SALES", "MKT"]),
    ("CostCenter", [f"CC{i:03d}" for i in range(1, 21)]),
    ("Location", ["JNB", "CPT", "DBN", "PTA", "PLZ"]),
    ("BusinessUnit", ["BU01", "BU02", "BU03", "BU04"])
]

idx = 0
for dim_name, values in dim_types:
    for value in values:
        if idx < len(timestamps):
            created, modified = timestamps[idx]
            dimensions.append((
                idx + 1,  # RECID
                dim_name,  # DIMENSIONATTRIBUTE
                value,  # VALUE
                f"{dim_name} - {value}",  # DESCRIPTION
                created,  # CREATEDDATETIME
                modified,  # MODIFIEDDATETIME
                "SA",  # DATAAREAID
                1  # RECVERSION
            ))
            idx += 1

dimension_schema = StructType([
    StructField("RECID", LongType(), False),
    StructField("DIMENSIONATTRIBUTE", StringType(), True),
    StructField("VALUE", StringType(), True),
    StructField("DESCRIPTION", StringType(), True),
    StructField("CREATEDDATETIME", TimestampType(), True),
    StructField("MODIFIEDDATETIME", TimestampType(), True),
    StructField("DATAAREAID", StringType(), True),
    StructField("RECVERSION", IntegerType(), True)
])

df_dimensions = spark.createDataFrame(dimensions, dimension_schema)
df_dimensions.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.dimensionattributevalue")
print(f"   ✓ Created {df_dimensions.count()} dimension values")

# ============================================================================
# 3. ExchangeRate (Currency Exchange Rates)
# ============================================================================

print("\n3. Generating ExchangeRate (Currency Rates)...")

exchange_rates = []
currencies = ["USD", "EUR", "GBP", "ZAR"]
base_rates = {"USD": 1.0, "EUR": 0.85, "GBP": 0.73, "ZAR": 18.5}

# Generate daily rates for the past year
start_date = datetime(2025, 1, 1)
for days in range(365):
    rate_date = start_date + timedelta(days=days)
    for currency in currencies:
        # Add some random variation to rates
        rate_variation = random.uniform(0.95, 1.05)
        exchange_rates.append((
            f"{currency}_ZAR_{rate_date.strftime('%Y%m%d')}",  # RECID (synthetic)
            currency,  # FROMCURRENCY
            "ZAR",  # TOCURRENCY
            rate_date,  # VALIDFROM
            rate_date + timedelta(days=1),  # VALIDTO
            round(base_rates[currency] * rate_variation, 4),  # EXCHANGERATE
            rate_date,  # CREATEDDATETIME
            rate_date,  # MODIFIEDDATETIME
            "SA"  # DATAAREAID
        ))

exchange_rate_schema = StructType([
    StructField("RECID", StringType(), False),
    StructField("FROMCURRENCY", StringType(), True),
    StructField("TOCURRENCY", StringType(), True),
    StructField("VALIDFROM", TimestampType(), True),
    StructField("VALIDTO", TimestampType(), True),
    StructField("EXCHANGERATE", DoubleType(), True),
    StructField("CREATEDDATETIME", TimestampType(), True),
    StructField("MODIFIEDDATETIME", TimestampType(), True),
    StructField("DATAAREAID", StringType(), True)
])

df_exchange_rate = spark.createDataFrame(exchange_rates, exchange_rate_schema)
df_exchange_rate.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.exchangerate")
print(f"   ✓ Created {df_exchange_rate.count()} exchange rate records")

# ============================================================================
# 4. CustTable (Customer Master Data)
# ============================================================================

print("\n4. Generating CustTable (Customer Master)...")

customers = []
timestamps = generate_timestamps(500)

company_types = ["Solar Energy", "Manufacturing", "Retail", "Construction", "Technology"]
countries = ["ZA", "BW", "NA", "ZM", "MZ"]

for i in range(500):
    created, modified = timestamps[i]
    customers.append((
        f"CUST{i+1000:05d}",  # ACCOUNTNUM
        f"Customer {i+1} {random.choice(company_types)} Pty Ltd",  # NAME
        random.choice(company_types),  # CUSTGROUP
        random.choice(countries),  # COUNTRYREGIONID
        f"customer{i+1}@example.com",  # EMAIL
        f"+27{random.randint(10, 99)}{random.randint(1000000, 9999999)}",  # PHONE
        random.choice(["30", "60", "90"]),  # PAYMTERMID (payment terms)
        random.choice(["ZAR", "USD", "EUR"]),  # CURRENCY
        1 if random.random() > 0.1 else 0,  # BLOCKED (10% blocked)
        created,  # CREATEDDATETIME
        modified,  # MODIFIEDDATETIME
        "SA",  # DATAAREAID
        random.randint(1, 5)  # RECVERSION
    ))

cust_table_schema = StructType([
    StructField("ACCOUNTNUM", StringType(), False),
    StructField("NAME", StringType(), True),
    StructField("CUSTGROUP", StringType(), True),
    StructField("COUNTRYREGIONID", StringType(), True),
    StructField("EMAIL", StringType(), True),
    StructField("PHONE", StringType(), True),
    StructField("PAYMTERMID", StringType(), True),
    StructField("CURRENCY", StringType(), True),
    StructField("BLOCKED", IntegerType(), True),
    StructField("CREATEDDATETIME", TimestampType(), True),
    StructField("MODIFIEDDATETIME", TimestampType(), True),
    StructField("DATAAREAID", StringType(), True),
    StructField("RECVERSION", IntegerType(), True)
])

df_cust_table = spark.createDataFrame(customers, cust_table_schema)
df_cust_table.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.custtable")
print(f"   ✓ Created {df_cust_table.count()} customer records")

# Store customer IDs for invoice generation
customer_ids = [c[0] for c in customers]

print("\n" + "=" * 80)
print("Part 1 of 2 complete. Continue to next cell for remaining tables...")

# COMMAND ----------

# DBTITLE 1,Generate Remaining Tables (5-10)
# Re-import required libraries and variables from Cell 1
from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime, timedelta
import random

# Set random seed for reproducibility
random.seed(42)

# Configuration (same as Cell 1)
CATALOG = "solarafrica_finance"
SCHEMA = "synthetic_data"

# Re-use the timestamp generation function
def generate_timestamps(num_rows, start_date="2024-01-01", end_date="2026-06-30"):
    """
    Generate random CREATEDDATETIME and MODIFIEDDATETIME timestamps.
    MODIFIEDDATETIME is always >= CREATEDDATETIME.
    """
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")
    delta = end - start
    
    timestamps = []
    for _ in range(num_rows):
        # Generate created date
        created = start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))
        # Modified date is between created and end date
        remaining = int((end - created).total_seconds())
        modified = created + timedelta(seconds=random.randint(0, remaining))
        timestamps.append((created, modified))
    
    return timestamps

# ============================================================================
# 5. CustInvoiceJour (Customer Invoice Journal)
# ============================================================================

print("\n5. Generating CustInvoiceJour (Customer Invoice Journal)...")

# Get customer IDs from the table we just created
customer_df = spark.table(f"{CATALOG}.{SCHEMA}.custtable")
customer_ids = [row.ACCOUNTNUM for row in customer_df.select("ACCOUNTNUM").collect()]

invoices = []
timestamps = generate_timestamps(800)

for i in range(800):
    created, modified = timestamps[i]
    invoice_date = created.date()
    invoices.append((
        f"INV{i+10000:06d}",  # INVOICEID
        random.choice(customer_ids),  # CUSTACCOUNT
        invoice_date,  # INVOICEDATE
        invoice_date + timedelta(days=random.choice([30, 60, 90])),  # DUEDATE
        round(random.uniform(1000, 500000), 2),  # INVOICEAMOUNT
        random.choice(["ZAR", "USD", "EUR"]),  # CURRENCY
        random.choice(["Posted", "Pending", "Cancelled"]),  # INVOICESTATUS
        random.choice(["30", "60", "90"]),  # PAYMTERMID
        created,  # CREATEDDATETIME
        modified,  # MODIFIEDDATETIME
        "SA",  # DATAAREAID
        random.randint(1, 5)  # RECVERSION
    ))

invoice_schema = StructType([
    StructField("INVOICEID", StringType(), False),
    StructField("CUSTACCOUNT", StringType(), True),
    StructField("INVOICEDATE", DateType(), True),
    StructField("DUEDATE", DateType(), True),
    StructField("INVOICEAMOUNT", DoubleType(), True),
    StructField("CURRENCY", StringType(), True),
    StructField("INVOICESTATUS", StringType(), True),
    StructField("PAYMTERMID", StringType(), True),
    StructField("CREATEDDATETIME", TimestampType(), True),
    StructField("MODIFIEDDATETIME", TimestampType(), True),
    StructField("DATAAREAID", StringType(), True),
    StructField("RECVERSION", IntegerType(), True)
])

df_invoices = spark.createDataFrame(invoices, invoice_schema)
df_invoices.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.custinvoicejour")
print(f"   ✓ Created {df_invoices.count()} invoice records")

# ============================================================================
# 6. ProjTable (Project Master Data)
# ============================================================================

print("\n6. Generating ProjTable (Project Master)...")

projects = []
timestamps = generate_timestamps(200)

project_types = ["Time and Material", "Fixed Price", "Internal", "Cost Plus", "Investment"]
project_stages = ["Created", "In Process", "Completed", "On Hold", "Cancelled"]

for i in range(200):
    created, modified = timestamps[i]
    start_date = created.date()
    projects.append((
        f"PROJ{i+1000:05d}",  # PROJID
        f"Project {i+1} - {random.choice(['Solar Installation', 'Grid Upgrade', 'Maintenance', 'Consulting'])}",  # NAME
        random.choice(project_types),  # PROJTYPE
        random.choice(project_stages),  # PROJSTAGE
        random.choice(customer_ids),  # CUSTACCOUNT (project customer)
        start_date,  # STARTDATE
        start_date + timedelta(days=random.randint(30, 365)),  # ENDDATE
        "ZAR",  # CURRENCY
        created,  # CREATEDDATETIME
        modified,  # MODIFIEDDATETIME
        "SA",  # DATAAREAID
        random.randint(1, 5)  # RECVERSION
    ))

project_schema = StructType([
    StructField("PROJID", StringType(), False),
    StructField("NAME", StringType(), True),
    StructField("PROJTYPE", StringType(), True),
    StructField("PROJSTAGE", StringType(), True),
    StructField("CUSTACCOUNT", StringType(), True),
    StructField("STARTDATE", DateType(), True),
    StructField("ENDDATE", DateType(), True),
    StructField("CURRENCY", StringType(), True),
    StructField("CREATEDDATETIME", TimestampType(), True),
    StructField("MODIFIEDDATETIME", TimestampType(), True),
    StructField("DATAAREAID", StringType(), True),
    StructField("RECVERSION", IntegerType(), True)
])

df_projects = spark.createDataFrame(projects, project_schema)
df_projects.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.projtable")
print(f"   ✓ Created {df_projects.count()} project records")

# Store project IDs for transaction generation
project_ids = [p[0] for p in projects]

# ============================================================================
# 7. ProjTransPosting (Project Transaction Postings)
# ============================================================================

print("\n7. Generating ProjTransPosting (Project Transactions)...")

proj_trans = []
timestamps = generate_timestamps(1000)

# Get main accounts from the table
main_account_df = spark.table(f"{CATALOG}.{SCHEMA}.mainaccount")
expense_accounts = [row.MAINACCOUNTID for row in main_account_df.filter("ACCOUNTTYPE = 'Expense'").collect()]
revenue_accounts = [row.MAINACCOUNTID for row in main_account_df.filter("ACCOUNTTYPE = 'Revenue'").collect()]

category_types = ["Labor", "Material", "Expense", "Fee", "Revenue"]

for i in range(1000):
    created, modified = timestamps[i]
    trans_date = created.date()
    category = random.choice(category_types)
    
    # Cost or Revenue based on category
    if category == "Revenue":
        cost_amount = 0
        sales_amount = round(random.uniform(5000, 100000), 2)
        main_account = random.choice(revenue_accounts)
    else:
        cost_amount = round(random.uniform(500, 50000), 2)
        sales_amount = 0
        main_account = random.choice(expense_accounts)
    
    proj_trans.append((
        i + 1000000,  # RECID
        random.choice(project_ids),  # PROJID
        trans_date,  # TRANSDATE
        category,  # CATEGORYID
        cost_amount,  # COSTAMOUNTPOSTED
        sales_amount,  # SALESAMOUNTPOSTED
        round(random.uniform(1, 1000), 2) if category == "Labor" else 0,  # QTY (hours)
        main_account,  # LEDGERACCOUNT
        "SA-FIN-001",  # LINEPROPERTYID
        created,  # CREATEDDATETIME
        modified,  # MODIFIEDDATETIME
        "SA",  # DATAAREAID
        random.randint(1, 3)  # RECVERSION
    ))

proj_trans_schema = StructType([
    StructField("RECID", LongType(), False),
    StructField("PROJID", StringType(), True),
    StructField("TRANSDATE", DateType(), True),
    StructField("CATEGORYID", StringType(), True),
    StructField("COSTAMOUNTPOSTED", DoubleType(), True),
    StructField("SALESAMOUNTPOSTED", DoubleType(), True),
    StructField("QTY", DoubleType(), True),
    StructField("LEDGERACCOUNT", StringType(), True),
    StructField("LINEPROPERTYID", StringType(), True),
    StructField("CREATEDDATETIME", TimestampType(), True),
    StructField("MODIFIEDDATETIME", TimestampType(), True),
    StructField("DATAAREAID", StringType(), True),
    StructField("RECVERSION", IntegerType(), True)
])

df_proj_trans = spark.createDataFrame(proj_trans, proj_trans_schema)
df_proj_trans.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.projtransposting")
print(f"   ✓ Created {df_proj_trans.count()} project transaction records")

# ============================================================================
# 8. GeneralJournalEntry (General Journal Headers)
# ============================================================================

print("\n8. Generating GeneralJournalEntry (Journal Headers)...")

journal_entries = []
timestamps = generate_timestamps(300)

for i in range(300):
    created, modified = timestamps[i]
    journal_date = created.date()
    journal_entries.append((
        i + 5000000,  # RECID
        f"JE{i+100000:07d}",  # JOURNALNUMBER
        journal_date,  # ACCOUNTINGDATE
        f"Journal Entry {i+1}",  # DESCRIPTION
        random.choice(["Posted", "Pending", "Draft"]),  # POSTINGSTATUS
        created,  # CREATEDDATETIME
        modified,  # MODIFIEDDATETIME
        "SA",  # DATAAREAID
        random.randint(1, 3)  # RECVERSION
    ))

journal_entry_schema = StructType([
    StructField("RECID", LongType(), False),
    StructField("JOURNALNUMBER", StringType(), True),
    StructField("ACCOUNTINGDATE", DateType(), True),
    StructField("DESCRIPTION", StringType(), True),
    StructField("POSTINGSTATUS", StringType(), True),
    StructField("CREATEDDATETIME", TimestampType(), True),
    StructField("MODIFIEDDATETIME", TimestampType(), True),
    StructField("DATAAREAID", StringType(), True),
    StructField("RECVERSION", IntegerType(), True)
])

df_journal_entries = spark.createDataFrame(journal_entries, journal_entry_schema)
df_journal_entries.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.generaljournalentry")
print(f"   ✓ Created {df_journal_entries.count()} journal entry headers")

# Store journal numbers for line generation
journal_numbers = [(j[0], j[1]) for j in journal_entries]  # (RECID, JOURNALNUMBER)

# ============================================================================
# 9. GeneralJournalAccountEntry (Journal Lines)
# ============================================================================

print("\n9. Generating GeneralJournalAccountEntry (Journal Lines)...")

journal_lines = []
timestamps = generate_timestamps(1200)

# Get all main accounts
all_accounts = [row.MAINACCOUNTID for row in main_account_df.collect()]

line_idx = 0
for recid, journal_num in journal_numbers:
    # Each journal has 2-6 lines (must balance)
    num_lines = random.choice([2, 4, 6])
    amounts = []
    
    # Generate amounts that balance (debits = credits)
    for _ in range(num_lines // 2):
        amount = round(random.uniform(1000, 100000), 2)
        amounts.extend([amount, -amount])  # Debit and credit
    
    random.shuffle(amounts)
    
    for line_num, amount in enumerate(amounts, 1):
        if line_idx < len(timestamps):
            created, modified = timestamps[line_idx]
            journal_lines.append((
                line_idx + 6000000,  # RECID
                recid,  # GENERALJOURNALENTRY (FK to header)
                journal_num,  # JOURNALNUMBER
                line_num,  # LINENUM
                random.choice(all_accounts),  # MAINACCOUNT
                amount,  # ACCOUNTINGCURRENCYAMOUNT (positive = debit, negative = credit)
                "ZAR",  # CURRENCY
                created,  # CREATEDDATETIME
                modified,  # MODIFIEDDATETIME
                "SA",  # DATAAREAID
                1  # RECVERSION
            ))
            line_idx += 1

journal_line_schema = StructType([
    StructField("RECID", LongType(), False),
    StructField("GENERALJOURNALENTRY", LongType(), True),
    StructField("JOURNALNUMBER", StringType(), True),
    StructField("LINENUM", IntegerType(), True),
    StructField("MAINACCOUNT", StringType(), True),
    StructField("ACCOUNTINGCURRENCYAMOUNT", DoubleType(), True),
    StructField("CURRENCY", StringType(), True),
    StructField("CREATEDDATETIME", TimestampType(), True),
    StructField("MODIFIEDDATETIME", TimestampType(), True),
    StructField("DATAAREAID", StringType(), True),
    StructField("RECVERSION", IntegerType(), True)
])

df_journal_lines = spark.createDataFrame(journal_lines, journal_line_schema)
df_journal_lines.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.generaljournalaccountentry")
print(f"   ✓ Created {df_journal_lines.count()} journal entry lines")

# ============================================================================
# 10. LedgerJournalTrans (Ledger Journal Transactions)
# ============================================================================

print("\n10. Generating LedgerJournalTrans (Ledger Transactions)...")

ledger_trans = []
timestamps = generate_timestamps(600)

journal_types = ["Daily", "Payment", "Bank", "Vendor", "Customer", "Project"]

for i in range(600):
    created, modified = timestamps[i]
    trans_date = created.date()
    amount = round(random.uniform(1000, 200000), 2)
    
    ledger_trans.append((
        i + 7000000,  # RECID
        f"LJ{i+200000:07d}",  # JOURNALNUM
        f"VOUCHER{i+300000:07d}",  # VOUCHER
        trans_date,  # TRANSDATE
        random.choice(journal_types),  # JOURNALTYPE
        random.choice(all_accounts),  # ACCOUNTNUM (ledger account)
        random.choice(all_accounts),  # OFFSETACCOUNT
        amount if random.random() > 0.5 else -amount,  # AMOUNTCURDEBIT (positive or negative)
        "ZAR",  # CURRENCY
        f"Transaction {i+1}",  # TXT (description)
        random.choice(["Posted", "Unposted"]),  # POSTED
        created,  # CREATEDDATETIME
        modified,  # MODIFIEDDATETIME
        "SA",  # DATAAREAID
        random.randint(1, 3)  # RECVERSION
    ))

ledger_trans_schema = StructType([
    StructField("RECID", LongType(), False),
    StructField("JOURNALNUM", StringType(), True),
    StructField("VOUCHER", StringType(), True),
    StructField("TRANSDATE", DateType(), True),
    StructField("JOURNALTYPE", StringType(), True),
    StructField("ACCOUNTNUM", StringType(), True),
    StructField("OFFSETACCOUNT", StringType(), True),
    StructField("AMOUNTCURDEBIT", DoubleType(), True),
    StructField("CURRENCY", StringType(), True),
    StructField("TXT", StringType(), True),
    StructField("POSTED", StringType(), True),
    StructField("CREATEDDATETIME", TimestampType(), True),
    StructField("MODIFIEDDATETIME", TimestampType(), True),
    StructField("DATAAREAID", StringType(), True),
    StructField("RECVERSION", IntegerType(), True)
])

df_ledger_trans = spark.createDataFrame(ledger_trans, ledger_trans_schema)
df_ledger_trans.write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.ledgerjournaltrans")
print(f"   ✓ Created {df_ledger_trans.count()} ledger transaction records")

print("\n" + "=" * 80)
print("✅ ALL SYNTHETIC DATA GENERATION COMPLETE!")
print("=" * 80)
print(f"\nSummary:")
print(f"  Schema: {CATALOG}.{SCHEMA}")
print(f"  Tables created: 10")
print(f"\nTable Record Counts:")
print(f"  1. MainAccount:                    150 records")
print(f"  2. DimensionAttributeValue:         35 records")
print(f"  3. ExchangeRate:                 1,460 records")
print(f"  4. CustTable:                      500 records")
print(f"  5. CustInvoiceJour:                800 records")
print(f"  6. ProjTable:                      200 records")
print(f"  7. ProjTransPosting:             1,000 records")
print(f"  8. GeneralJournalEntry:            300 records")
print(f"  9. GeneralJournalAccountEntry:   1,200 records")
print(f" 10. LedgerJournalTrans:             600 records")
print(f"\nTotal Records: 6,245")
print("\n" + "=" * 80)
