# D365 F&O Data Pipeline - Silver Layer Documentation

## Overview

The silver layer implements cleaned, standardized, and business-logic-enriched data models from the bronze layer. It follows a dimensional modeling approach with Type 2 Slowly Changing Dimensions (SCD) for master data and fact tables for transactional data.

**Target Schema:** `solarafrica_finance.silver`  
**Pipeline ID:** `d9aad28c-9d7b-451a-ae34-ed22e95635b8`

---

## Architecture

### Medallion Architecture Flow
```
Bronze (Raw) → Silver (Clean & Standardized) → Gold (Aggregated)
```

### Silver Layer Components
* **Dimensions** - Type 2 SCD for master data with full history tracking
* **Facts** - Transactional data with business logic and denormalization

---

## Dimension Tables (Type 2 SCD)

All dimension tables implement Type 2 Slowly Changing Dimensions using Auto CDC flows. This tracks full history of changes with `__START_AT` and `__END_AT` timestamp columns.

### 1. dim_customer
**File:** `transformations/silver/dimensions/dim_customer.py`  
**Source:** `solarafrica_finance.bronze_raw.cust_table`  
**Business Key:** `customer_id` (ACCOUNTNUM)

**Features:**
* Type 2 SCD with history tracking for key attributes
* Standardized country codes and email addresses
* Customer status derivation (Active/Blocked)
* NULL update handling (preserves existing non-NULL values)

**Key Fields:**
* `customer_id` - Business key
* `customer_name`, `customer_group` - Core attributes
* `default_currency`, `country_code` - Financial/location attributes
* `email_address`, `phone_number` - Contact information
* `payment_terms_id` - Payment terms reference
* `is_blocked`, `customer_status` - Status flags
* `__START_AT`, `__END_AT` - SCD Type 2 validity range

**History Tracking:** Changes to name, group, currency, country, email, payment terms, blocked status

---

### 2. dim_project
**File:** `transformations/silver/dimensions/dim_project.py`  
**Source:** `solarafrica_finance.bronze_raw.proj_table`  
**Business Key:** `project_id` (PROJID)

**Features:**
* Type 2 SCD with history tracking
* Project status derivation from stage
* Duration calculations (planned days)
* Project categorization (Billable/Internal/Fixed Price)
* Active project indicator

**Key Fields:**
* `project_id` - Business key
* `project_name`, `project_type`, `project_stage` - Core attributes
* `customer_id` - Foreign key to customer
* `start_date`, `end_date` - Project timeline
* `project_currency` - Currency for project transactions
* `project_status` - Derived status (Active/Completed/Cancelled/Planning)
* `planned_duration_days` - Calculated duration
* `is_active` - Boolean flag for active projects
* `project_category` - Derived category
* `__START_AT`, `__END_AT` - SCD Type 2 validity range

**History Tracking:** Changes to name, type, stage, customer, dates, currency, status

---

### 3. dim_main_account
**File:** `transformations/silver/dimensions/dim_main_account.py`  
**Source:** `solarafrica_finance.bronze_raw.main_account`  
**Business Key:** `account_id` (MAINACCOUNTID)

**Features:**
* Type 2 SCD with history tracking
* Financial statement classification (Balance Sheet/Income Statement)
* Normal balance derivation (Debit/Credit)
* Account group categorization

**Key Fields:**
* `account_id` - Business key (Chart of Accounts)
* `account_name`, `account_type` - Core attributes
* `account_category` - D365 category
* `financial_statement_type` - Balance Sheet or Income Statement
* `normal_balance` - Debit or Credit nature
* `account_group` - Income/Expense/Assets/Liabilities/Equity
* `__START_AT`, `__END_AT` - SCD Type 2 validity range

**History Tracking:** Changes to name, type, category, statement type, balance nature

---

### 4. dim_dimension_attribute
**File:** `transformations/silver/dimensions/dim_dimension_attribute.py`  
**Source:** `solarafrica_finance.bronze_raw.dimension_attribute_value`  
**Business Key:** `dimension_attribute_id` (RECID)

**Features:**
* Type 2 SCD with history tracking
* Dimension categorization (Department/Cost Center/Project/Location)
* Standardized dimension values

**Key Fields:**
* `dimension_attribute_id` - Business key
* `dimension_attribute` - Attribute type
* `dimension_value` - Value code
* `dimension_description` - Human-readable description
* `attribute_category` - Derived category
* `value_std` - Trimmed/standardized value
* `__START_AT`, `__END_AT` - SCD Type 2 validity range

**History Tracking:** Changes to attribute, value, description, category

---

## Fact Tables (Materialized Views)

All fact tables are implemented as materialized views with:
* Partitioning by year and month for query performance
* Business logic and derived metrics
* Data quality expectations
* Audit trail columns

### 1. fact_project_transactions
**File:** `transformations/silver/facts/fact_project_transactions.py`  
**Source:** `solarafrica_finance.bronze_raw.proj_trans_posting`  
**Grain:** One row per project transaction

**Business Logic:**
* Gross margin calculation (sales - cost)
* Margin percentage calculation
* Transaction categorization (Labor/Material/Expense/Fee)
* Has_cost, has_revenue, has_quantity flags

**Key Measures:**
* `cost_amount` - Posted cost
* `sales_amount` - Posted revenue
* `quantity` - Transaction quantity (hours/units)
* `gross_margin` - Sales minus cost
* `margin_percentage` - Gross margin as % of sales

**Dimensions:**
* `transaction_date`, `transaction_year/month/quarter` - Time dimensions
* `project_id` - Foreign key to dim_project
* `account_id` - Account reference
* `category_id` - Transaction category
* `transaction_category` - Derived category

**Data Quality Expectations:**
* Valid transaction and project keys
* Non-negative costs and quantities
* At least one amount (cost or sales) present

**Partitioning:** `transaction_year`, `transaction_month`

---

### 2. fact_customer_invoices
**File:** `transformations/silver/facts/fact_customer_invoices.py`  
**Source:** `solarafrica_finance.bronze_raw.cust_invoice_jour`  
**Grain:** One row per customer invoice header

**Business Logic:**
* Payment term calculations (days between invoice and due date)
* Invoice aging (days since invoice date)
* Aging bucket classification (0-30, 31-60, 61-90, 90+ days)
* Overdue flag and days overdue calculation
* Invoice status derivation (Overdue/Outstanding/Unknown)

**Key Measures:**
* `invoice_amount` - Total invoice amount
* `payment_term_days` - Net payment terms
* `invoice_age_days` - Days since invoice
* `days_overdue` - Days past due date

**Dimensions:**
* `invoice_date`, `invoice_year/month/quarter` - Time dimensions
* `due_date` - Payment due date
* `customer_id` - Foreign key to dim_customer
* `invoice_status` - Derived status
* `aging_bucket` - Aging classification

**Data Quality Expectations:**
* Valid invoice and customer keys
* Positive invoice amounts
* Valid currency
* Logical due date (after invoice date)

**Partitioning:** `invoice_year`, `invoice_month`

---

### 3. fact_general_ledger
**File:** `transformations/silver/facts/fact_general_ledger.py`  
**Sources:** 
* `solarafrica_finance.bronze_raw.general_journal_entry` (header)
* `solarafrica_finance.bronze_raw.general_journal_account_entry` (lines)
**Grain:** One row per journal line

**Business Logic:**
* Debit/Credit split (positive amounts → debit, negative → credit)
* Net amount calculation
* Entry type classification (Debit/Credit/Zero)
* Is_debit and is_credit flags

**Key Measures:**
* `accounting_currency_amount` - Line amount in accounting currency
* `debit_amount` - Debit portion (positive amounts)
* `credit_amount` - Credit portion (absolute value of negative amounts)
* `net_amount` - Signed amount

**Dimensions:**
* `accounting_date`, `posting_year/month/quarter` - Time dimensions
* `journal_entry_id` - Header key
* `main_account_id` - Foreign key to dim_main_account
* `journal_number` - Journal identifier
* `entry_type` - Debit/Credit classification

**Data Quality Expectations:**
* Valid line, entry, and account keys
* Non-null accounting amount

**Partitioning:** `posting_year`, `posting_month`

---

### 4. fact_ledger_journal
**File:** `transformations/silver/facts/fact_ledger_journal.py`  
**Source:** `solarafrica_finance.bronze_raw.ledger_journal_trans`  
**Grain:** One row per ledger journal transaction line

**Business Logic:**
* Net amount calculation
* Entry type classification
* Offset account tracking
* Posted status flag

**Key Measures:**
* `amount_currency_debit` - Debit amount
* `net_amount` - Transaction amount

**Dimensions:**
* `transaction_date`, `transaction_year/month/quarter` - Time dimensions
* `voucher` - Transaction voucher
* `account_num` - Account reference
* `journal_number` - Journal identifier
* `journal_type` - Type of journal
* `offset_account` - Offsetting account

**Data Quality Expectations:**
* Valid transaction, voucher, and account keys
* Non-negative debit amounts
* At least one positive debit amount

**Partitioning:** `transaction_year`, `transaction_month`

---

## Data Quality Framework

### Dimension Tables
All dimensions use Auto CDC with:
* `ignore_null_updates=True` - Preserves existing non-NULL values
* `stored_as_scd_type=2` - Full history tracking
* Selective `track_history_column_list` - Only tracks important attributes

### Fact Tables
All facts implement expectations via decorators:
* **@dp.expect_or_drop** - Critical validations (keys, required fields)
* **@dp.expect** - Business rule monitoring (amounts, dates, consistency)

---

## Querying Type 2 SCD Tables

### Current State Only
```sql
SELECT * FROM solarafrica_finance.silver.dim_customer
WHERE __END_AT IS NULL
```

### Point-in-Time Lookup
```sql
SELECT * FROM solarafrica_finance.silver.dim_customer
WHERE __START_AT <= '2024-06-01'
  AND (__END_AT > '2024-06-01' OR __END_AT IS NULL)
```

### Temporal Join (Join facts to dimension version active at event time)
```sql
SELECT 
  f.invoice_id,
  f.invoice_amount,
  d.customer_name,
  d.customer_status
FROM solarafrica_finance.silver.fact_customer_invoices f
LEFT JOIN solarafrica_finance.silver.dim_customer d
  ON f.customer_id = d.customer_id
  AND f.invoice_date >= d.__START_AT
  AND (f.invoice_date < d.__END_AT OR d.__END_AT IS NULL)
```

---

## Technical Implementation

### Auto CDC Configuration
* **Streaming source preprocessing** - Uses `@dp.temporary_view()` for data transformation before CDC
* **Target creation** - `dp.create_streaming_table()` creates SCD targets
* **CDC flow** - `dp.create_auto_cdc_flow()` applies changes from streaming source
* **Sequence column** - Uses `modified_datetime` for ordering changes
* **History tracking** - Only specified columns trigger new versions

### Materialized View Configuration
* **Batch processing** - Uses `spark.read.table()` for batch reads
* **Partitioning** - Time-based partitioning (year, month) for performance
* **Delta optimizations** - Auto-optimize, auto-compact enabled
* **Change Data Feed** - Enabled for downstream consumption

---

## Pipeline Execution

### Dry Run (Validation)
```python
# Validates syntax and dependencies without materializing data
startPipelineDryRun()
```

### Full Pipeline Update
```python
# Materializes all datasets (bronze + silver)
startPipelineUpdate(fullRefresh=False)
```

### Selective Refresh (Silver Only)
```python
# Refresh only silver layer tables
startPipelineUpdate(
    fullRefresh=False,
    refreshSelectionByPath=[
        "/transformations/silver/dimensions/",
        "/transformations/silver/facts/"
    ]
)
```

---

## Next Steps

### Gold Layer (Future)
* Pre-aggregated business metrics
* KPI tables for dashboards
* Star schema optimized for BI tools
* Period-over-period calculations
* Rolling windows and trends

### Additional Enhancements
* Currency conversion (multi-currency support)
* Exchange rate integration
* Advanced financial metrics
* Budget vs. actual comparisons
* Cash flow analytics

---

## Maintenance

### Schema Evolution
* Bronze layer schemas are inferred by Auto Loader
* Silver layer schemas are explicit
* Add new columns without breaking existing queries
* Use `ignore_null_updates=True` to preserve data during migrations

### Performance Tuning
* Partitioning by time dimensions improves query performance
* Liquid clustering can be added for high-cardinality dimensions
* Z-ordering on frequently filtered columns
* Vacuum old versions periodically

### Monitoring
* Pipeline event logs track execution history
* Expectations provide data quality metrics
* Failed expectations are logged but don't fail the pipeline (except for `@dp.expect_or_drop`)

---

## Contact & Support

**Pipeline Owner:** Data Engineering Team  
**Last Updated:** June 30, 2026  
**Version:** 1.0
