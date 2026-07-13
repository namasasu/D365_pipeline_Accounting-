# D365 F&O Data Pipeline - Gold Layer Documentation

## Overview

The gold layer implements business-ready aggregated metrics and KPIs for executive dashboards and Power BI reporting. It delivers on the critical business requirement: **daily financial actuals available by 06:00 AM** for executive briefings.

**Target Schema:** `solarafrica_finance.gold`  
**Pipeline ID:** `d9aad28c-9d7b-451a-ae34-ed22e95635b8`

---

## Business Objectives

### Critical SLA Requirements
* **Data Availability**: 06:00 AM daily for executive briefings starting at 07:00 AM
* **Data Completeness**: 100% of prior day transactions (T-1)
* **Data Accuracy**: 99.9% match with D365 source

### Stakeholder Deliverables

**CFO Office:**
* Accurate GL balances by account, cost center, and business unit
* Month-end close acceleration
* Financial statement generation (Balance Sheet, P&L)

**Project Management Office (PMO):**
* Real-time project cost tracking against budgets
* Cross-project resource utilization analysis
* Earned value management (EVM) metrics

**Sales & Revenue Operations:**
* Daily revenue recognition tracking
* Customer billing status and AR aging
* Revenue forecasting based on pipeline and actuals

---

## Gold Layer Architecture

```
Gold (Business Metrics)
├── Financial Statements
│   ├── trial_balance_monthly
│   ├── income_statement_monthly
│   └── balance_sheet_monthly
├── Project Analytics
│   ├── project_profitability_summary
│   └── project_performance_monthly
├── Revenue Analytics
│   ├── revenue_by_customer_monthly
│   └── ar_aging_summary
└── Executive KPIs
    └── financial_kpis_monthly
```

---

## Financial Statements

### 1. trial_balance_monthly
**File:** `transformations/gold/financial_statements/trial_balance_monthly.py`  
**Source:** `solarafrica_finance.silver.fact_general_ledger` + `dim_main_account`  
**Grain:** One row per main account per month

**Purpose:**
Foundation for financial statement generation and GL reconciliation. Monthly trial balance with debit/credit totals by account.

**Key Metrics:**
* `total_debits` - Sum of all debit entries
* `total_credits` - Sum of all credit entries
* `net_balance` - Debits minus credits
* `transaction_count` - Number of GL entries

**Features:**
* Account classification (Assets, Liabilities, Revenue, Expense, Equity)
* Financial statement mapping (Balance Sheet, P&L)
* Normal balance indicators (Debit/Credit)
* Partitioned by fiscal year and month

---

### 2. income_statement_monthly
**File:** `transformations/gold/financial_statements/income_statement_monthly.py`  
**Source:** `solarafrica_finance.gold.trial_balance_monthly`  
**Grain:** One row per legal entity per month

**Purpose:**
Monthly Profit & Loss statement with revenue, expenses, and profitability metrics. Supports executive financial reporting and period-over-period analysis.

**Key Metrics:**
* `total_revenue` - Sum of revenue accounts
* `cost_of_sales` - Direct costs of revenue generation
* `total_expenses` - Operating expenses
* `gross_profit` - Revenue - Cost of Sales
* `operating_income` - Gross Profit - Operating Expenses
* `net_income` - Total Revenue - Total Expenses
* `gross_margin_pct` - Gross profit as % of revenue
* `net_margin_pct` - Net income as % of revenue

**Period-over-Period Analysis:**
* `revenue_growth_mom` - Month-over-month revenue change %
* `net_income_growth_mom` - Month-over-month net income change %

---

### 3. balance_sheet_monthly
**File:** `transformations/gold/financial_statements/balance_sheet_monthly.py`  
**Source:** `solarafrica_finance.gold.trial_balance_monthly`  
**Grain:** One row per legal entity per month

**Purpose:**
Monthly balance sheet with assets, liabilities, and equity. Provides point-in-time financial position and solvency analysis.

**Key Metrics:**
* `total_assets` - Sum of all asset accounts
* `total_liabilities` - Sum of all liability accounts
* `total_equity` - Sum of all equity accounts
* `net_assets` - Assets - Liabilities (should equal equity)

**Financial Ratios:**
* `debt_to_equity_ratio` - Liabilities / Equity
* `equity_ratio` - Equity / Assets * 100
* `debt_ratio` - Liabilities / Assets * 100

**Period-over-Period Analysis:**
* `assets_change_mom` - Month-over-month asset change %
* `liabilities_change_mom` - Month-over-month liability change %
* `equity_change_mom` - Month-over-month equity change %

**Data Quality:**
* `accounting_equation_variance` - Validates Assets = Liabilities + Equity

---

## Project Analytics

### 4. project_profitability_summary
**File:** `transformations/gold/project_analytics/project_profitability_summary.py`  
**Source:** `solarafrica_finance.silver.fact_project_transactions` + `dim_project`  
**Grain:** One row per project (lifetime aggregation)

**Purpose:**
Project-level profitability analysis with revenue, costs, and gross margin. Enables PMO to track project financial performance and identify underperforming projects.

**Key Metrics:**
* `total_revenue` - Lifetime project revenue
* `total_cost` - Lifetime project costs
* `gross_margin` - Revenue - Cost
* `margin_percentage` - (Margin / Revenue) * 100
* `project_duration_days` - Days from first to last transaction
* `avg_daily_revenue` - Average revenue per day
* `avg_daily_cost` - Average cost per day

**Classifications:**
* `profitability_tier` - High (30%+), Medium (15-30%), Low (0-15%), Unprofitable (<0%)
* `project_health` - Healthy, At Risk, Critical, Completed

---

### 5. project_performance_monthly
**File:** `transformations/gold/project_analytics/project_performance_monthly.py`  
**Source:** `solarafrica_finance.silver.fact_project_transactions` + `dim_project`  
**Grain:** One row per project per month

**Purpose:**
Monthly project performance with revenue, costs, and trends. Supports PMO dashboards for tracking project financial health over time.

**Monthly Metrics:**
* `monthly_revenue` - Revenue for the month
* `monthly_cost` - Costs for the month
* `monthly_margin` - Monthly gross margin
* `monthly_margin_pct` - Monthly margin percentage

**Cumulative Metrics:**
* `cumulative_revenue` - Running total revenue
* `cumulative_cost` - Running total cost
* `cumulative_margin` - Running total margin

**Growth Metrics:**
* `revenue_growth_mom` - Month-over-month revenue change %
* `cost_growth_mom` - Month-over-month cost change %
* `margin_growth_mom` - Month-over-month margin change %
* `performance_indicator` - Improving, Declining, Stable

---

## Revenue Analytics

### 6. revenue_by_customer_monthly
**File:** `transformations/gold/revenue_analytics/revenue_by_customer_monthly.py`  
**Source:** `solarafrica_finance.silver.fact_customer_invoices` + `dim_customer`  
**Grain:** One row per customer per month

**Purpose:**
Monthly revenue analysis by customer with trends and concentration metrics. Supports sales operations and revenue forecasting.

**Key Metrics:**
* `monthly_revenue` - Total invoiced amount for the month
* `invoice_count` - Number of invoices issued
* `avg_invoice_amount` - Average invoice size
* `revenue_concentration_pct` - Customer revenue as % of total monthly revenue
* `customer_rank` - Rank by revenue within the month (1 = highest)

**Cumulative Metrics:**
* `cumulative_revenue` - Running total revenue
* `cumulative_invoice_count` - Running total invoice count

**Growth Metrics:**
* `revenue_growth_mom` - Month-over-month revenue change %

**Classifications:**
* `customer_tier` - Top 10, Key Account, Mid-tier, Small
* `growth_indicator` - High Growth, Growing, Flat, Declining

---

### 7. ar_aging_summary
**File:** `transformations/gold/revenue_analytics/ar_aging_summary.py`  
**Source:** `solarafrica_finance.silver.fact_customer_invoices` + `dim_customer`  
**Grain:** One row per customer (current snapshot)

**Purpose:**
AR aging analysis with current, overdue, and aging bucket breakdowns. Critical for cash flow management and credit risk monitoring.

**Aging Buckets:**
* `current_amount` - Not yet due (due_date >= today)
* `overdue_0_30` - 0-30 days past due
* `overdue_31_60` - 31-60 days past due
* `overdue_61_90` - 61-90 days past due
* `overdue_90_plus` - More than 90 days past due

**Key Metrics:**
* `total_outstanding` - Total AR balance
* `total_overdue` - Total overdue amount
* `overdue_percentage` - Overdue as % of total
* `weighted_avg_days_outstanding` - Weighted average DSO
* `max_days_overdue` - Oldest overdue invoice

**Risk Classification:**
* `credit_risk_category` - High Risk, Medium Risk, Low Risk, Watch List, Current
* `collection_priority` - Urgent, High, Medium, Low

---

## Executive KPIs

### 8. financial_kpis_monthly
**File:** `transformations/gold/kpis/financial_kpis_monthly.py`  
**Sources:**
* `income_statement_monthly`
* `balance_sheet_monthly`
* `fact_project_transactions`
* `ar_aging_summary`

**Grain:** One row per legal entity per month

**Purpose:**
Comprehensive executive KPI dashboard combining all financial metrics. Single source of truth for monthly financial performance tracking. **Critical for 06:00 AM executive briefings.**

**KPI Categories:**

**1. Income Statement KPIs:**
* Total Revenue, Cost of Sales, Total Expenses
* Gross Profit, Operating Income, Net Income
* Margin percentages and MoM growth

**2. Balance Sheet KPIs:**
* Total Assets, Liabilities, Equity
* Debt-to-Equity Ratio, Equity Ratio
* Period-over-period changes

**3. Project KPIs:**
* Active Projects Count
* Project Revenue, Costs, Margin
* Project Margin Percentage

**4. Accounts Receivable KPIs:**
* Total AR Balance, Total AR Overdue
* AR Overdue Percentage
* Average Days Outstanding
* High Risk Customer Count

**5. Calculated Financial Ratios:**
* `return_on_assets_pct` - ROA = (Net Income / Assets) * 100
* `return_on_equity_pct` - ROE = (Net Income / Equity) * 100
* `revenue_per_project` - Average revenue per active project
* `ar_turnover_ratio` - Revenue / AR Balance

**6. Health Indicators:**
* `profitability_health` - Excellent, Good, Fair, Poor, Loss
* `liquidity_health` - Strong, Adequate, Moderate, Weak
* `ar_health` - Excellent, Good, Fair, Poor
* `executive_attention_required` - Boolean flag for critical issues

---

## Data Quality & Governance

### Partitioning Strategy
* **Financial Statements**: Partitioned by `fiscal_year`, `fiscal_month` for query performance
* **Project Analytics**: Partitioned by `fiscal_year`, `fiscal_month`
* **Revenue Analytics**: Partitioned by `fiscal_year`, `fiscal_month`
* **Executive KPIs**: Partitioned by `fiscal_year`

### Delta Lake Features
* **Change Data Feed**: Enabled for all tables to support downstream consumption
* **Auto Optimize**: Write and compact optimizations enabled
* **Auto Compact**: Enabled for all tables

### Refresh Cadence
* **Daily**: All gold tables refresh nightly to meet 06:00 AM SLA
* **Incremental**: Based on silver layer updates (T-1)
* **Full Refresh**: Monthly for complete recalculation

---

## Power BI Integration

### Executive Dashboard Views

**1. Financial Performance Dashboard:**
* Source: `financial_kpis_monthly`
* Visualizations: Revenue trends, Profitability metrics, MoM variance
* Refresh: Daily at 05:30 AM
* Target: CFO Office, Executive Leadership

**2. Project Portfolio Dashboard:**
* Sources: `project_profitability_summary`, `project_performance_monthly`
* Visualizations: Project health, Margin analysis, Resource utilization
* Refresh: Daily at 05:30 AM
* Target: PMO, Project Managers

**3. Revenue & Collections Dashboard:**
* Sources: `revenue_by_customer_monthly`, `ar_aging_summary`
* Visualizations: Customer revenue trends, AR aging, Collection priorities
* Refresh: Daily at 05:30 AM
* Target: Sales Operations, Finance

---

## Query Examples

### Executive Morning Briefing Query
```sql
-- Latest month KPIs for executive briefing
SELECT 
  fiscal_year,
  fiscal_month,
  total_revenue,
  net_income,
  net_margin_pct,
  revenue_growth_mom,
  active_projects_count,
  project_margin_pct,
  total_ar_balance,
  ar_overdue_pct,
  profitability_health,
  liquidity_health,
  ar_health,
  executive_attention_required
FROM solarafrica_finance.gold.financial_kpis_monthly
WHERE period_key = (SELECT MAX(period_key) FROM solarafrica_finance.gold.financial_kpis_monthly)
```

### Project Profitability Analysis
```sql
-- Top 10 most profitable projects
SELECT 
  project_name,
  customer_id,
  total_revenue,
  total_cost,
  gross_margin,
  margin_percentage,
  profitability_tier,
  project_health
FROM solarafrica_finance.gold.project_profitability_summary
WHERE is_active = TRUE
ORDER BY margin_percentage DESC
LIMIT 10
```

### AR Aging High Risk Customers
```sql
-- High risk customers requiring urgent collection
SELECT 
  customer_name,
  total_outstanding,
  total_overdue,
  overdue_90_plus,
  weighted_avg_days_outstanding,
  credit_risk_category,
  collection_priority
FROM solarafrica_finance.gold.ar_aging_summary
WHERE collection_priority IN ('Urgent', 'High')
ORDER BY overdue_90_plus DESC
```

---

## Pipeline Execution

### Refresh Gold Layer Only
```python
# Selective refresh for gold layer only
startPipelineUpdate(
    fullRefresh=False,
    refreshSelectionByPath=[
        "/transformations/gold/"
    ]
)
```

### Full Pipeline Refresh
```python
# Full pipeline refresh (bronze → silver → gold)
startPipelineUpdate(fullRefresh=False)
```

---

## Monitoring & Alerting

### Data Freshness Check
```sql
-- Verify gold layer is up-to-date for morning briefing
SELECT 
  'financial_kpis_monthly' AS table_name,
  MAX(period_key) AS latest_period,
  CASE 
    WHEN MAX(period_key) >= DATE_FORMAT(CURRENT_DATE - INTERVAL 1 DAY, 'yyyyMM') 
    THEN 'ON TIME' 
    ELSE 'DELAYED' 
  END AS sla_status
FROM solarafrica_finance.gold.financial_kpis_monthly
```

### Data Quality Check
```sql
-- Validate accounting equation in balance sheet
SELECT 
  fiscal_year,
  fiscal_month,
  accounting_equation_variance,
  CASE 
    WHEN ABS(accounting_equation_variance) < 0.01 THEN 'PASS'
    ELSE 'FAIL'
  END AS quality_check
FROM solarafrica_finance.gold.balance_sheet_monthly
WHERE period_key = (SELECT MAX(period_key) FROM solarafrica_finance.gold.balance_sheet_monthly)
```

---

## Contact & Support

**Pipeline Owner:** Data Engineering Team  
**Business Sponsor:** CFO Office  
**Last Updated:** July 1, 2026  
**Version:** 1.0

**SLA Commitment:** Daily financial actuals available by 06:00 AM for executive briefings
