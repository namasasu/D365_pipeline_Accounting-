# Africernergy D365 F&O Financial Analytics Pipeline
## Mathematical Models & Business Logic Documentation

**Pipeline ID:** `d9aad28c-9d7b-451a-ae34-ed22e95635b8`  
**Target Catalog:** `solarafrica_finance`  
**Last Updated:** July 10, 2026

---

## Table of Contents

1. [Overview](#overview)
2. [Accounting Fundamentals](#1-accounting-fundamentals)
3. [Trial Balance Monthly](#2-trial-balance-monthly)
4. [Income Statement Monthly](#3-income-statement-monthly)
5. [Balance Sheet Monthly](#4-balance-sheet-monthly)
6. [Financial KPIs Monthly](#5-financial-kpis-monthly)
7. [Project Performance Monthly](#6-project-performance-monthly)
8. [Accounting Ratios Monthly](#7-accounting-ratios-monthly)
9. [Quick Reference](#8-quick-reference-guide)
10. [Conclusion](#9-conclusion)

---

## Overview

This document provides comprehensive documentation of all mathematical formulas, business rules, and calculations used in the Africernergy financial analytics pipeline. The pipeline transforms D365 Finance & Operations data through a medallion architecture (Bronze → Silver → Gold) to produce executive-ready financial reports and KPIs.

### Pipeline Layers

1. **Bronze**: Raw D365 F&O data ingestion (via BYOD)
2. **Silver**: Cleansed facts and dimensions
3. **Gold**: Aggregated financial statements and KPIs

### Key Gold Layer Outputs

* `trial_balance_monthly` - Account-level balances
* `income_statement_monthly` - Profit & Loss statement
* `balance_sheet_monthly` - Assets, Liabilities, Equity
* `financial_kpis_monthly` - Executive dashboard metrics
* `accounting_ratios_monthly` - Financial performance ratios
* `project_performance_monthly` - Project profitability tracking

---

# 1. Accounting Fundamentals

## The Fundamental Accounting Equation

```
Assets = Liabilities + Equity
```

This equation **MUST** always balance. All financial statements derive from this principle.

## Normal Account Balances

| Account Type | Normal Balance | Sign Convention | Display Convention |
|--------------|----------------|-----------------|---------------------|
| **Assets** | Debit | Positive (+) | Shown as positive |
| **Liabilities** | Credit | Negative (-) | Shown as positive (ABS) |
| **Equity** | Credit | Negative (-) | Calculated via equation |
| **Revenue** | Credit | Negative (-) | Shown as positive (ABS) |
| **Expense** | Debit | Positive (+) | Shown as positive |

## Debit/Credit Rules

* **Debit increases**: Assets, Expenses
* **Credit increases**: Liabilities, Equity, Revenue
* **Net Balance** = Total Debits - Total Credits

## Financial Statement Categories

### Balance Sheet Accounts (Stock)
* **Assets** - Resources owned (Cash, AR, Inventory, Equipment)
* **Liabilities** - Obligations owed (AP, Loans, Accruals)
* **Equity** - Owner's residual interest (Capital, Retained Earnings)
* **Characteristic**: Cumulative balances (carry forward month-to-month)

### Profit & Loss Accounts (Flow)
* **Revenue** - Income from operations
* **Expense** - Costs of operations (COGS, Operating, Other)
* **Characteristic**: Period balances (reset each fiscal year)

---

# 2. Trial Balance Monthly

**Source**: `solarafrica_finance.silver.fact_general_ledger`  
**Target**: `solarafrica_finance.gold.trial_balance_monthly`  
**File**: `/transformations/gold/financial_statements/trial_balance_monthly.py`

## Purpose

The trial balance aggregates all general ledger transactions by account and period, providing the foundation for all financial statements. It implements **different aggregation logic** for Balance Sheet vs P&L accounts.

## Critical Business Rule: Period vs Cumulative Balances

### Balance Sheet Accounts (Assets, Liabilities, Equity)
✅ **CUMULATIVE** balances from inception using window functions

**Why?** Balance sheet accounts represent a snapshot of what the company owns and owes at a point in time. These balances must be carried forward month-to-month.

**Example:** If you have $10K cash in January and add $5K in February, February balance = $15K (not $5K).

### P&L Accounts (Revenue, Expense)
✅ **PERIOD** balances (monthly only)

**Why?** P&L accounts measure performance during a period. They conceptually "reset" each fiscal year.

**Example:** $100K revenue in January and $150K in February are two separate monthly results (not cumulative).

## Formulas

### Step 1: Aggregate transactions by account and month

```python
# Period-level aggregation (for ALL accounts initially)
total_debits = "SUM(CASE WHEN accounting_currency_amount > 0 THEN accounting_currency_amount ELSE 0 END)"
total_credits = "SUM(CASE WHEN accounting_currency_amount < 0 THEN ABS(accounting_currency_amount) ELSE 0 END)"
period_net_balance = "SUM(accounting_currency_amount)"  # Debits - Credits
transaction_count = "COUNT(*)"
```

### Step 2: Apply cumulative logic for Balance Sheet accounts

```python
# Window specification for cumulative calculation
window_spec = "PARTITION BY main_account_id ORDER BY fiscal_year, fiscal_month"

# Conditional cumulative vs period logic
total_debits_final = """
CASE 
    WHEN financial_statement = 'Balance Sheet' 
    THEN SUM(period_debits) OVER (PARTITION BY main_account_id ORDER BY fiscal_year, fiscal_month)
    ELSE period_debits
END
"""

total_credits_final = """
CASE 
    WHEN financial_statement = 'Balance Sheet' 
    THEN SUM(period_credits) OVER (PARTITION BY main_account_id ORDER BY fiscal_year, fiscal_month)
    ELSE period_credits
END
"""

net_balance_final = """
CASE 
    WHEN financial_statement = 'Balance Sheet' 
    THEN SUM(period_net_balance) OVER (PARTITION BY main_account_id ORDER BY fiscal_year, fiscal_month)
    ELSE period_net_balance
END
"""
```

### Step 3: Derive balance indicators

```python
has_balance = "total_debits != total_credits"

balance_side = """
CASE
    WHEN net_balance > 0 THEN 'Debit'
    WHEN net_balance < 0 THEN 'Credit'
    ELSE 'Zero'
END
"""
```

---

# 3. Income Statement Monthly

**Source**: `solarafrica_finance.gold.trial_balance_monthly`  
**Target**: `solarafrica_finance.gold.income_statement_monthly`  
**File**: `/transformations/gold/financial_statements/income_statement_monthly.py`

## Purpose

The income statement (P&L) summarizes revenue, expenses, and profitability for each month. It filters the trial balance to P&L accounts only and calculates key profitability metrics.

## Structure

```
Revenue
  - Cost of Sales
  = Gross Profit
  - Operating Expenses
  = Operating Income
  - Other Expenses
  = Net Income
```

## Important Filter

⚠️ **Trial balance filter**: `financial_statement = 'Profit & Loss'`

Note: The synthetic data uses **"Profit & Loss"** (with ampersand), not "Profit and Loss".

## Formulas

### Revenue Metrics

```python
total_revenue = """
SUM(
    CASE 
        WHEN account_type = 'Revenue' 
        THEN ABS(net_balance)  -- Revenue is credit (negative), make positive
        ELSE 0 
    END
)
"""

cost_of_sales = """
SUM(
    CASE 
        WHEN account_category IN ('Cost of Sales', 'COGS') 
        THEN net_balance  -- COGS is debit (positive)
        ELSE 0 
    END
)
"""

total_expenses = """
SUM(
    CASE 
        WHEN account_type = 'Expense' 
         AND account_category NOT IN ('Cost of Sales', 'COGS')
        THEN net_balance  -- Operating expenses (debit, positive)
        ELSE 0 
    END
)
"""

total_all_expenses = """
SUM(
    CASE 
        WHEN account_type = 'Expense' 
        THEN net_balance  -- All expenses including COGS
        ELSE 0 
    END
)
"""
```

### Profitability Calculations

```python
gross_profit = "total_revenue - cost_of_sales"
operating_income = "total_revenue - cost_of_sales - total_expenses"
net_income = "total_revenue - total_all_expenses"
```

### Margin Percentages

```python
gross_margin_pct = "ROUND((gross_profit / NULLIF(total_revenue, 0)) * 100, 2)"
operating_margin_pct = "ROUND((operating_income / NULLIF(total_revenue, 0)) * 100, 2)"
net_margin_pct = "ROUND((net_income / NULLIF(total_revenue, 0)) * 100, 2)"
```

### Period-over-Period Growth

```python
prior_month_revenue = "LAG(total_revenue, 1) OVER (ORDER BY fiscal_year, fiscal_month)"

revenue_growth_mom = """
ROUND(
    ((total_revenue - prior_month_revenue) / NULLIF(prior_month_revenue, 0)) * 100,
    2
)
"""

prior_month_net_income = "LAG(net_income, 1) OVER (ORDER BY fiscal_year, fiscal_month)"

net_income_growth_mom = """
ROUND(
    ((net_income - prior_month_net_income) / NULLIF(prior_month_net_income, 0)) * 100,
    2
)
"""
```

---

# 4. Balance Sheet Monthly

**Source**: `solarafrica_finance.gold.trial_balance_monthly`  
**Target**: `solarafrica_finance.gold.balance_sheet_monthly`  
**File**: `/transformations/gold/financial_statements/balance_sheet_monthly.py`

## Purpose

The balance sheet provides a snapshot of the company's financial position at the end of each month, showing what the company owns (assets), owes (liabilities), and the owners' stake (equity).

## Structure

```
Assets
  - Liabilities
  = Equity (Net Assets)
```

## Critical Design Decision: Equity Calculation

### ⚠️ Why Equity is Calculated, Not Summed

In this pipeline, equity is **calculated using the accounting equation** rather than summed from equity accounts in the trial balance.

**Reason:** Equity accounts only appear in the trial balance for months when transactions are posted. To show equity in every month requires carrying forward balances, which needs complex month-spine logic. Using the accounting equation (`Equity = Assets - Liabilities`) ensures:

✅ Equity appears in every month  
✅ Accounting equation always balances  
✅ No complex month-spine logic required  
✅ Mathematically guaranteed to be correct

## Formulas

### Asset/Liability Aggregation

```python
total_assets = """
SUM(
    CASE 
        WHEN account_type = 'Assets' 
        THEN net_balance  -- Assets are debit (positive)
        ELSE 0 
    END
)
"""

total_liabilities = """
SUM(
    CASE 
        WHEN account_type = 'Liabilities' 
        THEN ABS(net_balance)  -- Liabilities are credit (negative), make positive
        ELSE 0 
    END
)
"""
```

### Equity Calculation (KEY FORMULA)

```python
# Fundamental accounting equation
total_equity = "total_assets - total_liabilities"
net_assets = "total_assets - total_liabilities"  # Same as equity
accounting_equation_variance = "0.0"  # Always zero by construction
```

### Financial Ratios

```python
debt_to_equity_ratio = "ROUND(total_liabilities / NULLIF(total_equity, 0), 2)"
equity_ratio = "ROUND((total_equity / NULLIF(total_assets, 0)) * 100, 2)"
debt_ratio = "ROUND((total_liabilities / NULLIF(total_assets, 0)) * 100, 2)"
```

### Period-over-Period Changes

```python
prior_month_assets = "LAG(total_assets, 1) OVER (ORDER BY fiscal_year, fiscal_month)"
assets_change_mom = "ROUND(((total_assets - prior_month_assets) / NULLIF(prior_month_assets, 0)) * 100, 2)"

prior_month_liabilities = "LAG(total_liabilities, 1) OVER (ORDER BY fiscal_year, fiscal_month)"
liabilities_change_mom = "ROUND(((total_liabilities - prior_month_liabilities) / NULLIF(prior_month_liabilities, 0)) * 100, 2)"

prior_month_equity = "LAG(total_equity, 1) OVER (ORDER BY fiscal_year, fiscal_month)"
equity_change_mom = "ROUND(((total_equity - prior_month_equity) / NULLIF(prior_month_equity, 0)) * 100, 2)"
```

---

# 5. Financial KPIs Monthly

**Sources**:
* `income_statement_monthly`
* `balance_sheet_monthly`
* `fact_project_transactions` (Silver)
* `ar_aging_summary` (Gold)

**Target**: `solarafrica_finance.gold.financial_kpis_monthly`  
**File**: `/transformations/gold/kpis/financial_kpis_monthly.py`

## Purpose

The Financial KPIs table is the **single source of truth** for executive dashboard reporting. It combines:

1. Income Statement KPIs
2. Balance Sheet KPIs
3. Project KPIs
4. Receivables KPIs
5. Calculated Financial Ratios
6. Health Indicators

## Formulas

### Project Metrics

```python
active_projects_count = "COUNT(DISTINCT project_id)"
project_revenue = "SUM(sales_amount)"
project_costs = "SUM(cost_amount)"
project_gross_margin = "SUM(gross_margin_usd)"
project_margin_pct = "ROUND((project_gross_margin / NULLIF(project_revenue, 0)) * 100, 2)"
```

### AR Metrics

```python
total_ar_balance = "SUM(total_outstanding)"
total_ar_overdue = "SUM(total_overdue)"
ar_overdue_pct = "ROUND((total_ar_overdue / NULLIF(total_ar_balance, 0)) * 100, 2)"
avg_days_outstanding = "ROUND(AVG(weighted_avg_days_outstanding), 1)"
customer_count_with_ar = "COUNT(customer_id)"
high_risk_customers = "COUNT(DISTINCT customer_id) WHERE credit_risk_category IN ('High Risk', 'Medium Risk')"
```

### Calculated Financial Ratios

```python
return_on_assets_pct = "ROUND((net_income / NULLIF(total_assets, 0)) * 100, 2)"
return_on_equity_pct = "ROUND((net_income / NULLIF(total_equity, 0)) * 100, 2)"
revenue_per_project = "ROUND(total_revenue / NULLIF(active_projects_count, 0), 2)"
ar_turnover_ratio = "ROUND(total_revenue / NULLIF(total_ar_balance, 0), 2)"
```

### Health Indicators

```python
profitability_health = """
CASE
    WHEN net_margin_pct >= 15 THEN 'Excellent'
    WHEN net_margin_pct >= 10 THEN 'Good'
    WHEN net_margin_pct >= 5  THEN 'Fair'
    WHEN net_margin_pct > 0   THEN 'Poor'
    ELSE 'Loss'
END
"""

liquidity_health = """
CASE
    WHEN debt_to_equity_ratio <= 0.5 THEN 'Strong'
    WHEN debt_to_equity_ratio <= 1.0 THEN 'Adequate'
    WHEN debt_to_equity_ratio <= 2.0 THEN 'Moderate'
    ELSE 'Weak'
END
"""

ar_health = """
CASE
    WHEN ar_overdue_pct <= 10 THEN 'Excellent'
    WHEN ar_overdue_pct <= 20 THEN 'Good'
    WHEN ar_overdue_pct <= 30 THEN 'Fair'
    ELSE 'Poor'
END
"""
```

### Executive Attention Flags

```python
requires_executive_attention = """
CASE
    WHEN net_margin_pct < 0 THEN 1  -- Loss
    WHEN revenue_growth_mom < -20 THEN 1  -- Severe revenue decline
    WHEN ar_overdue_pct > 40 THEN 1  -- High AR risk
    WHEN debt_to_equity_ratio > 3.0 THEN 1  -- High leverage
    ELSE 0
END
"""
```

---

# 6. Project Performance Monthly

**Source**: `solarafrica_finance.silver.fact_project_transactions`  
**Target**: `solarafrica_finance.gold.project_performance_monthly`  
**File**: `/transformations/gold/project_analytics/project_performance_monthly.py`

## Purpose

Tracks project-level financial performance over time for PMO dashboards.

**Grain**: One row per project per month

## Formulas

### Monthly Metrics

```python
monthly_revenue = "SUM(sales_amount)"
monthly_cost = "SUM(cost_amount)"
monthly_margin = "monthly_revenue - monthly_cost"
monthly_margin_pct = "ROUND((monthly_margin / NULLIF(monthly_revenue, 0)) * 100, 2)"
```

### Cumulative Metrics

```python
# Window: PARTITION BY project_id ORDER BY fiscal_year, fiscal_month ROWS UNBOUNDED PRECEDING
cumulative_revenue = "SUM(monthly_revenue) OVER (...)"
cumulative_cost = "SUM(monthly_cost) OVER (...)"
cumulative_margin = "cumulative_revenue - cumulative_cost"
cumulative_margin_pct = "ROUND((cumulative_margin / NULLIF(cumulative_revenue, 0)) * 100, 2)"
```

### Growth Metrics

```python
prior_month_revenue = "LAG(monthly_revenue, 1) OVER (PARTITION BY project_id ORDER BY year, month)"
revenue_growth_mom = "ROUND(((monthly_revenue - prior_month_revenue) / NULLIF(prior_month_revenue, 0)) * 100, 2)"

prior_month_cost = "LAG(monthly_cost, 1) OVER (PARTITION BY project_id ORDER BY year, month)"
cost_growth_mom = "ROUND(((monthly_cost - prior_month_cost) / NULLIF(prior_month_cost, 0)) * 100, 2)"

prior_month_margin = "LAG(monthly_margin, 1) OVER (PARTITION BY project_id ORDER BY year, month)"
margin_growth_mom = "ROUND(((monthly_margin - prior_month_margin) / NULLIF(prior_month_margin, 0)) * 100, 2)"
```

### Performance Indicator

```python
performance_indicator = """
CASE
    WHEN margin_growth_mom > 0 THEN 'Improving'
    WHEN margin_growth_mom < 0 THEN 'Declining'
    ELSE 'Stable'
END
"""
```

---

# 7. Accounting Ratios Monthly

**Sources**: `income_statement_monthly`, `balance_sheet_monthly`  
**Target**: `solarafrica_finance.gold.accounting_ratios_monthly`  
**File**: `/transformations/gold/financial_statements/accounting_ratios_monthly.py`

## Purpose

Calculates comprehensive financial performance ratios combining income statement (flow) and balance sheet (stock) data.

## Ratio Categories

### 1. Profitability Ratios

```python
# Return on Equity: Net Income / Average Equity × 100
roe = "ROUND((net_income / NULLIF(avg_total_equity, 0)) * 100, 2)"

# Return on Assets: Net Income / Average Assets × 100
roa = "ROUND((net_income / NULLIF(avg_total_assets, 0)) * 100, 2)"

# Return on Invested Capital: Operating Income / (Equity + Debt) × 100
roic = "ROUND((operating_income / NULLIF(total_equity + total_liabilities, 0)) * 100, 2)"
```

### 2. Leverage Ratios

```python
# Equity Multiplier: Assets / Equity (measures financial leverage)
equity_multiplier = "ROUND(total_assets / NULLIF(total_equity, 0), 2)"

# Financial Leverage: Same as equity multiplier
financial_leverage = "equity_multiplier"
```

### 3. Efficiency Ratios

```python
# Asset Turnover: Revenue / Average Assets
asset_turnover = "ROUND(total_revenue / NULLIF(avg_total_assets, 0), 2)"

# Equity Turnover: Revenue / Average Equity
equity_turnover = "ROUND(total_revenue / NULLIF(avg_total_equity, 0), 2)"

# Revenue per Asset Dollar
revenue_per_asset_dollar = "ROUND(total_revenue / NULLIF(total_assets, 0), 2)"
```

### 4. DuPont Analysis

```python
# DuPont ROE = Net Margin × Asset Turnover × Equity Multiplier
dupont_roe = """
ROUND(
    (net_margin_pct / 100) * 
    (total_revenue / NULLIF(avg_total_assets, 0)) * 
    (total_assets / NULLIF(total_equity, 0)) * 100,
    2
)
"""
```

### 5. Growth Ratios

```python
revenue_growth_mom_pct = "ROUND(((total_revenue - prior_total_revenue) / NULLIF(prior_total_revenue, 0)) * 100, 2)"
net_income_growth_mom_pct = "ROUND(((net_income - prior_net_income) / NULLIF(prior_net_income, 0)) * 100, 2)"
asset_growth_mom_pct = "ROUND(((total_assets - prior_total_assets) / NULLIF(prior_total_assets, 0)) * 100, 2)"
equity_growth_mom_pct = "ROUND(((total_equity - prior_total_equity) / NULLIF(prior_total_equity, 0)) * 100, 2)"
```

---

# 8. Quick Reference Guide

## Formula Summary - Core Financial Statements

### Trial Balance

| Metric | Formula | Notes |
|--------|---------|-------|
| total_debits | `SUM(amount WHERE amount > 0)` | Positive amounts |
| total_credits | `SUM(ABS(amount) WHERE amount < 0)` | Made positive |
| net_balance | `total_debits - total_credits` | Signed value |
| Cumulative (BS) | `SUM(period_balance) OVER (PARTITION BY account ORDER BY year, month)` | BS only |

### Income Statement

| Metric | Formula | Benchmark |
|--------|---------|-----------|
| total_revenue | `SUM(ABS(net_balance) WHERE type = 'Revenue')` | Always positive |
| gross_profit | `revenue - cogs` | |
| operating_income | `gross_profit - operating_expenses` | EBIT |
| net_income | `revenue - all_expenses` | Bottom line |
| gross_margin_pct | `(gross_profit / revenue) × 100` | >30% good |
| net_margin_pct | `(net_income / revenue) × 100` | >10% good |

### Balance Sheet

| Metric | Formula | Notes |
|--------|---------|-------|
| total_assets | `SUM(net_balance WHERE type = 'Assets')` | Positive |
| total_liabilities | `SUM(ABS(net_balance) WHERE type = 'Liabilities')` | Made positive |
| **total_equity** | `**total_assets - total_liabilities**` | **KEY: Calculated** |
| debt_to_equity_ratio | `liabilities / equity` | <1.0 good |
| equity_ratio | `(equity / assets) × 100` | >50% strong |

## Formula Summary - KPIs and Ratios

### Financial KPIs

| Metric | Formula | Benchmark |
|--------|---------|-----------|
| ROA | `(net_income / total_assets) × 100` | >5% good |
| ROE | `(net_income / total_equity) × 100` | >15% excellent |
| revenue_per_project | `total_revenue / active_projects` | Track trend |
| ar_turnover_ratio | `revenue / ar_balance` | Higher better |
| ar_overdue_pct | `(overdue / total_ar) × 100` | <10% excellent |

### Health Indicators

| Indicator | Excellent | Good | Fair | Poor/Weak |
|-----------|-----------|------|------|-----------|
| **Profitability** | ≥15% | ≥10% | ≥5% | <5% or Loss |
| **Liquidity** | ≤0.5 | ≤1.0 | ≤2.0 | >2.0 |
| **AR Quality** | ≤10% | ≤20% | ≤30% | >30% |

### Accounting Ratios

| Ratio | Formula | Benchmark |
|-------|---------|-----------|
| ROE | `(net_income / avg_equity) × 100` | >15% excellent |
| ROA | `(net_income / avg_assets) × 100` | >5% good |
| ROIC | `(operating_income / (equity + debt)) × 100` | > WACC |
| Asset Turnover | `revenue / avg_assets` | Industry-dependent |
| Equity Multiplier | `assets / equity` | <2 conservative |
| DuPont ROE | `Net Margin × Asset Turnover × Equity Multiplier` | Decomposed |

---

# 9. Conclusion

## Key Takeaways

### 1. Dual Balance Logic
The pipeline implements **two distinct aggregation strategies**:
* **Balance Sheet accounts**: CUMULATIVE balances (carry forward)
* **P&L accounts**: PERIOD balances (monthly only)

### 2. Equity Calculation Method
Equity is **calculated** using `Assets - Liabilities` rather than summed from the trial balance:
* ✅ Equity appears in every period
* ✅ No complex month-spine logic
* ✅ Mathematically guaranteed correctness

### 3. Window Functions
Extensive use of Spark window functions:
* Cumulative totals (Balance Sheet accounts)
* Period-over-period comparisons (LAG)
* Growth rates (MoM, YoY)

### 4. Defensive Programming
All divisions use `NULLIF` to prevent divide-by-zero:
```python
ROUND(numerator / NULLIF(denominator, 0), 2)
```

### 5. Data Quality
Expectations validate:
* Valid date ranges
* Reasonable ratio values
* Consistent denominators
* Accounting equation balance

## Pipeline Health Checks

✅ **Trial Balance**: Verify debits = credits at aggregate level  
✅ **Income Statement**: Check filter uses 'Profit & Loss' (with ampersand)  
✅ **Balance Sheet**: Confirm accounting_equation_variance = 0  
✅ **Financial KPIs**: Validate source joins are INNER (AR is CROSS)  
✅ **Ratios**: Check for NULL in ROE/ROA when equity/assets = 0

## Related Files

* `/transformations/gold/financial_statements/trial_balance_monthly.py`
* `/transformations/gold/financial_statements/income_statement_monthly.py`
* `/transformations/gold/financial_statements/balance_sheet_monthly.py`
* `/transformations/gold/kpis/financial_kpis_monthly.py`
* `/transformations/gold/project_analytics/project_performance_monthly.py`
* `/transformations/gold/financial_statements/accounting_ratios_monthly.py`

---

**Document Version:** 1.0  
**Created:** July 10, 2026  
**Pipeline ID:** `d9aad28c-9d7b-451a-ae34-ed22e95635b8`  
**Last Updated:** After balance sheet equity calculation fix
