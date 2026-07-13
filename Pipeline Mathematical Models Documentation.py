# Databricks notebook source
# DBTITLE 1,Complete Pipeline Mathematical Models Documentation
# MAGIC %md
# MAGIC # Africernergy D365 F&O Financial Analytics Pipeline
# MAGIC ## Mathematical Models & Business Logic Documentation
# MAGIC
# MAGIC **Pipeline ID:** `d9aad28c-9d7b-451a-ae34-ed22e95635b8`  
# MAGIC **Target Catalog:** `solarafrica_finance`  
# MAGIC **Last Updated:** July 10, 2026
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Table of Contents
# MAGIC
# MAGIC 1. [Overview](#overview)
# MAGIC 2. [Accounting Fundamentals](#1-accounting-fundamentals)
# MAGIC 3. [Trial Balance Monthly](#2-trial-balance-monthly)
# MAGIC 4. [Income Statement Monthly](#3-income-statement-monthly)
# MAGIC 5. [Balance Sheet Monthly](#4-balance-sheet-monthly)
# MAGIC 6. [Financial KPIs Monthly](#5-financial-kpis-monthly)
# MAGIC 7. [Project Performance Monthly](#6-project-performance-monthly)
# MAGIC 8. [Accounting Ratios Monthly](#7-accounting-ratios-monthly)
# MAGIC 9. [Quick Reference Guide](#8-quick-reference-guide)
# MAGIC 10. [Summary & Conclusion](#9-summary--conclusion)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC # Overview
# MAGIC
# MAGIC This document provides comprehensive documentation of all mathematical formulas, business rules, and calculations used in the Africernergy financial analytics pipeline. The pipeline transforms D365 Finance & Operations data through a medallion architecture (Bronze → Silver → Gold) to produce executive-ready financial reports and KPIs.
# MAGIC
# MAGIC ## Pipeline Layers
# MAGIC
# MAGIC 1. **Bronze**: Raw D365 F&O data ingestion (via BYOD)
# MAGIC 2. **Silver**: Cleansed facts and dimensions
# MAGIC 3. **Gold**: Aggregated financial statements and KPIs
# MAGIC
# MAGIC ## Key Gold Layer Outputs
# MAGIC
# MAGIC * `trial_balance_monthly` - Account-level balances
# MAGIC * `income_statement_monthly` - Profit & Loss statement
# MAGIC * `balance_sheet_monthly` - Assets, Liabilities, Equity
# MAGIC * `financial_kpis_monthly` - Executive dashboard metrics
# MAGIC * `accounting_ratios_monthly` - Financial performance ratios
# MAGIC * `project_performance_monthly` - Project profitability tracking
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC # 1. Accounting Fundamentals
# MAGIC
# MAGIC ## The Fundamental Accounting Equation
# MAGIC
# MAGIC ```
# MAGIC Assets = Liabilities + Equity
# MAGIC ```
# MAGIC
# MAGIC This equation **MUST** always balance. All financial statements derive from this principle.
# MAGIC
# MAGIC ## Normal Account Balances
# MAGIC
# MAGIC | Account Type | Normal Balance | Sign Convention | Display Convention |
# MAGIC |--------------|----------------|-----------------|--------------------|
# MAGIC | **Assets** | Debit | Positive (+) | Shown as positive |
# MAGIC | **Liabilities** | Credit | Negative (-) | Shown as positive (ABS) |
# MAGIC | **Equity** | Credit | Negative (-) | Calculated via equation |
# MAGIC | **Revenue** | Credit | Negative (-) | Shown as positive (ABS) |
# MAGIC | **Expense** | Debit | Positive (+) | Shown as positive |
# MAGIC
# MAGIC ## Debit/Credit Rules
# MAGIC
# MAGIC * **Debit increases**: Assets, Expenses
# MAGIC * **Credit increases**: Liabilities, Equity, Revenue
# MAGIC * **Net Balance** = Total Debits - Total Credits
# MAGIC
# MAGIC ## Financial Statement Categories
# MAGIC
# MAGIC ### Balance Sheet Accounts (Stock)
# MAGIC * **Assets** - Resources owned (Cash, AR, Inventory, Equipment)
# MAGIC * **Liabilities** - Obligations owed (AP, Loans, Accruals)
# MAGIC * **Equity** - Owner's residual interest (Capital, Retained Earnings)
# MAGIC * **Characteristic**: Cumulative balances (carry forward month-to-month)
# MAGIC
# MAGIC ### Profit & Loss Accounts (Flow)
# MAGIC * **Revenue** - Income from operations
# MAGIC * **Expense** - Costs of operations (COGS, Operating, Other)
# MAGIC * **Characteristic**: Period balances (reset each fiscal year)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC # 2. Trial Balance Monthly
# MAGIC
# MAGIC **Data Source**: General Ledger Transactions  
# MAGIC **Output Table**: `trial_balance_monthly`
# MAGIC
# MAGIC ## Business Purpose
# MAGIC
# MAGIC The trial balance is the foundation of all financial reporting. It aggregates all accounting transactions by account and time period, ensuring debits equal credits while preparing data for financial statements.
# MAGIC
# MAGIC ## Critical Business Rule: Two-Track Balance System
# MAGIC
# MAGIC The pipeline maintains balances differently based on the nature of the account:
# MAGIC
# MAGIC ### Balance Sheet Accounts (Assets, Liabilities, Equity)
# MAGIC **Method**: **Cumulative Balances**
# MAGIC
# MAGIC These accounts represent the company's financial position at a point in time. Balances accumulate from the beginning of operations.
# MAGIC
# MAGIC **Example**:
# MAGIC - January: Cash transactions = $10,000
# MAGIC - February: Cash transactions = $5,000  
# MAGIC - **February Cash Balance = $15,000** (not $5,000)
# MAGIC
# MAGIC The balance "carries forward" because you still have the January cash plus February additions.
# MAGIC
# MAGIC ### Profit & Loss Accounts (Revenue, Expenses)
# MAGIC **Method**: **Period Balances**
# MAGIC
# MAGIC These accounts measure business performance during a specific period. Each month represents independent results.
# MAGIC
# MAGIC **Example**:
# MAGIC - January: Revenue = $100,000
# MAGIC - February: Revenue = $150,000  
# MAGIC - **February shows $150,000** (not $250,000)
# MAGIC
# MAGIC Each month's revenue is a separate measurement of that month's business activity.
# MAGIC
# MAGIC ## Mathematical Model
# MAGIC
# MAGIC ### Base Aggregation (All Accounts)
# MAGIC
# MAGIC For each account in each month:
# MAGIC
# MAGIC **Total Debits** = Σ (Positive Transactions)
# MAGIC
# MAGIC **Total Credits** = Σ (|Negative Transactions|)
# MAGIC
# MAGIC **Period Net Balance** = Total Debits - Total Credits
# MAGIC
# MAGIC ### Cumulative Adjustment (Balance Sheet Only)
# MAGIC
# MAGIC For Balance Sheet accounts, apply running total:
# MAGIC
# MAGIC **Cumulative Balance**<sub>month</sub> = Σ (Period Balances<sub>inception→month</sub>)
# MAGIC
# MAGIC ### Final Balance Determination
# MAGIC
# MAGIC **Net Balance** = 
# MAGIC - If Balance Sheet Account: **Cumulative Balance**
# MAGIC - If P&L Account: **Period Balance**
# MAGIC
# MAGIC ### Balance Classification
# MAGIC
# MAGIC **Balance Side** = 
# MAGIC - If Net Balance > 0: "Debit"
# MAGIC - If Net Balance < 0: "Credit"  
# MAGIC - If Net Balance = 0: "Zero"
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC # 3. Income Statement Monthly
# MAGIC
# MAGIC **Data Source**: Trial Balance (P&L Accounts Only)  
# MAGIC **Output Table**: `income_statement_monthly`
# MAGIC
# MAGIC ## Business Purpose
# MAGIC
# MAGIC The Income Statement summarizes the company's financial performance for a specific period, showing how revenue is transformed into profit through various levels of expense deduction.
# MAGIC
# MAGIC ## Statement Structure
# MAGIC
# MAGIC ```
# MAGIC Revenue                              $1,000,000
# MAGIC   Less: Cost of Sales                  (400,000)
# MAGIC                                       ──────────
# MAGIC Gross Profit                            600,000
# MAGIC   Less: Operating Expenses             (350,000)
# MAGIC                                       ──────────
# MAGIC Operating Income                        250,000
# MAGIC   Less: Other Expenses                  (50,000)
# MAGIC                                       ──────────
# MAGIC Net Income                            $ 200,000
# MAGIC                                       ══════════
# MAGIC ```
# MAGIC
# MAGIC ## Mathematical Models
# MAGIC
# MAGIC ### Revenue Recognition
# MAGIC
# MAGIC **Total Revenue** = Σ (Revenue Accounts)
# MAGIC
# MAGIC *Note: Revenue accounts carry negative (credit) balances in the general ledger. The absolute value is taken for reporting purposes.*
# MAGIC
# MAGIC ### Cost of Sales
# MAGIC
# MAGIC **Cost of Sales** = Σ (COGS Accounts)
# MAGIC
# MAGIC *Represents direct costs attributable to producing goods or services sold.*
# MAGIC
# MAGIC ### Profitability Metrics
# MAGIC
# MAGIC #### Gross Profit
# MAGIC
# MAGIC **Gross Profit** = Total Revenue - Cost of Sales
# MAGIC
# MAGIC Measures profitability before operating expenses.
# MAGIC
# MAGIC #### Operating Expenses
# MAGIC
# MAGIC **Operating Expenses** = Σ (Expense Accounts) - Cost of Sales
# MAGIC
# MAGIC *Includes selling, general, and administrative expenses but excludes COGS.*
# MAGIC
# MAGIC #### Operating Income (EBIT)
# MAGIC
# MAGIC **Operating Income** = Gross Profit - Operating Expenses
# MAGIC
# MAGIC *Earnings Before Interest and Taxes - measures profit from core operations.*
# MAGIC
# MAGIC #### Net Income
# MAGIC
# MAGIC **Net Income** = Total Revenue - Total Expenses
# MAGIC
# MAGIC *The "bottom line" - final profit after all expenses.*
# MAGIC
# MAGIC ### Margin Analysis
# MAGIC
# MAGIC #### Gross Margin Percentage
# MAGIC
# MAGIC **Gross Margin %** = (Gross Profit ÷ Total Revenue) × 100
# MAGIC
# MAGIC *Indicates pricing power and production efficiency. Higher is better.*
# MAGIC
# MAGIC #### Operating Margin Percentage
# MAGIC
# MAGIC **Operating Margin %** = (Operating Income ÷ Total Revenue) × 100
# MAGIC
# MAGIC *Shows operational efficiency. Typical range: 10-20% for most industries.*
# MAGIC
# MAGIC #### Net Margin Percentage
# MAGIC
# MAGIC **Net Margin %** = (Net Income ÷ Total Revenue) × 100
# MAGIC
# MAGIC *Overall profitability metric. >10% is considered good performance.*
# MAGIC
# MAGIC ### Growth Analysis
# MAGIC
# MAGIC #### Revenue Growth (Month-over-Month)
# MAGIC
# MAGIC **Revenue Growth %** = [(Current Month Revenue - Prior Month Revenue) ÷ Prior Month Revenue] × 100
# MAGIC
# MAGIC #### Net Income Growth (Month-over-Month)
# MAGIC
# MAGIC **Net Income Growth %** = [(Current Month Net Income - Prior Month Net Income) ÷ Prior Month Net Income] × 100
# MAGIC
# MAGIC *Positive growth indicates improving performance; negative growth signals declining performance.*
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC # 4. Balance Sheet Monthly
# MAGIC
# MAGIC **Data Source**: Trial Balance (Balance Sheet Accounts Only)  
# MAGIC **Output Table**: `balance_sheet_monthly`
# MAGIC
# MAGIC ## Business Purpose
# MAGIC
# MAGIC The Balance Sheet provides a snapshot of the company's financial position at a specific point in time, showing what the company owns (assets), owes (liabilities), and the owners' stake (equity).
# MAGIC
# MAGIC ## Statement Structure
# MAGIC
# MAGIC ```
# MAGIC ASSETS
# MAGIC   Current Assets                     $2,000,000
# MAGIC   Non-Current Assets                  3,000,000
# MAGIC                                      ──────────
# MAGIC Total Assets                         $5,000,000
# MAGIC                                      ══════════
# MAGIC
# MAGIC LIABILITIES
# MAGIC   Current Liabilities                $1,200,000
# MAGIC   Long-Term Liabilities               1,800,000
# MAGIC                                      ──────────
# MAGIC Total Liabilities                     3,000,000
# MAGIC
# MAGIC EQUITY
# MAGIC   Share Capital                       1,000,000
# MAGIC   Retained Earnings                   1,000,000
# MAGIC                                      ──────────
# MAGIC Total Equity                          2,000,000
# MAGIC                                      ──────────
# MAGIC Total Liabilities + Equity           $5,000,000
# MAGIC                                      ══════════
# MAGIC ```
# MAGIC
# MAGIC ## Mathematical Models
# MAGIC
# MAGIC ### The Fundamental Accounting Equation
# MAGIC
# MAGIC **Assets = Liabilities + Equity**
# MAGIC
# MAGIC This equation MUST always balance. It's the foundation of double-entry accounting.
# MAGIC
# MAGIC ### Asset Aggregation
# MAGIC
# MAGIC **Total Assets** = Σ (All Asset Accounts)
# MAGIC
# MAGIC *Assets carry debit (positive) balances. Examples: Cash, Accounts Receivable, Inventory, Equipment.*
# MAGIC
# MAGIC ### Liability Aggregation
# MAGIC
# MAGIC **Total Liabilities** = Σ (|All Liability Accounts|)
# MAGIC
# MAGIC *Liabilities carry credit (negative) balances, made positive for reporting. Examples: Accounts Payable, Loans, Accrued Expenses.*
# MAGIC
# MAGIC ### Equity Calculation: The Key Design Decision
# MAGIC
# MAGIC #### Traditional Approach (Not Used)
# MAGIC
# MAGIC Traditionally, equity would be summed from equity accounts:
# MAGIC
# MAGIC ~~Total Equity = Σ (Equity Accounts)~~
# MAGIC
# MAGIC **Problem**: Equity accounts only appear in months when there are transactions (e.g., new capital contributions, dividend payments). This creates gaps in monthly reporting.
# MAGIC
# MAGIC #### Pipeline Approach (Used)
# MAGIC
# MAGIC Equity is **calculated** using the fundamental accounting equation:
# MAGIC
# MAGIC **Total Equity = Total Assets - Total Liabilities**
# MAGIC
# MAGIC **Advantages**:
# MAGIC 1. Equity appears in every month automatically
# MAGIC 2. Equation always balances by construction
# MAGIC 3. No complex logic to carry forward balances
# MAGIC 4. Mathematically guaranteed to be correct
# MAGIC
# MAGIC **Net Assets** = Total Assets - Total Liabilities
# MAGIC
# MAGIC *Net Assets and Equity are identical - two names for the same concept.*
# MAGIC
# MAGIC ### Financial Position Ratios
# MAGIC
# MAGIC #### Debt-to-Equity Ratio
# MAGIC
# MAGIC **Debt-to-Equity** = Total Liabilities ÷ Total Equity
# MAGIC
# MAGIC *Measures financial leverage. <1.0 is conservative; >2.0 indicates high leverage.*
# MAGIC
# MAGIC #### Equity Ratio
# MAGIC
# MAGIC **Equity Ratio %** = (Total Equity ÷ Total Assets) × 100
# MAGIC
# MAGIC *Percentage of assets financed by owners. >50% indicates strong financial position.*
# MAGIC
# MAGIC #### Debt Ratio
# MAGIC
# MAGIC **Debt Ratio %** = (Total Liabilities ÷ Total Assets) × 100
# MAGIC
# MAGIC *Percentage of assets financed by debt. <50% is generally healthy.*
# MAGIC
# MAGIC ### Period-over-Period Analysis
# MAGIC
# MAGIC #### Asset Growth
# MAGIC
# MAGIC **Asset Growth %** = [(Current Assets - Prior Month Assets) ÷ Prior Month Assets] × 100
# MAGIC
# MAGIC #### Liability Growth
# MAGIC
# MAGIC **Liability Growth %** = [(Current Liabilities - Prior Month Liabilities) ÷ Prior Month Liabilities] × 100
# MAGIC
# MAGIC #### Equity Growth
# MAGIC
# MAGIC **Equity Growth %** = [(Current Equity - Prior Month Equity) ÷ Prior Month Equity] × 100
# MAGIC
# MAGIC *Tracks changes in financial position over time.*
# MAGIC
# MAGIC ### Quality Check
# MAGIC
# MAGIC **Accounting Equation Variance** = Net Assets - Total Equity
# MAGIC
# MAGIC *Should always equal zero. Non-zero indicates a calculation error.*
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC # 5. Financial KPIs Monthly
# MAGIC
# MAGIC **Data Sources**: Income Statement, Balance Sheet, Project Transactions, AR Aging  
# MAGIC **Output Table**: `financial_kpis_monthly`
# MAGIC
# MAGIC ## Business Purpose
# MAGIC
# MAGIC The Financial KPIs table is the **single source of truth** for executive dashboard reporting. It combines:
# MAGIC
# MAGIC 1. **Income Statement KPIs** - Revenue, expenses, profitability
# MAGIC 2. **Balance Sheet KPIs** - Assets, liabilities, equity, ratios
# MAGIC 3. **Project KPIs** - Active projects, project profitability, margin
# MAGIC 4. **Receivables KPIs** - AR balance, aging, collection metrics
# MAGIC 5. **Calculated Financial Ratios** - ROA, ROE, turnover ratios
# MAGIC 6. **Health Indicators** - Profitability, liquidity, AR quality
# MAGIC
# MAGIC ## KPI Categories
# MAGIC
# MAGIC ### A. Project Performance Metrics
# MAGIC
# MAGIC #### Active Project Count
# MAGIC
# MAGIC **Active Projects** = Count of Distinct Projects with Transactions
# MAGIC
# MAGIC #### Project Financial Performance
# MAGIC
# MAGIC **Project Revenue** = Σ (Sales Amount by Project)
# MAGIC
# MAGIC **Project Costs** = Σ (Cost Amount by Project)
# MAGIC
# MAGIC **Project Gross Margin** = Project Revenue - Project Costs
# MAGIC
# MAGIC **Project Margin %** = (Project Gross Margin ÷ Project Revenue) × 100
# MAGIC
# MAGIC *Measures profitability of project portfolio. >20% is typically healthy for project-based businesses.*
# MAGIC
# MAGIC ### B. Accounts Receivable Metrics
# MAGIC
# MAGIC #### AR Balance Metrics
# MAGIC
# MAGIC **Total AR Balance** = Σ (Outstanding Customer Invoices)
# MAGIC
# MAGIC **Total AR Overdue** = Σ (Invoices Past Due Date)
# MAGIC
# MAGIC **AR Overdue %** = (Total AR Overdue ÷ Total AR Balance) × 100
# MAGIC
# MAGIC *Key collections metric. <10% is excellent; >30% indicates collection problems.*
# MAGIC
# MAGIC #### AR Aging Metrics
# MAGIC
# MAGIC **Average Days Outstanding** = Weighted Average of (Invoice Age × Invoice Amount)
# MAGIC
# MAGIC **High Risk Customers** = Count of Customers with High/Medium Risk Rating
# MAGIC
# MAGIC *Identifies collection risk and potential bad debts.*
# MAGIC
# MAGIC ### C. Calculated Financial Ratios
# MAGIC
# MAGIC #### Return on Assets (ROA)
# MAGIC
# MAGIC **ROA %** = (Net Income ÷ Total Assets) × 100
# MAGIC
# MAGIC *Measures how efficiently assets generate profit. >5% is good; >10% is excellent.*
# MAGIC
# MAGIC #### Return on Equity (ROE)
# MAGIC
# MAGIC **ROE %** = (Net Income ÷ Total Equity) × 100
# MAGIC
# MAGIC *Return to shareholders. >15% is excellent; >20% is outstanding.*
# MAGIC
# MAGIC *Note: ROA and ROE differ because of leverage (debt financing).*
# MAGIC
# MAGIC #### Revenue per Project
# MAGIC
# MAGIC **Revenue per Project** = Total Revenue ÷ Active Project Count
# MAGIC
# MAGIC *Average revenue generated per active project. Tracks project size trends.*
# MAGIC
# MAGIC #### AR Turnover Ratio
# MAGIC
# MAGIC **AR Turnover** = Total Revenue ÷ Total AR Balance
# MAGIC
# MAGIC *How many times AR "turns over" in a period. Higher indicates faster collections.*
# MAGIC
# MAGIC ### D. Health Indicators
# MAGIC
# MAGIC These indicators provide quick visual status for executive dashboards.
# MAGIC
# MAGIC #### Profitability Health
# MAGIC
# MAGIC **Rating Scale**:
# MAGIC - **Excellent**: Net Margin ≥ 15%
# MAGIC - **Good**: Net Margin ≥ 10%
# MAGIC - **Fair**: Net Margin ≥ 5%
# MAGIC - **Poor**: Net Margin > 0%
# MAGIC - **Loss**: Net Margin ≤ 0%
# MAGIC
# MAGIC #### Liquidity Health
# MAGIC
# MAGIC **Rating Scale** (based on Debt-to-Equity Ratio):
# MAGIC - **Strong**: Ratio ≤ 0.5
# MAGIC - **Adequate**: Ratio ≤ 1.0
# MAGIC - **Moderate**: Ratio ≤ 2.0
# MAGIC - **Weak**: Ratio > 2.0
# MAGIC
# MAGIC #### AR Health
# MAGIC
# MAGIC **Rating Scale** (based on AR Overdue %):
# MAGIC - **Excellent**: Overdue ≤ 10%
# MAGIC - **Good**: Overdue ≤ 20%
# MAGIC - **Fair**: Overdue ≤ 30%
# MAGIC - **Poor**: Overdue > 30%
# MAGIC
# MAGIC ### E. Executive Attention Flags
# MAGIC
# MAGIC Automatic flagging system for issues requiring executive attention:
# MAGIC
# MAGIC **Requires Attention** if ANY of:
# MAGIC - Net Margin < 0% (Company is losing money)
# MAGIC - Revenue Growth < -20% (Severe revenue decline)
# MAGIC - AR Overdue > 40% (High collection risk)
# MAGIC - Debt-to-Equity > 3.0 (Excessive leverage)
# MAGIC
# MAGIC *Red flags trigger immediate management review.*
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC # 6. Project Performance Monthly
# MAGIC
# MAGIC **Data Source**: Project Transaction Details  
# MAGIC **Output Table**: `project_performance_monthly`  
# MAGIC **Granularity**: One row per project per month
# MAGIC
# MAGIC ## Business Purpose
# MAGIC
# MAGIC Tracks individual project financial performance over time, enabling Project Management Office (PMO) to monitor project profitability, identify underperforming projects, and forecast project outcomes.
# MAGIC
# MAGIC ## Metric Types
# MAGIC
# MAGIC ### A. Monthly Metrics (Period Performance)
# MAGIC
# MAGIC These metrics measure project performance for a specific month.
# MAGIC
# MAGIC #### Revenue and Costs
# MAGIC
# MAGIC **Monthly Revenue** = Σ (Sales Transactions for Month)
# MAGIC
# MAGIC **Monthly Cost** = Σ (Cost Transactions for Month)
# MAGIC
# MAGIC **Monthly Quantity** = Σ (Units/Hours for Month)
# MAGIC
# MAGIC **Transaction Count** = Count of Transactions for Month
# MAGIC
# MAGIC #### Margin Analysis
# MAGIC
# MAGIC **Monthly Margin** = Monthly Revenue - Monthly Cost
# MAGIC
# MAGIC **Monthly Margin %** = (Monthly Margin ÷ Monthly Revenue) × 100
# MAGIC
# MAGIC *Indicates project profitability for the month. Negative margin means the project lost money that month.*
# MAGIC
# MAGIC ### B. Cumulative Metrics (Inception-to-Date)
# MAGIC
# MAGIC These metrics track total project performance from project start to current month.
# MAGIC
# MAGIC #### Running Totals
# MAGIC
# MAGIC **Cumulative Revenue**<sub>month</sub> = Σ (Monthly Revenue<sub>start→month</sub>)
# MAGIC
# MAGIC **Cumulative Cost**<sub>month</sub> = Σ (Monthly Cost<sub>start→month</sub>)
# MAGIC
# MAGIC **Cumulative Margin**<sub>month</sub> = Cumulative Revenue - Cumulative Cost
# MAGIC
# MAGIC **Cumulative Margin %** = (Cumulative Margin ÷ Cumulative Revenue) × 100
# MAGIC
# MAGIC *Shows overall project profitability from inception. Critical for long-term project evaluation.*
# MAGIC
# MAGIC ### C. Growth Metrics (Trend Analysis)
# MAGIC
# MAGIC These metrics identify improving or declining project performance.
# MAGIC
# MAGIC #### Revenue Trend
# MAGIC
# MAGIC **Revenue Growth (MoM) %** = [(Current Month - Prior Month) ÷ Prior Month] × 100
# MAGIC
# MAGIC *Positive: Project revenue is growing  
# MAGIC Negative: Project revenue is declining*
# MAGIC
# MAGIC #### Cost Trend
# MAGIC
# MAGIC **Cost Growth (MoM) %** = [(Current Month - Prior Month) ÷ Prior Month] × 100
# MAGIC
# MAGIC *Rising costs may indicate scope creep or inefficiency.*
# MAGIC
# MAGIC #### Margin Trend
# MAGIC
# MAGIC **Margin Growth (MoM) %** = [(Current Month - Prior Month) ÷ Prior Month] × 100
# MAGIC
# MAGIC *Most important trend metric - shows if project profitability is improving.*
# MAGIC
# MAGIC ### D. Performance Classification
# MAGIC
# MAGIC **Performance Indicator** = 
# MAGIC - **Improving**: Margin Growth > 0%
# MAGIC - **Declining**: Margin Growth < 0%
# MAGIC - **Stable**: Margin Growth = 0%
# MAGIC
# MAGIC ## Business Insights
# MAGIC
# MAGIC ### Key Performance Questions Answered
# MAGIC
# MAGIC 1. **Which projects are most profitable?**  
# MAGIC    → Sort by Monthly Margin % or Cumulative Margin %
# MAGIC
# MAGIC 2. **Which projects are growing?**  
# MAGIC    → Sort by Revenue Growth (MoM) %
# MAGIC
# MAGIC 3. **Which projects need attention?**  
# MAGIC    → Filter for Negative Margin or "Declining" indicator
# MAGIC
# MAGIC 4. **What's the lifetime value of each project?**  
# MAGIC    → Cumulative Revenue and Cumulative Margin
# MAGIC
# MAGIC 5. **Are project costs under control?**  
# MAGIC    → Compare Cost Growth % to Revenue Growth %
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC # 7. Accounting Ratios Monthly
# MAGIC
# MAGIC **Data Sources**: Income Statement + Balance Sheet  
# MAGIC **Output Table**: `accounting_ratios_monthly`
# MAGIC
# MAGIC ## Business Purpose
# MAGIC
# MAGIC Calculates comprehensive financial performance ratios for benchmarking, trend analysis, and financial health assessment. Combines flow data (income statement) with stock data (balance sheet) to measure efficiency, profitability, leverage, and growth.
# MAGIC
# MAGIC ## Ratio Categories
# MAGIC
# MAGIC ### A. Profitability Ratios
# MAGIC
# MAGIC *Measure how effectively the company generates profit.*
# MAGIC
# MAGIC #### Return on Equity (ROE)
# MAGIC
# MAGIC **ROE %** = (Net Income ÷ Average Equity) × 100
# MAGIC
# MAGIC Where: **Average Equity** = (Beginning Equity + Ending Equity) ÷ 2
# MAGIC
# MAGIC **Interpretation**:  
# MAGIC - >20%: Excellent
# MAGIC - 15-20%: Good
# MAGIC - 10-15%: Average
# MAGIC - <10%: Below Average
# MAGIC
# MAGIC *Measures return to shareholders on their investment.*
# MAGIC
# MAGIC #### Return on Assets (ROA)
# MAGIC
# MAGIC **ROA %** = (Net Income ÷ Average Assets) × 100
# MAGIC
# MAGIC Where: **Average Assets** = (Beginning Assets + Ending Assets) ÷ 2
# MAGIC
# MAGIC **Interpretation**:  
# MAGIC - >10%: Excellent
# MAGIC - 5-10%: Good
# MAGIC - 1-5%: Average
# MAGIC - <1%: Poor
# MAGIC
# MAGIC *Measures how efficiently assets generate profit.*
# MAGIC
# MAGIC #### Return on Invested Capital (ROIC)
# MAGIC
# MAGIC **ROIC %** = [Operating Income ÷ (Total Equity + Total Liabilities)] × 100
# MAGIC
# MAGIC **Interpretation**:  
# MAGIC - Should exceed Weighted Average Cost of Capital (WACC)
# MAGIC - If ROIC > WACC: Creating value
# MAGIC - If ROIC < WACC: Destroying value
# MAGIC
# MAGIC *Measures return on all capital (debt + equity).*
# MAGIC
# MAGIC ### B. Leverage Ratios
# MAGIC
# MAGIC *Assess capital structure and financial risk.*
# MAGIC
# MAGIC #### Equity Multiplier
# MAGIC
# MAGIC **Equity Multiplier** = Total Assets ÷ Total Equity
# MAGIC
# MAGIC **Interpretation**:  
# MAGIC - 1.0: No debt (100% equity financed)
# MAGIC - 2.0: Moderate leverage (50% equity, 50% debt)
# MAGIC - >3.0: High leverage (risky)
# MAGIC
# MAGIC *Measures financial leverage. Higher multiplier amplifies both returns and risks.*
# MAGIC
# MAGIC #### Financial Leverage
# MAGIC
# MAGIC **Financial Leverage** = Total Assets ÷ Total Equity
# MAGIC
# MAGIC *Alternative name for Equity Multiplier - same calculation.*
# MAGIC
# MAGIC ### C. Efficiency Ratios
# MAGIC
# MAGIC *Evaluate how effectively assets are utilized.*
# MAGIC
# MAGIC #### Asset Turnover
# MAGIC
# MAGIC **Asset Turnover** = Revenue ÷ Average Assets
# MAGIC
# MAGIC **Interpretation**:  
# MAGIC - Industry-dependent
# MAGIC - Retail: 2-3x
# MAGIC - Manufacturing: 1-2x
# MAGIC - Service: 0.5-1.5x
# MAGIC
# MAGIC *Higher ratio indicates more efficient use of assets.*
# MAGIC
# MAGIC #### Equity Turnover
# MAGIC
# MAGIC **Equity Turnover** = Revenue ÷ Average Equity
# MAGIC
# MAGIC *Measures revenue generated per dollar of shareholder equity.*
# MAGIC
# MAGIC #### Revenue per Asset Dollar
# MAGIC
# MAGIC **Revenue per Asset Dollar** = Revenue ÷ Total Assets
# MAGIC
# MAGIC *How many dollars of revenue each dollar of assets generates.*
# MAGIC
# MAGIC ### D. DuPont Analysis
# MAGIC
# MAGIC *Decomposes ROE into three component drivers.*
# MAGIC
# MAGIC **DuPont ROE** = Net Margin × Asset Turnover × Equity Multiplier
# MAGIC
# MAGIC **DuPont ROE %** = (Net Income/Revenue) × (Revenue/Assets) × (Assets/Equity) × 100
# MAGIC
# MAGIC **Component Analysis**:
# MAGIC 1. **Net Margin** (Net Income/Revenue): Profitability from operations
# MAGIC 2. **Asset Turnover** (Revenue/Assets): Efficiency in using assets
# MAGIC 3. **Equity Multiplier** (Assets/Equity): Financial leverage impact
# MAGIC
# MAGIC **Business Insight**:  
# MAGIC This formula shows HOW a company achieves its ROE:
# MAGIC - High-margin, low-volume business: High Net Margin, Low Turnover
# MAGIC - Low-margin, high-volume business: Low Net Margin, High Turnover
# MAGIC - Leveraged business: Moderate Margin & Turnover, High Multiplier
# MAGIC
# MAGIC ### E. Growth Ratios
# MAGIC
# MAGIC *Track period-over-period performance changes.*
# MAGIC
# MAGIC #### Revenue Growth
# MAGIC
# MAGIC **Revenue Growth (MoM) %** = [(Current Revenue - Prior Month Revenue) ÷ Prior Month Revenue] × 100
# MAGIC
# MAGIC #### Net Income Growth
# MAGIC
# MAGIC **Net Income Growth (MoM) %** = [(Current Net Income - Prior Month Net Income) ÷ Prior Month Net Income] × 100
# MAGIC
# MAGIC #### Asset Growth
# MAGIC
# MAGIC **Asset Growth (MoM) %** = [(Current Assets - Prior Month Assets) ÷ Prior Month Assets] × 100
# MAGIC
# MAGIC #### Equity Growth
# MAGIC
# MAGIC **Equity Growth (MoM) %** = [(Current Equity - Prior Month Equity) ÷ Prior Month Equity] × 100
# MAGIC
# MAGIC *Positive growth in all metrics indicates expanding business; negative growth indicates contraction.*
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC # 8. Quick Reference Guide
# MAGIC
# MAGIC ## Part 1: Core Financial Statements
# MAGIC
# MAGIC ### Trial Balance Formulas
# MAGIC
# MAGIC | Metric | Formula | Business Meaning |
# MAGIC |--------|---------|------------------|
# MAGIC | **Total Debits** | Σ(Positive Transactions) | Sum of all increases to debit accounts |
# MAGIC | **Total Credits** | Σ(\|Negative Transactions\|) | Sum of all increases to credit accounts |
# MAGIC | **Period Net Balance** | Total Debits - Total Credits | Net change for the month |
# MAGIC | **Cumulative Balance** | Σ(Period Balances from inception) | Running total (BS accounts only) |
# MAGIC | **Final Balance** | Cumulative (BS) or Period (P&L) | Reported balance |
# MAGIC
# MAGIC ### Income Statement Formulas
# MAGIC
# MAGIC | Metric | Formula | Benchmark |
# MAGIC |--------|---------|----------|
# MAGIC | **Total Revenue** | Σ(Revenue Accounts) | Revenue recognition |
# MAGIC | **Cost of Sales** | Σ(COGS Accounts) | Direct costs |
# MAGIC | **Gross Profit** | Revenue - COGS | First profit level |
# MAGIC | **Operating Income** | Gross Profit - Operating Expenses | EBIT |
# MAGIC | **Net Income** | Revenue - All Expenses | Bottom line |
# MAGIC | **Gross Margin %** | (Gross Profit ÷ Revenue) × 100 | >30% is healthy |
# MAGIC | **Operating Margin %** | (Operating Income ÷ Revenue) × 100 | 10-20% typical |
# MAGIC | **Net Margin %** | (Net Income ÷ Revenue) × 100 | >10% is good |
# MAGIC | **Revenue Growth %** | [(Current - Prior) ÷ Prior] × 100 | Positive = growth |
# MAGIC
# MAGIC ### Balance Sheet Formulas
# MAGIC
# MAGIC | Metric | Formula | Benchmark |
# MAGIC |--------|---------|----------|
# MAGIC | **Total Assets** | Σ(Asset Accounts) | What company owns |
# MAGIC | **Total Liabilities** | Σ(\|Liability Accounts\|) | What company owes |
# MAGIC | **Total Equity** | **Assets - Liabilities** | **Owner's residual interest** |
# MAGIC | **Net Assets** | Assets - Liabilities | Same as Equity |
# MAGIC | **Debt-to-Equity** | Liabilities ÷ Equity | <1.0 conservative |
# MAGIC | **Equity Ratio %** | (Equity ÷ Assets) × 100 | >50% is strong |
# MAGIC | **Debt Ratio %** | (Liabilities ÷ Assets) × 100 | <50% is healthy |
# MAGIC
# MAGIC ## Part 2: KPIs and Performance Ratios
# MAGIC
# MAGIC ### Financial KPIs
# MAGIC
# MAGIC | Metric | Formula | Interpretation |
# MAGIC |--------|---------|----------------|
# MAGIC | **ROA %** | (Net Income ÷ Total Assets) × 100 | >5% good, >10% excellent |
# MAGIC | **ROE %** | (Net Income ÷ Total Equity) × 100 | >15% good, >20% excellent |
# MAGIC | **Revenue per Project** | Total Revenue ÷ Active Projects | Average project size |
# MAGIC | **AR Turnover** | Revenue ÷ AR Balance | Higher = faster collection |
# MAGIC | **AR Overdue %** | (Overdue ÷ Total AR) × 100 | <10% excellent, >30% poor |
# MAGIC
# MAGIC ### Project Performance
# MAGIC
# MAGIC | Metric | Formula | Type |
# MAGIC |--------|---------|------|
# MAGIC | **Monthly Margin** | Monthly Revenue - Monthly Cost | Period |
# MAGIC | **Monthly Margin %** | (Margin ÷ Revenue) × 100 | Period |
# MAGIC | **Cumulative Revenue** | Σ(Monthly Revenue from start) | Inception-to-date |
# MAGIC | **Cumulative Margin** | Cumulative Revenue - Cumulative Cost | Inception-to-date |
# MAGIC | **Revenue Growth %** | [(Current - Prior) ÷ Prior] × 100 | Trend |
# MAGIC | **Margin Growth %** | [(Current - Prior) ÷ Prior] × 100 | Trend |
# MAGIC
# MAGIC ### Accounting Ratios
# MAGIC
# MAGIC | Ratio | Formula | Benchmark |
# MAGIC |-------|---------|----------|
# MAGIC | **ROE** | (Net Income ÷ Avg Equity) × 100 | >15% excellent |
# MAGIC | **ROA** | (Net Income ÷ Avg Assets) × 100 | >5% good |
# MAGIC | **ROIC** | [Operating Income ÷ (Equity + Debt)] × 100 | Should exceed WACC |
# MAGIC | **Asset Turnover** | Revenue ÷ Avg Assets | Industry-specific |
# MAGIC | **Equity Multiplier** | Assets ÷ Equity | <2.0 conservative |
# MAGIC | **DuPont ROE** | Net Margin × Asset Turnover × Equity Multiplier | Decomposed ROE |
# MAGIC
# MAGIC ### Health Indicator Thresholds
# MAGIC
# MAGIC #### Profitability Health
# MAGIC
# MAGIC | Rating | Net Margin % | Meaning |
# MAGIC |--------|--------------|----------|
# MAGIC | **Excellent** | ≥ 15% | Outstanding performance |
# MAGIC | **Good** | ≥ 10% | Healthy business |
# MAGIC | **Fair** | ≥ 5% | Acceptable |
# MAGIC | **Poor** | > 0% | Marginal |
# MAGIC | **Loss** | ≤ 0% | Losing money |
# MAGIC
# MAGIC #### Liquidity Health
# MAGIC
# MAGIC | Rating | Debt-to-Equity | Meaning |
# MAGIC |--------|----------------|----------|
# MAGIC | **Strong** | ≤ 0.5 | Minimal leverage |
# MAGIC | **Adequate** | ≤ 1.0 | Balanced financing |
# MAGIC | **Moderate** | ≤ 2.0 | Moderate risk |
# MAGIC | **Weak** | > 2.0 | High financial risk |
# MAGIC
# MAGIC #### AR Health
# MAGIC
# MAGIC | Rating | Overdue % | Meaning |
# MAGIC |--------|-----------|----------|
# MAGIC | **Excellent** | ≤ 10% | Strong collections |
# MAGIC | **Good** | ≤ 20% | Acceptable |
# MAGIC | **Fair** | ≤ 30% | Needs attention |
# MAGIC | **Poor** | > 30% | Collection problems |
# MAGIC
# MAGIC ### Executive Attention Triggers
# MAGIC
# MAGIC Any of these conditions flags the month for executive review:
# MAGIC
# MAGIC 1. **Net Margin < 0%** → Company is losing money
# MAGIC 2. **Revenue Growth < -20%** → Severe revenue decline
# MAGIC 3. **AR Overdue > 40%** → High collection risk
# MAGIC 4. **Debt-to-Equity > 3.0** → Excessive leverage
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC # 9. Summary & Conclusion
# MAGIC
# MAGIC ## Core Design Principles
# MAGIC
# MAGIC ### 1. Two-Track Balance System
# MAGIC
# MAGIC The pipeline implements **two distinct aggregation strategies**:
# MAGIC * **Balance Sheet accounts**: CUMULATIVE balances (carry forward)
# MAGIC * **P&L accounts**: PERIOD balances (monthly only)
# MAGIC
# MAGIC **Rationale**: Matches the fundamental nature of what each statement measures.
# MAGIC
# MAGIC ### 2. Calculated Equity
# MAGIC
# MAGIC Equity is **calculated** using the accounting equation (`Assets - Liabilities`) rather than summed from the trial balance:
# MAGIC * ✅ Equity appears in every period
# MAGIC * ✅ No complex month-spine logic
# MAGIC * ✅ Mathematically guaranteed correctness
# MAGIC
# MAGIC ### 3. Defensive Programming
# MAGIC
# MAGIC All division operations protect against divide-by-zero using null-safe logic.
# MAGIC
# MAGIC **Rationale**: Prevents pipeline failures; nulls indicate missing data rather than causing crashes.
# MAGIC
# MAGIC ### 4. Business-Driven Metrics
# MAGIC
# MAGIC All KPIs and ratios answer specific business questions.
# MAGIC
# MAGIC **Rationale**: Every metric has a purpose; no "nice-to-have" calculations.
# MAGIC
# MAGIC ### 5. Health Indicators
# MAGIC
# MAGIC Complex ratios translated into simple red/yellow/green signals.
# MAGIC
# MAGIC **Rationale**: Enables fast executive decision-making; democratizes financial literacy.
# MAGIC
# MAGIC ## Mathematical Model Hierarchy
# MAGIC
# MAGIC ```
# MAGIC Level 1: TRIAL BALANCE (Foundation)
# MAGIC   ↓ Aggregates all GL transactions
# MAGIC   ↓ Applies period vs cumulative logic
# MAGIC   ↓
# MAGIC   ├→ Level 2a: INCOME STATEMENT
# MAGIC   │     ↓ Filters to P&L accounts
# MAGIC   │     ↓ Calculates profitability metrics
# MAGIC   │     ↓
# MAGIC   └→ Level 2b: BALANCE SHEET
# MAGIC         ↓ Filters to BS accounts
# MAGIC         ↓ Calculates equity via equation
# MAGIC         ↓
# MAGIC         ├→ Level 3a: FINANCIAL KPIs
# MAGIC         │     ↓ Combines statements + projects + AR
# MAGIC         │     ↓ Calculates ROA, ROE, health indicators
# MAGIC         │     ↓
# MAGIC         ├→ Level 3b: ACCOUNTING RATIOS
# MAGIC         │     ↓ Calculates efficiency, leverage, growth
# MAGIC         │     ↓ Performs DuPont decomposition
# MAGIC         │     ↓
# MAGIC         └→ Level 3c: PROJECT PERFORMANCE
# MAGIC               ↓ Tracks project-level profitability
# MAGIC               ↓ Calculates cumulative metrics
# MAGIC ```
# MAGIC
# MAGIC ## Key Formulas at a Glance
# MAGIC
# MAGIC | Statement | Core Formula | Business Meaning |
# MAGIC |-----------|--------------|------------------|
# MAGIC | **Trial Balance** | Net Balance = Debits - Credits | Foundation of all reporting |
# MAGIC | **Income Statement** | Net Income = Revenue - Expenses | Profitability measurement |
# MAGIC | **Balance Sheet** | Equity = Assets - Liabilities | Financial position |
# MAGIC | **ROE** | (Net Income ÷ Equity) × 100 | Return to shareholders |
# MAGIC | **ROA** | (Net Income ÷ Assets) × 100 | Asset efficiency |
# MAGIC | **DuPont** | Margin × Turnover × Leverage | ROE decomposition |
# MAGIC | **Project Margin** | (Revenue - Cost) ÷ Revenue × 100 | Project profitability |
# MAGIC | **AR Health** | (Overdue ÷ Total AR) × 100 | Collection quality |
# MAGIC
# MAGIC ## Critical Success Factors
# MAGIC
# MAGIC ### Data Quality
# MAGIC
# MAGIC ✅ Trial balance must balance (debits = credits)  
# MAGIC ✅ All accounts properly classified (BS vs P&L, Asset vs Liability, etc.)  
# MAGIC ✅ Transactions posted to correct periods  
# MAGIC ✅ Source system data complete and accurate
# MAGIC
# MAGIC ### Calculation Accuracy
# MAGIC
# MAGIC ✅ Formulas match documented business logic  
# MAGIC ✅ Window functions partition and order correctly  
# MAGIC ✅ Period vs cumulative logic applied appropriately  
# MAGIC ✅ Defensive programming prevents failures
# MAGIC
# MAGIC ### Business Alignment
# MAGIC
# MAGIC ✅ Metrics answer actual business questions  
# MAGIC ✅ Thresholds reflect company risk tolerance  
# MAGIC ✅ Health indicators guide decision-making  
# MAGIC ✅ Reports focus executive attention on key issues
# MAGIC
# MAGIC ## Pipeline Health Checks
# MAGIC
# MAGIC ✅ **Trial Balance**: Verify debits = credits at aggregate level  
# MAGIC ✅ **Income Statement**: Check P&L filter uses 'Profit & Loss' (with ampersand)  
# MAGIC ✅ **Balance Sheet**: Confirm accounting_equation_variance = 0  
# MAGIC ✅ **Financial KPIs**: Validate all source joins are INNER (except AR which is CROSS)  
# MAGIC ✅ **Ratios**: Check for NULL in ROE/ROA when equity/assets = 0
# MAGIC
# MAGIC ## Related Documentation
# MAGIC
# MAGIC **Pipeline Source Files**:
# MAGIC * `/transformations/gold/financial_statements/trial_balance_monthly.py`
# MAGIC * `/transformations/gold/financial_statements/income_statement_monthly.py`
# MAGIC * `/transformations/gold/financial_statements/balance_sheet_monthly.py`
# MAGIC * `/transformations/gold/kpis/financial_kpis_monthly.py`
# MAGIC * `/transformations/gold/project_analytics/project_performance_monthly.py`
# MAGIC * `/transformations/gold/financial_statements/accounting_ratios_monthly.py`
# MAGIC
# MAGIC **Additional Resources**:
# MAGIC * Pipeline configuration: `/transformations/bronze/_config.py`
# MAGIC * Synthetic data generator: `/transformations/bronze/synthetic_data.py`
# MAGIC * Complete markdown documentation: `PIPELINE_MATHEMATICAL_MODELS.md`
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Document Version**: 1.0  
# MAGIC **Pipeline ID**: `d9aad28c-9d7b-451a-ae34-ed22e95635b8`  
# MAGIC **Target Catalog**: `solarafrica_finance`  
# MAGIC **Created**: July 10, 2026  
# MAGIC **Last Updated**: July 10, 2026
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC *This documentation provides the mathematical and business foundation for the Africernergy financial analytics pipeline. All formulas are production-validated and represent the actual calculations used in Gold layer transformations.*

# COMMAND ----------

# DBTITLE 1,Accounting Fundamentals
# MAGIC %md
# MAGIC # 1. Accounting Fundamentals
# MAGIC
# MAGIC ## The Fundamental Accounting Equation
# MAGIC
# MAGIC ```
# MAGIC Assets = Liabilities + Equity
# MAGIC ```
# MAGIC
# MAGIC This equation **MUST** always balance. All financial statements derive from this principle.
# MAGIC
# MAGIC ## Normal Account Balances
# MAGIC
# MAGIC | Account Type | Normal Balance | Sign Convention | Display Convention |
# MAGIC |--------------|----------------|-----------------|--------------------|
# MAGIC | **Assets** | Debit | Positive (+) | Shown as positive |
# MAGIC | **Liabilities** | Credit | Negative (-) | Shown as positive (ABS) |
# MAGIC | **Equity** | Credit | Negative (-) | Calculated via equation |
# MAGIC | **Revenue** | Credit | Negative (-) | Shown as positive (ABS) |
# MAGIC | **Expense** | Debit | Positive (+) | Shown as positive |
# MAGIC
# MAGIC ## Debit/Credit Rules
# MAGIC
# MAGIC * **Debit increases**: Assets, Expenses
# MAGIC * **Credit increases**: Liabilities, Equity, Revenue
# MAGIC * **Net Balance** = Total Debits - Total Credits
# MAGIC
# MAGIC ## Financial Statement Categories
# MAGIC
# MAGIC ### Balance Sheet Accounts (Stock)
# MAGIC * **Assets** - Resources owned (Cash, AR, Inventory, Equipment)
# MAGIC * **Liabilities** - Obligations owed (AP, Loans, Accruals)
# MAGIC * **Equity** - Owner's residual interest (Capital, Retained Earnings)
# MAGIC * **Characteristic**: Cumulative balances (carry forward month-to-month)
# MAGIC
# MAGIC ### Profit & Loss Accounts (Flow)
# MAGIC * **Revenue** - Income from operations
# MAGIC * **Expense** - Costs of operations (COGS, Operating, Other)
# MAGIC * **Characteristic**: Period balances (reset each fiscal year)

# COMMAND ----------

# DBTITLE 1,Trial Balance - Business Logic
# MAGIC %md
# MAGIC # 2. Trial Balance Monthly
# MAGIC
# MAGIC **Data Source**: General Ledger Transactions  
# MAGIC **Output Table**: `trial_balance_monthly`
# MAGIC
# MAGIC ## Business Purpose
# MAGIC
# MAGIC The trial balance is the foundation of all financial reporting. It aggregates all accounting transactions by account and time period, ensuring debits equal credits while preparing data for financial statements.
# MAGIC
# MAGIC ## Critical Business Rule: Two-Track Balance System
# MAGIC
# MAGIC The pipeline maintains balances differently based on the nature of the account:
# MAGIC
# MAGIC ### Balance Sheet Accounts (Assets, Liabilities, Equity)
# MAGIC **Method**: **Cumulative Balances**
# MAGIC
# MAGIC These accounts represent the company's financial position at a point in time. Balances accumulate from the beginning of operations.
# MAGIC
# MAGIC **Example**:
# MAGIC - January: Cash transactions = $10,000
# MAGIC - February: Cash transactions = $5,000  
# MAGIC - **February Cash Balance = $15,000** (not $5,000)
# MAGIC
# MAGIC The balance "carries forward" because you still have the January cash plus February additions.
# MAGIC
# MAGIC ### Profit & Loss Accounts (Revenue, Expenses)
# MAGIC **Method**: **Period Balances**
# MAGIC
# MAGIC These accounts measure business performance during a specific period. Each month represents independent results.
# MAGIC
# MAGIC **Example**:
# MAGIC - January: Revenue = $100,000
# MAGIC - February: Revenue = $150,000  
# MAGIC - **February shows $150,000** (not $250,000)
# MAGIC
# MAGIC Each month's revenue is a separate measurement of that month's business activity.
# MAGIC
# MAGIC ## Mathematical Model
# MAGIC
# MAGIC ### Base Aggregation (All Accounts)
# MAGIC
# MAGIC For each account in each month:
# MAGIC
# MAGIC **Total Debits** = Σ (Positive Transactions)
# MAGIC
# MAGIC **Total Credits** = Σ (|Negative Transactions|)
# MAGIC
# MAGIC **Period Net Balance** = Total Debits - Total Credits
# MAGIC
# MAGIC ### Cumulative Adjustment (Balance Sheet Only)
# MAGIC
# MAGIC For Balance Sheet accounts, apply running total:
# MAGIC
# MAGIC **Cumulative Balance**<sub>month</sub> = Σ (Period Balances<sub>inception→month</sub>)
# MAGIC
# MAGIC ### Final Balance Determination
# MAGIC
# MAGIC **Net Balance** = 
# MAGIC - If Balance Sheet Account: **Cumulative Balance**
# MAGIC - If P&L Account: **Period Balance**
# MAGIC
# MAGIC ### Balance Classification
# MAGIC
# MAGIC **Balance Side** = 
# MAGIC - If Net Balance > 0: "Debit"
# MAGIC - If Net Balance < 0: "Credit"  
# MAGIC - If Net Balance = 0: "Zero"
