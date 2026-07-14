# Microsoft Dynamics 365 F&O Financial Formulas
## Mathematical Models and Business Rules

---

## Table of Contents
1. [General Ledger Accounting](#1-general-ledger-accounting)
2. [Project Cost Management](#2-project-cost-management)
3. [Revenue Recognition](#3-revenue-recognition)
4. [Currency Conversion](#4-currency-conversion)
5. [Financial Ratios](#5-financial-ratios)
6. [Earned Value Management](#6-earned-value-management)
7. [Period-End Allocations](#7-period-end-allocations)
8. [Data Quality Rules](#8-data-quality-rules)

---

## 1. General Ledger Accounting

### 1.1 Double-Entry Accounting

**Fundamental Accounting Equation:**

Assets = Liabilities + Equity

**Transaction Balance Rule:**

Σ(Debit Amounts) = Σ(Credit Amounts)

**Balance Check:**
* Total_Debits = Sum of all positive amounts
* Total_Credits = Sum of all negative amounts (absolute value)
* Balance_Variance = |Total_Debits - Total_Credits|
* Acceptable Tolerance: ε ≤ 0.01

**Business Rule:**  
Any journal entry where Balance_Variance ≥ 0.01 must be rejected or corrected before posting.

---

### 1.2 Journal Entry Reversals

**Reversal Netting Formula:**

Net_Amount = Original_Amount + Reversal_Amount

**Transaction Status Classification:**
* **Fully Reversed**: Original_Amount = X and Reversal_Amount = -X → Net_Amount = 0
* **Netted**: |Net_Amount| < 0.01
* **Active**: |Net_Amount| ≥ 0.01

**Business Rule:**  
Reversals must reference the original transaction ID. Fully netted transactions should be excluded from active balance reports.

---

### 1.3 Period-End Accruals

**Accrual Calculation:**

Accrual_Amount = (Total_Annual_Expense / 12) × (Days_in_Period / Days_in_Month)

**Prepayment Amortization:**

Amortization_Per_Period = Total_Prepayment_Amount / Number_of_Benefit_Periods

Remaining_Balance = Original_Prepayment - (Amortization_Per_Period × Periods_Elapsed)

**Example:**  
12-month insurance policy for $12,000:
* Monthly Amortization = $12,000 / 12 = $1,000
* After 3 months: Remaining Balance = $12,000 - ($1,000 × 3) = $9,000

**Month-End Cut-Off Rule:**  
Transactions are in-period if Accounting_Date ≤ Period_End_Date. Backdated or future-dated entries require special approval.

---

## 2. Project Cost Management

### 2.1 Total Project Cost

**Cost Accumulation Formula:**

Total_Project_Cost = Direct_Labor + Direct_Materials + Direct_Expenses + Indirect_Costs + Equipment_Costs

**Component Calculations:**
* Direct_Labor = Σ(Hours × Hourly_Rate) for all resources
* Direct_Materials = Σ(Quantity × Unit_Cost) for all materials
* Direct_Expenses = Σ(Expense_Amount) for travel, etc.
* Indirect_Costs = Total_Direct_Cost × Overhead_Rate
* Equipment_Costs = Σ(Usage_Hours × Equipment_Rate)

---

### 2.2 Overhead Allocation

**Burden Rate Formula:**

Indirect_Cost = Direct_Cost × Burden_Rate

Total_Burdened_Cost = Direct_Cost × (1 + Burden_Rate)

**Common Burden Rates:**
* Fixed Overhead: 25% - 150% of direct labor
* HR Department: 30%
* IT Department: 45%
* Operations: 25%
* Finance: 35%

**Example:**  
Direct Labor Cost = $100,000, IT Department Burden Rate = 45%
* Indirect Cost = $100,000 × 0.45 = $45,000
* Total Burdened Cost = $100,000 × 1.45 = $145,000

---

### 2.3 Budget Variance Analysis

**Cost Variance:**

CV = Budget_At_Completion - Actual_Cost_To_Date

Cost_Variance_Percentage = (CV / Budget_At_Completion) × 100%

**Schedule Variance:**

SV = Earned_Value - Planned_Value

**Variance Classification:**
* **Green** (Within Tolerance): |Variance_%| < 5%
* **Yellow** (Monitor): 5% ≤ |Variance_%| < 10%
* **Red** (Action Required): |Variance_%| ≥ 10%

**Example:**  
Budget = $500,000, Actual Cost = $550,000
* CV = $500,000 - $550,000 = -$50,000
* CV% = (-$50,000 / $500,000) × 100% = -10% (Red Status)

---

## 3. Revenue Recognition

### 3.1 Point-in-Time Recognition

**Single Performance Obligation:**

Revenue_Recognition_Date = Delivery_Date OR Acceptance_Date

Recognized_Revenue = Invoice_Amount - (Returns + Discounts + Allowances)

Net_Revenue = Gross_Invoice_Amount × (1 - Discount_Rate) - Sales_Tax

---

### 3.2 Over-Time Recognition (Percentage of Completion)

**Input Method (Cost-to-Cost):**

Percent_Complete = Actual_Costs_Incurred / Total_Estimated_Costs

Revenue_To_Date = Contract_Value × Percent_Complete

Current_Period_Revenue = Revenue_To_Date - Previously_Recognized_Revenue

**Example:**  
Contract Value = $1,000,000, Estimated Total Cost = $800,000  
Actual Cost To Date = $400,000, Prior Revenue Recognized = $300,000

* Percent Complete = $400,000 / $800,000 = 50%
* Revenue To Date = $1,000,000 × 0.50 = $500,000
* Current Period Revenue = $500,000 - $300,000 = $200,000

---

### 3.3 Output Method (Milestones)

**Milestone Revenue:**

Milestone_Revenue = Contract_Value × Milestone_Percentage

**Example:**  
Contract Value = $1,000,000
* Milestone 1 (Design Complete): 20% → $200,000
* Milestone 2 (Development): 50% → $500,000
* Milestone 3 (Delivery): 30% → $300,000

---

### 3.4 Variable Consideration

**Expected Value Method:**

Expected_Value = Σ(Probabilityᵢ × Amountᵢ)

**Example - Volume Discount:**
* P(0-100 units) = 30% → Discount = 0%
* P(101-500 units) = 50% → Discount = 5%
* P(501+ units) = 20% → Discount = 10%

Expected_Discount = (0.30 × 0%) + (0.50 × 5%) + (0.20 × 10%) = 4.5%

Transaction_Price = List_Price × (1 - 0.045)

---

### 3.5 Contract Modifications (Cumulative Catch-Up)

**Revised Revenue Calculation:**

Revised_Contract_Value = Original_Contract + Change_Order_Amount

Revised_Percent_Complete = Actual_Costs / Revised_Total_Estimated_Costs

Revised_Revenue_To_Date = Revised_Contract_Value × Revised_Percent_Complete

Catch_Up_Adjustment = Revised_Revenue_To_Date - Previously_Recognized_Revenue

---

## 4. Currency Conversion

### 4.1 Exchange Rate Application

**Transaction Date Rate:**

Accounting_Currency_Amount = Transaction_Currency_Amount × Exchange_Rate

**Example:**  
Transaction: 1,000 EUR, Exchange Rate: 1.10 USD/EUR  
Accounting Amount = 1,000 × 1.10 = 1,100 USD

---

### 4.2 Average Rate Method

**Simple Average:**

Average_Rate = Σ(Daily_Rate × Days) / Total_Days_in_Period

**Weighted Average:**

Weighted_Average_Rate = Σ(Transaction_Amountᵢ × Exchange_Rateᵢ) / Σ(Transaction_Amountᵢ)

---

### 4.3 Foreign Exchange Gain/Loss

**Realized FX Gain/Loss:**

Realized_FX_Gain_Loss = (Settlement_Rate - Transaction_Rate) × Transaction_Amount

**Example:**  
Invoice: 10,000 EUR @ 1.10 USD/EUR = 11,000 USD (recorded)  
Payment: 10,000 EUR @ 1.08 USD/EUR = 10,800 USD (settled)  
Realized Gain = 11,000 - 10,800 = 200 USD gain

**Unrealized FX Gain/Loss (Revaluation):**

Unrealized_FX_Gain_Loss = (Current_Rate - Original_Rate) × Outstanding_Balance

**Example (Month-End Revaluation):**  
Original AR: 50,000 GBP @ 1.30 USD/GBP = 65,000 USD  
Month-end Rate: 1.28 USD/GBP  
Revalued AR: 50,000 × 1.28 = 64,000 USD  
Unrealized Loss = 64,000 - 65,000 = -1,000 USD loss

---

### 4.4 Multi-Currency Consolidation

**Income Statement Translation:**

Revenue_USD = Revenue_Local × Average_Rate_for_Period  
Expenses_USD = Expenses_Local × Average_Rate_for_Period

**Balance Sheet Translation:**

Assets_USD = Assets_Local × Spot_Rate_at_Period_End  
Liabilities_USD = Liabilities_Local × Spot_Rate_at_Period_End

**Translation Adjustment (OCI):**

Translation_Adjustment = (Assets_USD - Liabilities_USD) - Equity_Beginning_USD - Net_Income_USD

---

## 5. Financial Ratios

### 5.1 Liquidity Ratios

**Current Ratio:**

Current_Ratio = Current_Assets / Current_Liabilities

**Healthy Range:** 1.5 - 3.0  
* < 1.0: Liquidity risk  
* > 3.0: Inefficient asset utilization

**Quick Ratio (Acid-Test):**

Quick_Ratio = (Current_Assets - Inventory - Prepaid_Expenses) / Current_Liabilities

**Healthy Range:** 1.0 - 2.0

**Cash Ratio:**

Cash_Ratio = (Cash + Cash_Equivalents) / Current_Liabilities

**Healthy Range:** > 0.5

---

### 5.2 Profitability Ratios

**Gross Profit Margin:**

Gross_Profit_Margin = [(Revenue - COGS) / Revenue] × 100%

**Target:** Industry-dependent (typically 20% - 50%)

**Operating Profit Margin:**

Operating_Profit_Margin = (Operating_Income / Revenue) × 100%

Where: Operating_Income = Gross_Profit - Operating_Expenses

**Net Profit Margin:**

Net_Profit_Margin = (Net_Income / Revenue) × 100%

**Return on Assets (ROA):**

ROA = (Net_Income / Average_Total_Assets) × 100%

Where: Average_Total_Assets = (Beginning_Assets + Ending_Assets) / 2

**Return on Equity (ROE):**

ROE = (Net_Income / Average_Shareholders_Equity) × 100%

---

### 5.3 Efficiency Ratios

**Days Sales Outstanding (DSO):**

DSO = (Accounts_Receivable / Total_Credit_Sales) × Number_of_Days

**Target:** < 45 days (industry-dependent)

**Days Payable Outstanding (DPO):**

DPO = (Accounts_Payable / COGS) × Number_of_Days

**Days Inventory Outstanding (DIO):**

DIO = (Inventory / COGS) × 365

**Cash Conversion Cycle:**

Cash_Conversion_Cycle = DSO + DIO - DPO

**Asset Turnover Ratio:**

Asset_Turnover = Revenue / Average_Total_Assets

(Higher is better - more revenue per dollar of assets)

---

### 5.4 Leverage Ratios

**Debt-to-Equity Ratio:**

Debt_to_Equity = Total_Debt / Total_Equity

**Healthy Range:** < 2.0 (industry-dependent)

**Interest Coverage Ratio:**

Interest_Coverage = EBIT / Interest_Expense

**Healthy Range:** > 2.5  
* < 1.5: Debt service concerns

---

## 6. Earned Value Management

### 6.1 Core EVM Metrics

**Planned Value (PV / BCWS):**

PV = Budget_At_Completion × Scheduled_Percent_Complete

(BCWS = Budgeted Cost of Work Scheduled)

**Earned Value (EV / BCWP):**

EV = Budget_At_Completion × Actual_Percent_Complete

(BCWP = Budgeted Cost of Work Performed)

**Actual Cost (AC / ACWP):**

AC = Total_Actual_Costs_Incurred_To_Date

(ACWP = Actual Cost of Work Performed)

---

### 6.2 Variance Analysis

**Cost Variance (CV):**

CV = EV - AC

**Interpretation:**
* CV > 0: Under budget (favorable)
* CV < 0: Over budget (unfavorable)
* CV = 0: On budget

**Schedule Variance (SV):**

SV = EV - PV

**Interpretation:**
* SV > 0: Ahead of schedule (favorable)
* SV < 0: Behind schedule (unfavorable)
* SV = 0: On schedule

**Cost Performance Index (CPI):**

CPI = EV / AC

**Interpretation:**
* CPI > 1.0: Under budget
* CPI < 1.0: Over budget
* CPI = 1.0: On budget

**Example:** CPI = 0.85 means you're getting $0.85 of value for every $1.00 spent

**Schedule Performance Index (SPI):**

SPI = EV / PV

**Interpretation:**
* SPI > 1.0: Ahead of schedule
* SPI < 1.0: Behind schedule
* SPI = 1.0: On schedule

---

### 6.3 Forecasting Formulas

**Estimate at Completion (EAC):**

**Method 1 - Typical Performance:**  
EAC = BAC / CPI

**Method 2 - Atypical Variance:**  
EAC = AC + (BAC - EV)

**Method 3 - Composite:**  
EAC = AC + [(BAC - EV) / (CPI × SPI)]

Where: BAC = Budget At Completion

**Estimate to Complete (ETC):**

ETC = EAC - AC

(Remaining work required to complete the project)

**Variance at Completion (VAC):**

VAC = BAC - EAC

**Interpretation:**
* VAC > 0: Projected to finish under budget
* VAC < 0: Projected to finish over budget

**To-Complete Performance Index (TCPI):**

TCPI = (BAC - EV) / (BAC - AC)

(Required performance to finish on budget)

**Interpretation:**
* TCPI > 1.0: Need to improve efficiency
* TCPI < 1.0: Can afford to be less efficient

---

### 6.4 EVM Example

**Project Data:**
* Budget At Completion (BAC) = $1,000,000
* Actual Cost (AC) = $600,000
* Earned Value (EV) = $550,000
* Planned Value (PV) = $500,000

**Calculations:**
* CV = $550,000 - $600,000 = -$50,000 (over budget)
* SV = $550,000 - $500,000 = $50,000 (ahead of schedule)
* CPI = $550,000 / $600,000 = 0.92 (spending $1.00 to get $0.92 value)
* SPI = $550,000 / $500,000 = 1.10 (10% ahead of schedule)
* EAC = $1,000,000 / 0.92 = $1,086,957 (projected final cost)
* VAC = $1,000,000 - $1,086,957 = -$86,957 (projected overrun)
* TCPI = ($1,000,000 - $550,000) / ($1,000,000 - $600,000) = 1.125 (need 12.5% better efficiency)

---

## 7. Period-End Allocations

### 7.1 Cost Allocation Methods

**Direct Allocation:**

Allocated_Cost_to_Deptᵢ = Total_Shared_Cost × (Deptᵢ_Driver / Total_Driver)

**Example - IT costs allocated by headcount:**  
Total IT Cost = $100,000  
Sales Dept = 20 employees out of 100 total  
Allocation to Sales = $100,000 × (20/100) = $20,000

**Activity-Based Costing (ABC):**

Activity_Rate = Total_Activity_Cost / Total_Activity_Volume

Cost_Allocated_to_Product = Activity_Rate × Product_Activity_Consumption

**Example:**  
Setup Activity Cost = $50,000, Total Setups = 500  
Setup Rate = $50,000 / 500 = $100 per setup  
Product A requires 30 setups  
Allocated Setup Cost = 30 × $100 = $3,000

---

### 7.2 Depreciation Methods

**Straight-Line Depreciation:**

Annual_Depreciation = (Cost - Salvage_Value) / Useful_Life

Monthly_Depreciation = Annual_Depreciation / 12

Book_Value_at_t = Cost - (Annual_Depreciation × Years_Elapsed)

**Declining Balance Depreciation:**

Annual_Depreciation = Book_Value_at_Start × Depreciation_Rate

**Double Declining Balance:**  
Depreciation_Rate = 2 / Useful_Life

**Example:**  
Asset Cost = $10,000, Useful Life = 5 years  
Rate = 2/5 = 40%

* Year 1: $10,000 × 40% = $4,000
* Year 2: $6,000 × 40% = $2,400
* Year 3: $3,600 × 40% = $1,440

**Units of Production:**

Depreciation_Per_Unit = (Cost - Salvage_Value) / Total_Estimated_Units

Period_Depreciation = Depreciation_Per_Unit × Units_Produced_in_Period

---

### 7.3 Prepaid Amortization

**Straight-Line Amortization:**

Monthly_Amortization = Prepaid_Amount / Number_of_Benefit_Months

Remaining_Prepaid_Balance = Original_Amount - (Monthly_Amortization × Months_Elapsed)

**Example:**  
12-month insurance policy = $12,000  
Monthly amortization = $12,000 / 12 = $1,000/month  
After 3 months: Remaining balance = $12,000 - ($1,000 × 3) = $9,000

---

## 8. Data Quality Rules

### 8.1 Referential Integrity

**Orphan Records:**
* Reversals without original transactions
* Invoices without customers
* Project transactions without project master records

**Business Rule:** All foreign key references must exist in parent tables.

---

### 8.2 Date Logic Validation

**Business Rules:**
* Modified_Date ≥ Created_Date
* Invoice_Due_Date > Invoice_Date
* Accounting_Date must fall within valid fiscal periods
* Accounting_Date should not be > Current_Date + 7 days (future posting limit)

---

### 8.3 Amount Validation

**Business Rules:**
* Zero-amount transactions (|Amount| < 0.01) should be investigated
* Negative revenue (except credit notes) should be flagged
* Amounts exceeding threshold (e.g., $10M) require additional review

---

### 8.4 Completeness Checks

**Required Fields:**
* MainAccountId must not be NULL
* LedgerDimension must not be NULL
* AccountingDate must not be NULL
* CategoryId must not be NULL for project transactions
* TransType must not be NULL

---

### 8.5 Reconciliation Formula

**Source-to-Target Reconciliation:**

Reconciliation_Variance = Source_Total - Target_Total

**Reconciliation Status:**
* |Variance| = 0: Perfect match
* |Variance| < ε (e.g., $0.01): Rounding acceptable
* |Variance| ≥ ε: Investigation required

**Match Rate:**

Match_Rate = (Matched_Records / Total_Source_Records) × 100%

**Target:** Match_Rate ≥ 99.9%

---

## 9. Performance Benchmarks

### 9.1 Pipeline Processing Targets

**Bronze Layer (Raw Ingestion):**
* Target Throughput: 10,000 records/minute
* Typical Daily Volume: 15,000 records
* Expected Duration: < 30 minutes

**Silver Layer (Transformations):**
* Reversal Netting: < 15 minutes
* Master Data Enrichment: < 20 minutes
* Currency Conversions: < 10 minutes
* Total Silver Processing: < 45 minutes

**Gold Layer (Aggregations):**
* Pre-computed KPIs: < 20 minutes
* Dimensional Conforming: < 15 minutes
* Total Gold Processing: < 35 minutes

---

### 9.2 Query Performance Targets

**Expected Response Times:**
* Single Project Detail: < 5 seconds
* Department Aggregation: < 10 seconds
* Month-End Close Report: < 30 seconds
* Annual Financial Statements: < 2 minutes
* Power BI Dashboard Refresh: < 10 minutes

---

## Quick Reference Summary

### General Ledger
* Assets = Liabilities + Equity
* Σ(Debits) = Σ(Credits)
* Net_Amount = Original + Reversal

### Project Costing
* Total_Cost = Direct + Indirect
* Indirect = Direct × Burden_Rate
* Variance = Budget - Actual
* Variance_% = (Variance / Budget) × 100

### Revenue Recognition
* Percent_Complete = Actual_Cost / Estimated_Total_Cost
* Revenue_To_Date = Contract_Value × Percent_Complete
* Current_Revenue = Revenue_To_Date - Prior_Revenue

### Currency
* Accounting_Amount = Transaction_Amount × Exchange_Rate
* FX_Gain_Loss = (Settlement_Rate - Transaction_Rate) × Amount

### EVM
* CV = EV - AC
* SV = EV - PV
* CPI = EV / AC
* SPI = EV / PV
* EAC = BAC / CPI
* VAC = BAC - EAC

### Financial Ratios
* Current_Ratio = Current_Assets / Current_Liabilities
* Profit_Margin = Net_Income / Revenue × 100%
* ROE = Net_Income / Avg_Equity × 100%
* DSO = (AR / Credit_Sales) × Days

---

**Document Version:** 1.0  
**Last Updated:** July 14, 2026  
**Author:** Tatenda Namasasu  
**Purpose:** Financial formula reference for D365 F&O to Databricks integration pipeline